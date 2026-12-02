"""Consultas SQL parametrizadas y métricas ejecutivas sobre `crypto_dw` para consumo BI."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

import pandas as pd
import psycopg2

from crypto_etl.config import get_dw_dsn, get_run_paths

logger = logging.getLogger(__name__)

SNAPSHOT_COLUMNS: list[str] = [
    "snapshot_date",
    "market_cap_rank",
    "coin_id",
    "symbol",
    "name",
    "current_price",
    "market_cap",
    "total_volume",
    "price_change_pct_24h",
    "high_24h",
    "low_24h",
    "circulating_supply",
    "extracted_at",
]

AVAILABLE_DATES_SQL = """
SELECT DISTINCT snapshot_date
FROM fact_crypto_market_snapshots
ORDER BY snapshot_date DESC;
"""

LATEST_SNAPSHOT_SQL = """
SELECT
    snapshot_date,
    market_cap_rank,
    coin_id,
    symbol,
    name,
    current_price,
    market_cap,
    total_volume,
    price_change_pct_24h,
    high_24h,
    low_24h,
    circulating_supply,
    extracted_at
FROM vw_latest_crypto_market;
"""

SNAPSHOT_BY_DATE_SQL = """
SELECT
    f.snapshot_date,
    f.market_cap_rank,
    d.coin_id,
    d.symbol,
    d.name,
    f.current_price,
    f.market_cap,
    f.total_volume,
    f.price_change_pct_24h,
    f.high_24h,
    f.low_24h,
    f.circulating_supply,
    f.extracted_at
FROM fact_crypto_market_snapshots f
INNER JOIN dim_cryptocurrencies d
    ON d.coin_id = f.coin_id
WHERE f.snapshot_date = %s
ORDER BY f.market_cap_rank ASC NULLS LAST;
"""

COIN_HISTORY_SQL = """
SELECT
    f.snapshot_date,
    d.coin_id,
    d.symbol,
    d.name,
    f.current_price,
    f.market_cap,
    f.total_volume,
    f.price_change_pct_24h
FROM fact_crypto_market_snapshots f
INNER JOIN dim_cryptocurrencies d
    ON d.coin_id = f.coin_id
WHERE f.coin_id = ANY(%s)
ORDER BY f.snapshot_date ASC, f.market_cap_rank ASC NULLS LAST;
"""

HISTORY_COLUMNS: list[str] = [
    "snapshot_date",
    "coin_id",
    "symbol",
    "name",
    "current_price",
    "market_cap",
    "total_volume",
    "price_change_pct_24h",
]


def _coerce_numeric_columns(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    """Convierte valores Decimal devueltos por PostgreSQL a float para graficación y KPIs."""
    for col in columns:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def fetch_available_dates(dsn: str | None = None) -> list[str]:
    """Retorna las fechas de snapshot en `crypto_dw` ordenadas de más reciente a antigua."""
    connection_dsn = dsn or get_dw_dsn()
    conn = psycopg2.connect(connection_dsn)
    try:
        with conn.cursor() as cur:
            cur.execute(AVAILABLE_DATES_SQL)
            rows = cur.fetchall()
        return [str(row[0]) for row in rows]
    finally:
        conn.close()


def fetch_market_snapshot(
    snapshot_date: str | None = None,
    dsn: str | None = None,
) -> pd.DataFrame:
    """Obtiene el snapshot de mercado más reciente o de una fecha específica (`YYYY-MM-DD`)."""
    connection_dsn = dsn or get_dw_dsn()
    conn = psycopg2.connect(connection_dsn)
    try:
        with conn.cursor() as cur:
            if snapshot_date is None:
                cur.execute(LATEST_SNAPSHOT_SQL)
            else:
                cur.execute(SNAPSHOT_BY_DATE_SQL, (snapshot_date,))
            rows = cur.fetchall()
    finally:
        conn.close()

    df = pd.DataFrame(rows, columns=SNAPSHOT_COLUMNS)
    if df.empty:
        return df

    df["snapshot_date"] = df["snapshot_date"].astype(str)
    return _coerce_numeric_columns(
        df,
        [
            "market_cap_rank",
            "current_price",
            "market_cap",
            "total_volume",
            "price_change_pct_24h",
            "high_24h",
            "low_24h",
            "circulating_supply",
        ],
    )


def fetch_coin_history(
    coin_ids: list[str],
    dsn: str | None = None,
) -> pd.DataFrame:
    """Obtiene la serie temporal histórica para una lista de `coin_id`."""
    if not coin_ids:
        return pd.DataFrame(columns=HISTORY_COLUMNS)

    connection_dsn = dsn or get_dw_dsn()
    conn = psycopg2.connect(connection_dsn)
    try:
        with conn.cursor() as cur:
            cur.execute(COIN_HISTORY_SQL, (coin_ids,))
            rows = cur.fetchall()
    finally:
        conn.close()

    df = pd.DataFrame(rows, columns=HISTORY_COLUMNS)
    if df.empty:
        return df

    df["snapshot_date"] = df["snapshot_date"].astype(str)
    return _coerce_numeric_columns(
        df,
        ["current_price", "market_cap", "total_volume", "price_change_pct_24h"],
    )


def compute_kpis(df: pd.DataFrame) -> dict[str, Any]:
    """Calcula KPIs ejecutivos sobre un DataFrame de snapshot de mercado."""
    if df.empty:
        return {
            "total_cryptos": 0,
            "total_market_cap": 0.0,
            "total_volume": 0.0,
            "btc_dominance_pct": None,
            "avg_change_24h": None,
            "top_gainer_name": None,
            "top_gainer_change": None,
            "top_loser_name": None,
            "top_loser_change": None,
        }

    total_market_cap = float(df["market_cap"].dropna().sum())
    total_volume = float(df["total_volume"].dropna().sum())

    btc_rows = df[df["coin_id"] == "bitcoin"]["market_cap"].dropna()
    btc_dominance_pct = (
        float(btc_rows.iloc[0] / total_market_cap * 100.0)
        if not btc_rows.empty and total_market_cap > 0
        else None
    )

    valid_changes = df.dropna(subset=["price_change_pct_24h"])
    if valid_changes.empty:
        avg_change_24h = None
        top_gainer_name = None
        top_gainer_change = None
        top_loser_name = None
        top_loser_change = None
    else:
        avg_change_24h = float(valid_changes["price_change_pct_24h"].mean())
        gainer_idx = valid_changes["price_change_pct_24h"].idxmax()
        loser_idx = valid_changes["price_change_pct_24h"].idxmin()
        top_gainer_name = str(valid_changes.loc[gainer_idx, "symbol"])
        top_gainer_change = float(valid_changes.loc[gainer_idx, "price_change_pct_24h"])
        top_loser_name = str(valid_changes.loc[loser_idx, "symbol"])
        top_loser_change = float(valid_changes.loc[loser_idx, "price_change_pct_24h"])

    return {
        "total_cryptos": int(len(df)),
        "total_market_cap": total_market_cap,
        "total_volume": total_volume,
        "btc_dominance_pct": btc_dominance_pct,
        "avg_change_24h": avg_change_24h,
        "top_gainer_name": top_gainer_name,
        "top_gainer_change": top_gainer_change,
        "top_loser_name": top_loser_name,
        "top_loser_change": top_loser_change,
    }


def load_quality_report(
    snapshot_date: str,
    base_dir: Path | None = None,
) -> dict[str, Any] | None:
    """Carga el reporte de calidad Pandera (`quality_report.json`) de una fecha si existe."""
    report_path = get_run_paths(snapshot_date, base_dir=base_dir).quality_report_json
    if not report_path.exists():
        logger.info("No se encontró quality_report.json en %s", report_path)
        return None

    with report_path.open("r", encoding="utf-8") as handle:
        return json.load(handle)
