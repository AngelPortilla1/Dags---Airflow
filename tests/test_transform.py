"""Pruebas unitarias para el módulo de transformación y análisis (`crypto_etl.transform`)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from crypto_etl.transform import (
    OUTPUT_COLUMNS,
    analyze_file,
    compute_market_summary,
    transform_file,
    transform_market_records,
)


def test_transform_normalizes_symbols_and_preserves_nulls(
    sample_raw_records: list[dict[str, Any]],
) -> None:
    df = transform_market_records(sample_raw_records, snapshot_date="2026-11-28")

    assert list(df.columns) == OUTPUT_COLUMNS
    assert list(df["symbol"]) == ["BTC", "ETH", "USDT"]
    assert list(df["snapshot_date"].unique()) == ["2026-11-28"]
    # El valor None de Tether NO debe convertirse a 0
    assert pd.isna(df.loc[2, "price_change_pct_24h"])
    assert pd.isna(df.loc[2, "high_24h"])


def test_transform_deduplicates_by_coin_id_and_skips_missing_id(
    sample_raw_records: list[dict[str, Any]],
) -> None:
    records_with_issues = [
        *sample_raw_records,
        {**sample_raw_records[0], "name": "Bitcoin Duplicado"},
        {"id": None, "symbol": "bad", "name": "Sin ID", "current_price": 10.0},
    ]

    df = transform_market_records(records_with_issues, snapshot_date="2026-11-28")

    assert len(df) == 3
    assert df.loc[df["coin_id"] == "bitcoin", "name"].iloc[0] == "Bitcoin"


def test_transform_raises_on_empty_records() -> None:
    with pytest.raises(ValueError, match="No hay registros crudos"):
        transform_market_records([], snapshot_date="2026-11-28")


def test_compute_market_summary_ignores_nan_values(sample_transformed_df: pd.DataFrame) -> None:
    summary = compute_market_summary(sample_transformed_df, snapshot_date="2026-11-28")

    assert summary["snapshot_date"] == "2026-11-28"
    assert summary["total_cryptos"] == 3
    assert summary["max_price_coin"] == "Bitcoin"
    assert summary["max_price"] == 60000.0
    # Promedio solo sobre Bitcoin (+2.5) y Ethereum (-1.5) => +0.5 (sin sesgo de NaN=0)
    assert summary["avg_change_24h"] == pytest.approx(0.5)
    assert summary["top_gainer"] == "Bitcoin"
    assert summary["top_loser"] == "Ethereum"


def test_transform_and_analyze_file_roundtrip(
    tmp_path: Path,
    sample_raw_records: list[dict[str, Any]],
) -> None:
    raw_path = tmp_path / "raw.json"
    csv_path = tmp_path / "processed.csv"
    summary_path = tmp_path / "summary.json"
    raw_path.write_text(json.dumps(sample_raw_records), encoding="utf-8")

    out_csv = transform_file(
        ds="2026-11-28",
        raw_json_path=raw_path,
        processed_csv_path=csv_path,
    )
    out_summary = analyze_file(
        ds="2026-11-28",
        processed_csv_path=out_csv,
        summary_json_path=summary_path,
    )

    assert out_csv.exists()
    assert out_summary.exists()
    summary = json.loads(out_summary.read_text(encoding="utf-8"))
    assert summary["total_cryptos"] == 3
    assert summary["max_price_coin"] == "Bitcoin"
