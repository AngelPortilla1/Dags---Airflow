"""Pruebas de integración reales contra PostgreSQL (esquema + idempotencia UPSERT).

Se ejecutan automáticamente cuando la variable de entorno `TEST_POSTGRES_DSN` está definida
(por ejemplo, en el job `sql-integration-test` de GitHub Actions o contra Docker local).
"""

from __future__ import annotations

import os
from pathlib import Path

import pandas as pd
import psycopg2
import pytest

from crypto_etl.load import load_market_snapshot

SCHEMA_FILE = Path(__file__).resolve().parents[1] / "sql" / "schema.sql"
TEST_DSN = os.getenv("TEST_POSTGRES_DSN")

pytestmark = pytest.mark.skipif(
    not TEST_DSN,
    reason="TEST_POSTGRES_DSN no está definida; prueba de integración SQL omitida.",
)


def test_postgres_schema_and_upsert_idempotency(sample_transformed_df: pd.DataFrame) -> None:
    """Verifica creación de esquema, carga inicial, re-ejecución idempotente y vista analítica."""
    assert TEST_DSN is not None
    schema_sql = SCHEMA_FILE.read_text(encoding="utf-8")

    conn = psycopg2.connect(TEST_DSN)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(schema_sql)
            cur.execute("TRUNCATE TABLE fact_crypto_market_snapshots, dim_cryptocurrencies;")
    finally:
        conn.close()

    # Primera carga para 2026-11-28
    loaded_first = load_market_snapshot(
        df=sample_transformed_df,
        snapshot_date="2026-11-28",
        dsn=TEST_DSN,
    )
    assert loaded_first == 3

    # Segunda carga para la misma fecha con precio actualizado (debe hacer UPDATE, no duplicar)
    updated_df = sample_transformed_df.copy()
    updated_df.loc[updated_df["coin_id"] == "bitcoin", "current_price"] = 62500.0

    loaded_second = load_market_snapshot(
        df=updated_df,
        snapshot_date="2026-11-28",
        dsn=TEST_DSN,
    )
    assert loaded_second == 3

    conn = psycopg2.connect(TEST_DSN)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM dim_cryptocurrencies;")
            assert cur.fetchone()[0] == 3

            cur.execute("SELECT COUNT(*) FROM fact_crypto_market_snapshots;")
            assert cur.fetchone()[0] == 3

            cur.execute(
                "SELECT symbol, current_price FROM vw_latest_crypto_market "
                "WHERE coin_id = 'bitcoin';"
            )
            symbol, price = cur.fetchone()
            assert symbol == "BTC"
            assert float(price) == pytest.approx(62500.0)
    finally:
        conn.close()
