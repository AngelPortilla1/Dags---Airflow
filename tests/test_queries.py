"""Pruebas unitarias para el módulo de consultas BI (`crypto_etl.queries`)."""

from __future__ import annotations

import json
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from crypto_etl.queries import (
    LATEST_SNAPSHOT_SQL,
    SNAPSHOT_BY_DATE_SQL,
    compute_kpis,
    fetch_available_dates,
    fetch_coin_history,
    fetch_market_snapshot,
    load_quality_report,
)


def _mock_psycopg2_connection(rows: list[tuple]) -> MagicMock:
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_cursor.fetchall.return_value = rows
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
    return mock_conn


def test_fetch_available_dates_returns_iso_strings() -> None:
    mock_conn = _mock_psycopg2_connection([(date(2026, 11, 28),), (date(2026, 11, 27),)])

    with patch("crypto_etl.queries.psycopg2.connect", return_value=mock_conn):
        dates = fetch_available_dates(dsn="postgresql://test/crypto_dw")

    assert dates == ["2026-11-28", "2026-11-27"]
    mock_conn.close.assert_called_once()


def test_fetch_market_snapshot_latest_uses_view_and_coerces_decimals() -> None:
    rows = [
        (
            date(2026, 11, 28),
            1,
            "bitcoin",
            "BTC",
            "Bitcoin",
            Decimal("60000.00"),
            Decimal("1200000000000.00"),
            Decimal("25000000000.00"),
            Decimal("2.5000"),
            Decimal("61000.00"),
            Decimal("58500.00"),
            Decimal("19700000.0"),
            datetime(2026, 11, 28, 12, 0, 0),
        )
    ]
    mock_conn = _mock_psycopg2_connection(rows)

    with patch("crypto_etl.queries.psycopg2.connect", return_value=mock_conn):
        df = fetch_market_snapshot(dsn="postgresql://test/crypto_dw")

    cur = mock_conn.cursor.return_value.__enter__.return_value
    cur.execute.assert_called_once_with(LATEST_SNAPSHOT_SQL)
    assert len(df) == 1
    assert df.loc[0, "snapshot_date"] == "2026-11-28"
    assert df.loc[0, "current_price"] == pytest.approx(60000.0)


def test_fetch_market_snapshot_by_date_uses_parameterized_query() -> None:
    mock_conn = _mock_psycopg2_connection([])

    with patch("crypto_etl.queries.psycopg2.connect", return_value=mock_conn):
        df = fetch_market_snapshot(snapshot_date="2026-11-27", dsn="postgresql://test/crypto_dw")

    cur = mock_conn.cursor.return_value.__enter__.return_value
    cur.execute.assert_called_once_with(SNAPSHOT_BY_DATE_SQL, ("2026-11-27",))
    assert df.empty


def test_fetch_coin_history_returns_empty_without_db_call_when_no_coins() -> None:
    with patch("crypto_etl.queries.psycopg2.connect") as mock_connect:
        df = fetch_coin_history([], dsn="postgresql://test/crypto_dw")

    mock_connect.assert_not_called()
    assert df.empty


def test_compute_kpis_calculates_dominance_and_gainers(
    sample_transformed_df: pd.DataFrame,
) -> None:
    kpis = compute_kpis(sample_transformed_df)

    assert kpis["total_cryptos"] == 3
    assert kpis["total_market_cap"] == pytest.approx(1_610_000_000_000.0)
    assert kpis["btc_dominance_pct"] == pytest.approx(1_200 / 1_610 * 100.0)
    assert kpis["avg_change_24h"] == pytest.approx(0.5)
    assert kpis["top_gainer_name"] == "BTC"
    assert kpis["top_loser_name"] == "ETH"


def test_load_quality_report_reads_existing_and_handles_missing(tmp_path: Path) -> None:
    report_dir = tmp_path / "processed" / "dt=2026-11-28"
    report_dir.mkdir(parents=True)
    report_file = report_dir / "quality_report.json"
    report_file.write_text(json.dumps({"status": "passed", "row_count": 20}), encoding="utf-8")

    loaded = load_quality_report("2026-11-28", base_dir=tmp_path)
    missing = load_quality_report("2026-11-20", base_dir=tmp_path)

    assert loaded == {"status": "passed", "row_count": 20}
    assert missing is None
