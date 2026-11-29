"""Pruebas unitarias para el módulo de carga SQL (`crypto_etl.load`)."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from crypto_etl.load import (
    UPSERT_DIM_SQL,
    UPSERT_FACT_SQL,
    load_market_snapshot,
    prepare_dim_rows,
    prepare_fact_rows,
)


def test_prepare_dim_and_fact_rows_convert_nan_to_none(
    sample_transformed_df: pd.DataFrame,
) -> None:
    dim_rows = prepare_dim_rows(sample_transformed_df)
    fact_rows = prepare_fact_rows(sample_transformed_df, snapshot_date="2026-11-28")

    assert len(dim_rows) == 3
    assert dim_rows[0] == ("bitcoin", "BTC", "Bitcoin")
    assert len(fact_rows) == 3
    # Tether tenía price_change_pct_24h, high_24h y low_24h como NaN -> None (SQL NULL)
    tether_row = fact_rows[2]
    assert tether_row[0] == "tether"
    assert tether_row[1] == "2026-11-28"
    assert tether_row[5] is None
    assert tether_row[7] is None
    assert tether_row[8] is None


def test_load_market_snapshot_rejects_empty_dataframe() -> None:
    with pytest.raises(ValueError, match="DataFrame vacío"):
        load_market_snapshot(
            pd.DataFrame(),
            snapshot_date="2026-11-28",
            dsn="postgresql://user:pass@localhost:5433/crypto_dw",
        )


def test_load_market_snapshot_executes_transactional_upserts(
    sample_transformed_df: pd.DataFrame,
) -> None:
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    with (
        patch("crypto_etl.load.psycopg2.connect", return_value=mock_conn) as mock_connect,
        patch("crypto_etl.load.execute_values") as mock_execute_values,
    ):
        loaded = load_market_snapshot(
            df=sample_transformed_df,
            snapshot_date="2026-11-28",
            dsn="postgresql://airflow:airflow@localhost:5433/crypto_dw",
        )

    assert loaded == 3
    mock_connect.assert_called_once_with("postgresql://airflow:airflow@localhost:5433/crypto_dw")
    assert mock_execute_values.call_count == 2
    assert mock_execute_values.call_args_list[0].args[1] == UPSERT_DIM_SQL
    assert mock_execute_values.call_args_list[1].args[1] == UPSERT_FACT_SQL
    mock_conn.close.assert_called_once()
