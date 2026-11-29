"""Pruebas unitarias para el módulo de calidad de datos (`crypto_etl.validate`)."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from crypto_etl.validate import (
    DataQualityError,
    validate_market_dataframe,
    validate_processed_file,
)


def test_validate_market_dataframe_accepts_valid_data(sample_transformed_df: pd.DataFrame) -> None:
    validated = validate_market_dataframe(sample_transformed_df)
    assert len(validated) == len(sample_transformed_df)


def test_validate_market_dataframe_rejects_empty_df() -> None:
    with pytest.raises(DataQualityError, match="está vacío"):
        validate_market_dataframe(pd.DataFrame())


def test_validate_market_dataframe_rejects_negative_price_and_inverted_high_low(
    sample_transformed_df: pd.DataFrame,
) -> None:
    invalid_df = sample_transformed_df.copy()
    invalid_df.loc[0, "current_price"] = -10.0
    invalid_df.loc[1, "high_24h"] = 100.0
    invalid_df.loc[1, "low_24h"] = 200.0

    with pytest.raises(DataQualityError) as exc_info:
        validate_market_dataframe(invalid_df)

    # Modo lazy=True debe reportar ambos incumplimientos simultáneamente
    message = str(exc_info.value)
    assert "greater_than" in message
    assert "high_24h_gte_low_24h" in message


def test_validate_market_dataframe_rejects_duplicate_coin_ids(
    sample_transformed_df: pd.DataFrame,
) -> None:
    duplicated_df = pd.concat(
        [sample_transformed_df, sample_transformed_df.iloc[[0]]],
        ignore_index=True,
    )

    with pytest.raises(DataQualityError, match="coin_id"):
        validate_market_dataframe(duplicated_df)


def test_validate_market_dataframe_rejects_missing_required_column(
    sample_transformed_df: pd.DataFrame,
) -> None:
    missing_col_df = sample_transformed_df.drop(columns=["current_price"])

    with pytest.raises(DataQualityError, match="current_price"):
        validate_market_dataframe(missing_col_df)


def test_validate_processed_file_writes_passed_report(
    tmp_path: Path,
    sample_transformed_df: pd.DataFrame,
) -> None:
    csv_path = tmp_path / "processed.csv"
    report_path = tmp_path / "quality_report.json"
    sample_transformed_df.to_csv(csv_path, index=False, encoding="utf-8")

    report = validate_processed_file(
        ds="2026-11-28",
        processed_csv_path=csv_path,
        report_path=report_path,
    )

    assert report["status"] == "passed"
    assert report["validated_row_count"] == 3
    assert report_path.exists()
    persisted = json.loads(report_path.read_text(encoding="utf-8"))
    assert persisted["status"] == "passed"


def test_validate_processed_file_writes_failed_report_before_raising(
    tmp_path: Path,
    sample_transformed_df: pd.DataFrame,
) -> None:
    bad_df = sample_transformed_df.copy()
    bad_df.loc[0, "current_price"] = 0.0
    csv_path = tmp_path / "processed.csv"
    report_path = tmp_path / "quality_report.json"
    bad_df.to_csv(csv_path, index=False, encoding="utf-8")

    with pytest.raises(DataQualityError):
        validate_processed_file(
            ds="2026-11-28",
            processed_csv_path=csv_path,
            report_path=report_path,
        )

    assert report_path.exists()
    persisted = json.loads(report_path.read_text(encoding="utf-8"))
    assert persisted["status"] == "failed"
    assert len(persisted["errors"]) == 1
