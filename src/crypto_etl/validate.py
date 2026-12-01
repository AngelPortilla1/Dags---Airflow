"""Módulo de calidad de datos (Quality Gate) usando Pandera y reporte de conciliación."""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any

import pandas as pd
import pandera as pa
from pandera.errors import SchemaError, SchemaErrors

from crypto_etl.config import get_run_paths

logger = logging.getLogger(__name__)


class DataQualityError(ValueError):
    """Excepción de dominio lanzada cuando los datos no cumplen el contrato de calidad."""


def _check_high_gte_low(df: pd.DataFrame) -> pd.Series:
    """Verifica que `high_24h >= low_24h` en toda fila donde ambos valores existan."""
    both_present = df["high_24h"].notna() & df["low_24h"].notna()
    return (~both_present) | (df["high_24h"] >= df["low_24h"])


CRYPTO_MARKET_SCHEMA = pa.DataFrameSchema(
    columns={
        "coin_id": pa.Column(
            str,
            nullable=False,
            unique=True,
            checks=pa.Check.str_length(min_value=1),
        ),
        "symbol": pa.Column(
            str,
            nullable=False,
            checks=pa.Check.str_length(min_value=1),
        ),
        "name": pa.Column(
            str,
            nullable=False,
            checks=pa.Check.str_length(min_value=1),
        ),
        "snapshot_date": pa.Column(
            str,
            nullable=False,
            checks=pa.Check.str_matches(r"^\d{4}-\d{2}-\d{2}$"),
        ),
        "current_price": pa.Column(
            float,
            nullable=False,
            checks=pa.Check.greater_than(0),
        ),
        "market_cap": pa.Column(
            float,
            nullable=True,
            checks=pa.Check.greater_than_or_equal_to(0),
        ),
        "total_volume": pa.Column(
            float,
            nullable=True,
            checks=pa.Check.greater_than_or_equal_to(0),
        ),
        "price_change_pct_24h": pa.Column(
            float,
            nullable=True,
            checks=pa.Check.in_range(-100.0, 100000.0),
        ),
        "market_cap_rank": pa.Column(
            "Int64",
            nullable=True,
            checks=pa.Check.greater_than_or_equal_to(1),
        ),
        "high_24h": pa.Column(
            float,
            nullable=True,
            checks=pa.Check.greater_than_or_equal_to(0),
        ),
        "low_24h": pa.Column(
            float,
            nullable=True,
            checks=pa.Check.greater_than_or_equal_to(0),
        ),
        "circulating_supply": pa.Column(
            float,
            nullable=True,
            checks=pa.Check.greater_than_or_equal_to(0),
        ),
    },
    checks=[
        pa.Check(lambda df: len(df) >= 1, name="non_empty_dataframe"),
        pa.Check(_check_high_gte_low, name="high_24h_gte_low_24h"),
    ],
    strict=True,
    coerce=True,
)


def validate_market_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Valida el DataFrame contra `CRYPTO_MARKET_SCHEMA` en modo lazy.

    Recolecta todos los incumplimientos antes de fallar y lanza `DataQualityError`.
    """
    if df.empty:
        raise DataQualityError("El DataFrame está vacío; no cumple el mínimo de 1 registro.")

    try:
        validated_df = CRYPTO_MARKET_SCHEMA.validate(df, lazy=True)
    except (SchemaErrors, SchemaError) as exc:
        logger.error("Validación de calidad Pandera fallida:\n%s", exc)
        raise DataQualityError(f"Incumplimiento de reglas de calidad de datos: {exc}") from exc

    logger.info("Validación Pandera exitosa para %d registros.", len(validated_df))
    return validated_df


def _write_quality_report(report: dict[str, Any], target: Path) -> None:
    """Persiste el reporte de calidad de forma atómica en JSON UTF-8."""
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_suffix(".json.tmp")
    with tmp_path.open("w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2, ensure_ascii=False)
    os.replace(tmp_path, target)


def validate_processed_file(
    ds: str,
    processed_csv_path: Path | None = None,
    report_path: Path | None = None,
) -> dict[str, Any]:
    """Ejecuta el Quality Gate sobre el CSV procesado y guarda `quality_report.json`.

    Si la validación falla, persiste el reporte con `status='failed'` para trazabilidad
    y lanza `DataQualityError` para impedir la carga hacia PostgreSQL.
    """
    paths = get_run_paths(ds)
    source = processed_csv_path if processed_csv_path is not None else paths.processed_csv
    target = report_path if report_path is not None else paths.quality_report_json

    if not source.exists():
        raise FileNotFoundError(f"Archivo CSV procesado no encontrado para validar: {source}")

    df = pd.read_csv(source, encoding="utf-8")
    null_counts = {col: int(count) for col, count in df.isna().sum().items()}
    duplicate_ids = int(df["coin_id"].duplicated().sum()) if "coin_id" in df.columns else 0

    report: dict[str, Any] = {
        "snapshot_date": ds,
        "source_file": str(source),
        "row_count": int(len(df)),
        "duplicate_coin_ids": duplicate_ids,
        "null_counts": null_counts,
        "status": "pending",
        "errors": [],
    }

    try:
        validated_df = validate_market_dataframe(df)
    except DataQualityError as exc:
        report["status"] = "failed"
        report["errors"] = [str(exc)]
        _write_quality_report(report, target)
        logger.error("Reporte de calidad fallido guardado en %s", target)
        raise

    report["status"] = "passed"
    report["validated_row_count"] = int(len(validated_df))
    _write_quality_report(report, target)

    logger.info(
        "Quality Gate aprobado [%s]: %d filas válidas, %d duplicados. Reporte en %s",
        ds,
        len(validated_df),
        duplicate_ids,
        target,
    )
    return report
