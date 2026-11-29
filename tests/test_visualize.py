"""Pruebas unitarias para el módulo de visualización (`crypto_etl.visualize`)."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from crypto_etl.visualize import generate_all_charts


def test_generate_all_charts_creates_five_png_files(
    tmp_path: Path,
    sample_transformed_df: pd.DataFrame,
) -> None:
    csv_path = tmp_path / "processed.csv"
    charts_dir = tmp_path / "charts"
    sample_transformed_df.to_csv(csv_path, index=False, encoding="utf-8")

    generated = generate_all_charts(
        ds="2026-11-28",
        processed_csv_path=csv_path,
        charts_dir=charts_dir,
    )

    assert len(generated) == 5
    expected_names = {
        "00_dashboard_completo.png",
        "01_precios_actuales.png",
        "02_market_cap_distribucion.png",
        "03_precio_vs_volumen.png",
        "04_cambios_24h.png",
    }
    assert {path.name for path in generated} == expected_names
    assert all(path.exists() and path.stat().st_size > 0 for path in generated)


def test_generate_all_charts_raises_on_missing_csv(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        generate_all_charts(
            ds="2026-11-28",
            processed_csv_path=tmp_path / "missing.csv",
            charts_dir=tmp_path / "charts",
        )
