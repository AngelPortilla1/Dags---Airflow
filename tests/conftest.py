"""Fixtures compartidos para la suite de pruebas del pipeline Crypto Market ETL."""

from __future__ import annotations

from typing import Any

import pandas as pd
import pytest

from crypto_etl.transform import transform_market_records


@pytest.fixture
def sample_raw_records() -> list[dict[str, Any]]:
    """Simula una respuesta realista del endpoint `/coins/markets` de CoinGecko."""
    return [
        {
            "id": "bitcoin",
            "symbol": "btc",
            "name": "Bitcoin",
            "current_price": 60000.0,
            "market_cap": 1_200_000_000_000.0,
            "total_volume": 25_000_000_000.0,
            "price_change_percentage_24h": 2.5,
            "market_cap_rank": 1,
            "high_24h": 61000.0,
            "low_24h": 58500.0,
            "circulating_supply": 19_700_000.0,
        },
        {
            "id": "ethereum",
            "symbol": "eth",
            "name": "Ethereum",
            "current_price": 2500.0,
            "market_cap": 300_000_000_000.0,
            "total_volume": 12_000_000_000.0,
            "price_change_percentage_24h": -1.5,
            "market_cap_rank": 2,
            "high_24h": 2600.0,
            "low_24h": 2450.0,
            "circulating_supply": 120_000_000.0,
        },
        {
            "id": "tether",
            "symbol": "usdt",
            "name": "Tether",
            "current_price": 1.0,
            "market_cap": 110_000_000_000.0,
            "total_volume": 40_000_000_000.0,
            "price_change_percentage_24h": None,
            "market_cap_rank": 3,
            "high_24h": None,
            "low_24h": None,
            "circulating_supply": 110_000_000_000.0,
        },
    ]


@pytest.fixture
def sample_transformed_df(sample_raw_records: list[dict[str, Any]]) -> pd.DataFrame:
    """DataFrame limpio y válido listo para pruebas de validación, carga y gráficos."""
    return transform_market_records(sample_raw_records, snapshot_date="2026-11-28")
