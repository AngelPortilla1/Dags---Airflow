"""Pruebas unitarias para el módulo de extracción (`crypto_etl.extract`)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import requests

from crypto_etl.extract import build_http_session, extract_to_file, fetch_market_data


def _mock_session(payload: Any = None, side_effect: Exception | None = None) -> MagicMock:
    session = MagicMock(spec=requests.Session)
    if side_effect is not None:
        session.get.side_effect = side_effect
        return session

    response = MagicMock()
    response.raise_for_status.return_value = None
    response.json.return_value = payload
    session.get.return_value = response
    return session


def test_build_http_session_configures_retry_adapter() -> None:
    session = build_http_session(max_retries=4, backoff_factor=2.0)
    try:
        adapter = session.get_adapter("https://api.coingecko.com")
        assert adapter.max_retries.total == 4
        assert 429 in adapter.max_retries.status_forcelist
        assert adapter.max_retries.respect_retry_after_header is True
    finally:
        session.close()


def test_fetch_market_data_success(sample_raw_records: list[dict[str, Any]]) -> None:
    session = _mock_session(payload=sample_raw_records)

    result = fetch_market_data(per_page=3, session=session)

    assert len(result) == 3
    assert result[0]["id"] == "bitcoin"
    session.get.assert_called_once()
    _, kwargs = session.get.call_args
    assert kwargs["timeout"] == (5, 30)
    assert kwargs["params"]["per_page"] == 3


def test_fetch_market_data_raises_on_http_error() -> None:
    session = _mock_session(side_effect=requests.exceptions.Timeout("Read timed out"))

    with pytest.raises(requests.exceptions.Timeout):
        fetch_market_data(session=session)


@pytest.mark.parametrize("invalid_payload", [[], {"status": "error"}, None])
def test_fetch_market_data_rejects_empty_or_non_list_payload(invalid_payload: Any) -> None:
    session = _mock_session(payload=invalid_payload)

    with pytest.raises(ValueError, match="no es una lista JSON válida"):
        fetch_market_data(session=session)


def test_extract_to_file_writes_utf8_json_atomically(
    tmp_path: Path,
    sample_raw_records: list[dict[str, Any]],
) -> None:
    session = _mock_session(payload=sample_raw_records)
    output_file = tmp_path / "raw" / "dt=2026-11-28" / "crypto_full.json"

    saved_path = extract_to_file(ds="2026-11-28", output_path=output_file, session=session)

    assert saved_path == output_file
    assert output_file.exists()
    assert not output_file.with_suffix(".json.tmp").exists()

    loaded = json.loads(output_file.read_text(encoding="utf-8"))
    assert len(loaded) == 3
    assert loaded[1]["symbol"] == "eth"
