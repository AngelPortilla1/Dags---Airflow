"""Pruebas estructurales y de integridad del DAG de Apache Airflow."""

from __future__ import annotations

import ast
import importlib.util
from pathlib import Path

import pytest

DAG_FILE = Path(__file__).resolve().parents[1] / "dags" / "cryptopipeline.py"


def test_dag_file_has_no_heavy_top_level_imports() -> None:
    """Garantiza que el parseo del DAG no importe pandas, matplotlib ni psycopg2 en top-level."""
    tree = ast.parse(DAG_FILE.read_text(encoding="utf-8"))
    forbidden = {"pandas", "matplotlib", "numpy", "psycopg2", "pandera", "requests"}

    top_level_imports: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.Import):
            top_level_imports.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            top_level_imports.add(node.module.split(".")[0])

    assert top_level_imports.isdisjoint(forbidden), (
        f"Imports pesados detectados en top-level del DAG: {top_level_imports & forbidden}"
    )


def test_dag_file_uses_modern_schedule_and_expected_task_ids() -> None:
    source = DAG_FILE.read_text(encoding="utf-8")
    assert "schedule_interval=" not in source
    assert 'schedule="@daily"' in source
    for expected_task in (
        "descargar_datos_coingecko",
        "procesar_datos_csv",
        "validar_calidad_datos",
        "cargar_datos_postgres",
        "analizar_estadisticas",
        "generar_visualizaciones",
    ):
        assert expected_task in source


@pytest.mark.skipif(
    importlib.util.find_spec("airflow") is None,
    reason="apache-airflow solo está instalado dentro de la imagen Docker",
)
def test_airflow_dagbag_loads_without_import_errors() -> None:
    from airflow.models import DagBag

    dag_bag = DagBag(dag_folder=str(DAG_FILE.parent), include_examples=False)
    assert dag_bag.import_errors == {}
    assert "crypto_dashboard_completo" in dag_bag.dags
    dag = dag_bag.dags["crypto_dashboard_completo"]
    assert len(dag.tasks) == 6
