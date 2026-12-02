# Crypto Market ETL con Apache Airflow y PostgreSQL

[![CI - Lint, Unit & SQL Integration Tests](https://github.com/AngelPortilla1/Dags---Airflow/actions/workflows/ci.yml/badge.svg?branch=develop)](https://github.com/AngelPortilla1/Dags---Airflow/actions/workflows/ci.yml)
![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![Apache Airflow 2.8.1](https://img.shields.io/badge/Apache%20Airflow-2.8.1-017CEE?logo=apacheairflow&logoColor=white)
![PostgreSQL 15](https://img.shields.io/badge/PostgreSQL-15-4169E1?logo=postgresql&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker%20Compose-Reproducible-2496ED?logo=docker&logoColor=white)

Pipeline **ETL diario, modular e idempotente** que extrae métricas de mercado de las 20 principales criptomonedas desde la API pública de CoinGecko, aplica un **Quality Gate** declarativo con **Pandera**, persiste snapshots históricos en **PostgreSQL (`crypto_dw`)** mediante `UPSERT` transaccional y genera reportes estadísticos y visualizaciones particionadas por fecha lógica (`dt=YYYY-MM-DD`).

---

## Arquitectura del Sistema

```mermaid
flowchart LR
    API["CoinGecko API v3\n(/coins/markets)"] -->|HTTP GET + Retry 429/5xx| E["1. Extract\nsrc/crypto_etl/extract.py"]
    E -->|Atomic JSON UTF-8| RAW[("data/raw/dt=YYYY-MM-DD/")]
    RAW --> T["2. Transform\nsrc/crypto_etl/transform.py"]
    T -->|CSV limpio sin coerción a 0| PROC[("data/processed/dt=YYYY-MM-DD/")]
    PROC --> V["3. Quality Gate (Pandera)\nsrc/crypto_etl/validate.py"]
    V -->|quality_report.json| QR[("Reporte de Calidad")]
    V -->|Validación aprobada| L["4. Load (UPSERT)\nsrc/crypto_etl/load.py"]
    L -->|Transacción atómica + Conciliación| DW[("PostgreSQL 15\ncrypto_dw")]
    L --> A["5a. Analyze\nanalysis_summary.json"]
    L --> G["5b. Batch Charts (Agg)\ndata/charts/dt=YYYY-MM-DD/"]
    DW -->|SQL parametrizado| BI["Capa de Consumo BI\nStreamlit + Plotly (:8501)"]
    QR -.->|Observabilidad| BI
```

### Vista visual del flujo base
![Flujo del pipeline](docs/crypto-pipeline.svg)

---

## Infraestructura Docker, Red y Puertos

Todos los servicios se levantan con un único `docker-compose.yaml` dentro de una red privada de Docker, exponiendo hacia `localhost` solo los puertos necesarios para operar el sistema:

![Infraestructura Docker, Red y Puertos — Crypto Market ETL](docs/docker_topologia_excalidraw.jpg)

> Versión vectorial editable en Excalidraw: [`docs/docker_topologia.excalidraw`](docs/docker_topologia.excalidraw) (abrir en [excalidraw.com](https://excalidraw.com)).

| Servicio | Imagen | Puerto Host → Contenedor | Rol y seguridad |
|---|---|---|---|
| `postgres` | `postgres:15` | `127.0.0.1:5433` → `5432` | Aloja BD `airflow` (metadatos) y `crypto_dw` (DW analítico) con `healthcheck`. |
| `airflow-init` | `crypto-airflow:2.8.1-py311` | — | Ejecuta `airflow db migrate` y crea el usuario admin de forma idempotente (`Exited 0`). |
| `airflow-webserver` | `crypto-airflow:2.8.1-py311` | `8080` → `8080` | Interfaz web de Airflow con `healthcheck` en `/health`. |
| `airflow-scheduler` | `crypto-airflow:2.8.1-py311` | — | Orquesta y ejecuta las 6 tareas del DAG (`LocalExecutor`, volúmenes `:rw`). |
| `dashboard` | `crypto-dashboard:1.1.0` | `127.0.0.1:8501` → `8501` | App Streamlit + Plotly (usuario no-root `appuser`, volúmenes `:ro`, `healthcheck`). |

---

## Flujo del DAG (`crypto_dashboard_completo`)

Orquestado diariamente (`schedule="@daily"`) con **Airflow TaskFlow API** (`@dag`, `@task`), `catchup=False`, `max_active_runs=1`, `retries=2`, `execution_timeout=5m` y sin imports pesados en el nivel superior del archivo DAG:

1. **`descargar_datos_coingecko`**: Consulta CoinGecko con `timeout=(5, 30)` y backoff exponencial ante HTTP `429`/`5xx`, guardando `crypto_full.json` de forma atómica en `data/raw/dt={{ ds }}/`.
2. **`procesar_datos_csv`**: Normaliza tipos y símbolos, preserva valores nulos reales (`NaN`/`NULL` sin distorsionar a `0`) y deduplica por `coin_id` en `data/processed/dt={{ ds }}/crypto_processed.csv`.
3. **`validar_calidad_datos`**: Ejecuta el contrato `CRYPTO_MARKET_SCHEMA` en **Pandera** (`strict=True`, `lazy=True`), verifica unicidad, rangos financieros (`current_price > 0`, `high_24h >= low_24h`) y genera `quality_report.json`. Si falla, detiene el pipeline antes de tocar la base de datos.
4. **`cargar_datos_postgres`**: Ejecuta `UPSERT` transaccional (`INSERT ... ON CONFLICT DO UPDATE`) hacia `dim_cryptocurrencies` y `fact_crypto_market_snapshots`, verificando conciliación exacta (`loaded_rows == expected_rows`).
5. **`analizar_estadisticas`** y **`generar_visualizaciones`** *(en paralelo)*: Calculan métricas resumen del día (`analysis_summary.json`) y generan 4 gráficos individuales + dashboard consolidado (`00_dashboard_completo.png`) en `data/charts/dt={{ ds }}/`.

---

## Modelo de Datos en PostgreSQL (`crypto_dw`)

La base analítica `crypto_dw` se inicializa automáticamente mediante [init_dw.sh](docker/postgres/init_dw.sh) y [schema.sql](sql/schema.sql), completamente aislada de la base de metadatos de Airflow (`airflow`).

```mermaid
erDiagram
    dim_cryptocurrencies ||--o{ fact_crypto_market_snapshots : "coin_id"

    dim_cryptocurrencies {
        varchar coin_id PK
        varchar symbol
        varchar name
        timestamptz updated_at
    }

    fact_crypto_market_snapshots {
        varchar coin_id PK,FK
        date snapshot_date PK
        numeric current_price "CHECK > 0"
        numeric market_cap "CHECK >= 0"
        numeric total_volume "CHECK >= 0"
        numeric price_change_pct_24h
        int market_cap_rank "CHECK >= 1"
        numeric high_24h "CHECK >= low_24h"
        numeric low_24h
        numeric circulating_supply
        timestamptz extracted_at
    }
```

### Consultas SQL de ejemplo

```sql
-- Top 5 criptomonedas del snapshot más reciente (vista analítica)
SELECT snapshot_date, market_cap_rank, symbol, name, current_price, price_change_pct_24h
FROM vw_latest_crypto_market
LIMIT 5;

-- Evolución diaria histórica de Bitcoin
SELECT snapshot_date, current_price, market_cap, total_volume, price_change_pct_24h
FROM fact_crypto_market_snapshots
WHERE coin_id = 'bitcoin'
ORDER BY snapshot_date DESC;
```

---

## Requisitos e Instalación Rápida

### Prerrequisitos
- **Docker Desktop** (con Docker Compose v2)
- **[uv](https://docs.astral.sh/uv/)** (para entorno local de desarrollo, linting y pruebas)

### 1. Configurar variables de entorno
Copia la plantilla y genera una clave Fernet segura:

```bash
cp .env.example .env
```

Genera `AIRFLOW_FERNET_KEY` con Python:

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Pega el resultado en tu archivo `.env` (nunca se sube a Git). Si ya tienes PostgreSQL corriendo localmente en el puerto `5432`, la configuración por defecto expone el contenedor en `127.0.0.1:5433` (`POSTGRES_HOST_PORT=5433`) sin afectar la red interna de Airflow.

### 2. Levantar el stack con Docker Compose

```bash
docker compose up -d --build
```

El servicio `airflow-init` ejecuta automáticamente `airflow db migrate` y crea el usuario administrador de forma idempotente. Verifica que los servicios estén saludables:

```bash
docker compose ps
```

Abre la interfaz web de **Airflow** en **http://localhost:8080** (`admin` / `admin`) para activar y ejecutar el DAG `crypto_dashboard_completo`.

Una vez cargado al menos un snapshot en `crypto_dw`, abre el **Dashboard interactivo (Streamlit + Plotly)** en:
- **http://localhost:8501**

> **Conexión desde herramientas BI externas (DBeaver / Power BI):** PostgreSQL expone `crypto_dw` en `127.0.0.1:5433` (configurable vía `POSTGRES_HOST_PORT` en `.env`), listo para conectar consultas SQL o modelos estrella externos.

### 3. Probar una corrida completa desde CLI (opcional)

```bash
docker compose exec airflow-scheduler airflow dags test crypto_dashboard_completo 2026-11-27
docker compose exec postgres psql -U airflow -d crypto_dw -c "SELECT * FROM vw_latest_crypto_market LIMIT 5;"
```

---

## Pruebas Automatizadas y Calidad de Código

El entorno local se gestiona con `uv` y está validado automáticamente en **GitHub Actions** ([ci.yml](.github/workflows/ci.yml)) en cada Pull Request:

```bash
# Instalar dependencias locales (runtime + dev)
uv sync

# Análisis estático y estilo con Ruff
uv run ruff check src/ dags/ dashboard/ tests/

# Ejecutar suite de pruebas unitarias (32 tests sin red ni Docker)
uv run pytest

# Ejecutar prueba de integración real contra PostgreSQL
TEST_POSTGRES_DSN="postgresql://airflow:airflow@127.0.0.1:5433/crypto_dw" uv run pytest tests/test_load_integration.py
```

---

## Estructura del Repositorio

```text
.
├── .github/workflows/
│   └── ci.yml                  # CI: Ruff, Pytest y prueba de integración con PostgreSQL 15
├── dags/
│   └── cryptopipeline.py       # DAG ligero en TaskFlow API (sin imports pesados)
├── dashboard/
│   ├── app.py                  # Dashboard interactivo (Streamlit + Plotly) sobre crypto_dw
│   └── requirements.txt        # Dependencias mínimas del contenedor dashboard
├── docker/postgres/
│   └── init_dw.sh              # Inicialización automática de la base crypto_dw
├── docs/
│   ├── crypto-pipeline.svg             # Diagrama visual del flujo ETL
│   ├── docker_topologia_excalidraw.jpg # Diagrama Excalidraw de contenedores, red y puertos
│   └── docker_topologia.excalidraw     # Versión vectorial editable (Excalidraw v2)
├── sql/
│   └── schema.sql              # DDL: dim_cryptocurrencies, fact_crypto_market_snapshots y vista
├── src/crypto_etl/
│   ├── config.py               # Configuración centralizada y particionado dt=<ds>
│   ├── extract.py              # Cliente HTTP CoinGecko con Retry 429/5xx y escritura atómica
│   ├── transform.py            # Limpieza sin coerción de nulos a 0, deduplicación y métricas
│   ├── validate.py             # Quality Gate con Pandera y generación de quality_report.json
│   ├── load.py                 # Carga transaccional idempotente (UPSERT) a PostgreSQL
│   ├── queries.py              # Consultas SQL parametrizadas y KPIs ejecutivos para BI
│   └── visualize.py            # Gráficos batch headless (Agg) sin duplicación de código
├── tests/                      # Suite Pytest (unitarias, Pandera, BI queries, AST DAG e integración SQL)
├── .env.example                # Plantilla segura de variables de entorno
├── Dockerfile                  # Imagen apache/airflow:2.8.1-python3.11 + requirements.txt
├── Dockerfile.dashboard        # Imagen ligera python:3.11-slim (non-root) para Streamlit
├── docker-compose.yaml         # Postgres 15, airflow-init, webserver, scheduler y dashboard (:8501)
├── pyproject.toml              # Dependencias (uv), configuración de Ruff y Pytest
└── requirements.txt            # Dependencias fijadas para el contenedor Airflow
```

---

## Decisiones Técnicas Clave

- **Idempotencia end-to-end:** Todas las rutas se particionan por la fecha lógica de Airflow (`dt={{ ds }}`) con escritura atómica (`.tmp` → `os.replace`), y la carga SQL usa `INSERT ... ON CONFLICT (coin_id, snapshot_date) DO UPDATE` dentro de una transacción atómica. Re-ejecutar un día no genera duplicados.
- **Separación de bases de datos:** Los datos analíticos viven en `crypto_dw`, aislados de la base de metadatos internos de Airflow (`airflow`).
- **Calidad de datos preventiva:** **Pandera** con `lazy=True` reporta todos los errores de un lote en `quality_report.json` y bloquea cargas corruptas antes de tocar PostgreSQL, preservando `NULL`/`NaN` reales en lugar de reemplazar nulos financieros por `0`.
- **DAG ligero y código testeable:** Toda la lógica ETL reside en `src/crypto_etl/`, permitiendo probar el 100% de las reglas de negocio con `pytest` en segundos sin levantar Airflow.
- **CI con PostgreSQL real:** GitHub Actions valida no solo el estilo y las pruebas unitarias con mocks, sino también `sql/schema.sql` y el comportamiento real de `UPSERT` sobre un *service container* de `postgres:15`.
