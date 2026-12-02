"""Dashboard interactivo de consumo BI (Streamlit + Plotly) sobre PostgreSQL (`crypto_dw`)."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from crypto_etl.queries import (
    compute_kpis,
    fetch_available_dates,
    fetch_coin_history,
    fetch_market_snapshot,
    load_quality_report,
)

st.set_page_config(
    page_title="Crypto Market DW Dashboard",
    page_icon="📊",
    layout="wide",
)


@st.cache_data(ttl=120)
def _cached_dates() -> list[str]:
    return fetch_available_dates()


@st.cache_data(ttl=120)
def _cached_snapshot(snapshot_date: str) -> pd.DataFrame:
    return fetch_market_snapshot(snapshot_date=snapshot_date)


@st.cache_data(ttl=120)
def _cached_history(coin_ids: tuple[str, ...]) -> pd.DataFrame:
    return fetch_coin_history(coin_ids=list(coin_ids))


def _format_billions(value: float) -> str:
    if value >= 1e12:
        return f"${value / 1e12:,.2f}T"
    if value >= 1e9:
        return f"${value / 1e9:,.2f}B"
    if value >= 1e6:
        return f"${value / 1e6:,.2f}M"
    return f"${value:,.2f}"


def main() -> None:
    st.title("📊 Crypto Market Analytics — Data Warehouse (`crypto_dw`)")
    st.caption(
        "Capa de consumo desacoplada leyendo snapshots diarios desde PostgreSQL 15 "
        "(cargados por Apache Airflow y validados con Pandera)."
    )

    with st.sidebar:
        st.header("Filtros")
        if st.button("Actualizar datos", use_container_width=True):
            st.cache_data.clear()

    try:
        available_dates = _cached_dates()
    except Exception as exc:
        st.error(
            f"No fue posible conectar con PostgreSQL (`crypto_dw`): {exc}\n\n"
            "Verifica que el contenedor `postgres` esté activo y que `CRYPTO_DW_DSN` esté definido."
        )
        return

    if not available_dates:
        st.info(
            "Aún no hay snapshots cargados en `fact_crypto_market_snapshots`. "
            "Ejecuta el DAG `crypto_dashboard_completo` en Apache Airflow para poblar el DW."
        )
        return

    with st.sidebar:
        selected_date = st.selectbox("Fecha de snapshot (`snapshot_date`)", available_dates)

    snapshot_df = _cached_snapshot(selected_date)
    if snapshot_df.empty:
        st.warning(f"No se encontraron registros para la fecha {selected_date}.")
        return

    all_symbols = list(snapshot_df["symbol"].dropna().unique())
    with st.sidebar:
        selected_symbols = st.multiselect(
            "Filtrar criptomonedas",
            options=all_symbols,
            default=all_symbols,
        )

    filtered_df = (
        snapshot_df[snapshot_df["symbol"].isin(selected_symbols)]
        if selected_symbols
        else snapshot_df
    )

    kpis = compute_kpis(filtered_df)
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Market Cap Total", _format_billions(kpis["total_market_cap"]))
    c2.metric("Volumen 24h", _format_billions(kpis["total_volume"]))
    c3.metric(
        "Dominancia BTC",
        f"{kpis['btc_dominance_pct']:.1f}%" if kpis["btc_dominance_pct"] is not None else "N/A",
    )
    c4.metric(
        "Top Gainer 24h",
        kpis["top_gainer_name"] or "N/A",
        f"{kpis['top_gainer_change']:+.2f}%" if kpis["top_gainer_change"] is not None else None,
    )
    c5.metric(
        "Top Loser 24h",
        kpis["top_loser_name"] or "N/A",
        f"{kpis['top_loser_change']:+.2f}%" if kpis["top_loser_change"] is not None else None,
    )

    tab_overview, tab_vol, tab_history, tab_quality = st.tabs(
        [
            "Mercado Actual",
            "Precio vs. Volumen y 24h",
            "Histórico SQL",
            "Datos y Calidad (Pandera)",
        ]
    )

    with tab_overview:
        col_left, col_right = st.columns(2)

        with col_left:
            top_prices = filtered_df.dropna(subset=["current_price"]).nlargest(10, "current_price")
            fig_prices = px.bar(
                top_prices,
                x="symbol",
                y="current_price",
                color="current_price",
                color_continuous_scale="Viridis",
                hover_data={"name": True, "market_cap_rank": True, "current_price": ":$,.2f"},
                title="Top 10 Criptomonedas por Precio Actual (USD)",
                labels={"symbol": "Símbolo", "current_price": "Precio (USD)"},
            )
            fig_prices.update_layout(coloraxis_showscale=False)
            st.plotly_chart(fig_prices, use_container_width=True)

        with col_right:
            valid_cap = filtered_df.dropna(subset=["market_cap"])
            valid_cap = valid_cap[valid_cap["market_cap"] > 0].sort_values(
                "market_cap", ascending=False
            )
            top_10_cap = valid_cap.head(10)[["name", "market_cap"]].copy()
            others_cap = (
                float(valid_cap.iloc[10:]["market_cap"].sum()) if len(valid_cap) > 10 else 0.0
            )
            if others_cap > 0:
                top_10_cap = pd.concat(
                    [top_10_cap, pd.DataFrame([{"name": "Otros", "market_cap": others_cap}])],
                    ignore_index=True,
                )
            fig_cap = px.pie(
                top_10_cap,
                names="name",
                values="market_cap",
                hole=0.4,
                title="Distribución de Market Cap (Top 10)",
            )
            st.plotly_chart(fig_cap, use_container_width=True)

    with tab_vol:
        col_scatter, col_bar = st.columns(2)

        with col_scatter:
            valid_log = filtered_df.dropna(subset=["total_volume", "current_price"])
            valid_log = valid_log[
                (valid_log["total_volume"] > 0) & (valid_log["current_price"] > 0)
            ]
            fig_scatter = px.scatter(
                valid_log,
                x="total_volume",
                y="current_price",
                color="price_change_pct_24h",
                color_continuous_scale="RdYlGn",
                size="market_cap",
                hover_name="name",
                hover_data={"symbol": True, "current_price": ":$,.4f", "total_volume": ":$,.0f"},
                log_x=True,
                log_y=True,
                title="Precio vs. Volumen (escala log-log)",
                labels={
                    "total_volume": "Volumen 24h (USD)",
                    "current_price": "Precio (USD)",
                    "price_change_pct_24h": "Cambio 24h (%)",
                },
            )
            st.plotly_chart(fig_scatter, use_container_width=True)

        with col_bar:
            valid_chg = filtered_df.dropna(subset=["price_change_pct_24h"]).sort_values(
                "price_change_pct_24h", ascending=True
            )
            fig_chg = px.bar(
                valid_chg,
                x="price_change_pct_24h",
                y="symbol",
                orientation="h",
                color="price_change_pct_24h",
                color_continuous_scale="RdYlGn",
                color_continuous_midpoint=0,
                hover_name="name",
                title="Cambio Porcentual 24h (%)",
                labels={"price_change_pct_24h": "Cambio 24h (%)", "symbol": "Criptomoneda"},
            )
            fig_chg.update_layout(coloraxis_showscale=False)
            st.plotly_chart(fig_chg, use_container_width=True)

    with tab_history:
        coin_options = dict(zip(snapshot_df["symbol"], snapshot_df["coin_id"], strict=False))
        default_hist = [s for s in ["BTC", "ETH", "SOL"] if s in coin_options] or list(
            coin_options.keys()
        )[:3]
        chosen_symbols = st.multiselect(
            "Selecciona monedas para comparar evolución histórica",
            options=list(coin_options.keys()),
            default=default_hist,
        )
        chosen_ids = tuple(coin_options[sym] for sym in chosen_symbols)
        history_df = _cached_history(chosen_ids)

        if history_df.empty or history_df["snapshot_date"].nunique() < 2:
            st.info(
                "Se necesitan al menos 2 fechas de snapshot en `fact_crypto_market_snapshots` "
                "para visualizar líneas de tendencia histórica. "
                f"Fechas cargadas actualmente: {len(available_dates)}."
            )
            if not history_df.empty:
                st.dataframe(history_df, use_container_width=True, hide_index=True)
        else:
            metric_choice = st.radio(
                "Métrica histórica",
                options=["current_price", "market_cap", "total_volume"],
                horizontal=True,
            )
            fig_hist = px.line(
                history_df,
                x="snapshot_date",
                y=metric_choice,
                color="symbol",
                markers=True,
                title=f"Evolución histórica de `{metric_choice}`",
            )
            st.plotly_chart(fig_hist, use_container_width=True)

    with tab_quality:
        st.subheader(f"Snapshot SQL (`{selected_date}`)")
        st.dataframe(
            filtered_df[
                [
                    "market_cap_rank",
                    "symbol",
                    "name",
                    "current_price",
                    "market_cap",
                    "total_volume",
                    "price_change_pct_24h",
                    "high_24h",
                    "low_24h",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )

        st.subheader("Observabilidad — Quality Gate (Pandera)")
        report = load_quality_report(selected_date)
        if report is None:
            st.info(
                f"No se encontró `quality_report.json` para `{selected_date}` "
                "en el volumen de datos montado."
            )
        else:
            q1, q2, q3 = st.columns(3)
            q1.metric("Estado Pandera", str(report.get("status", "unknown")).upper())
            q2.metric("Filas validadas", report.get("validated_row_count", report.get("row_count")))
            q3.metric("Duplicados coin_id", report.get("duplicate_coin_ids", 0))
            with st.expander("Ver JSON completo de calidad"):
                st.json(report)


if __name__ == "__main__":
    main()
