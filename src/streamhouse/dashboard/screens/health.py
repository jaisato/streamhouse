"""Salud: control plane queries, Kafka lag, driver heap, API metrics, platform alerts and Gold."""

from __future__ import annotations

from typing import Any

import pandas as pd  # type: ignore[import-untyped]  # no stubs in the dev group
import streamlit as st
from pydantic import ValidationError

from streamhouse.dashboard import cache, views
from streamhouse.dashboard.data import GoldUnreadable
from streamhouse.dashboard.health import (
    NOT_CONFIGURED,
    ApiOverview,
    HealthSnapshot,
    QueryRow,
    platform_alerts,
)

_MIB = 1024 * 1024
_GIB = 1024**3


def _query_table_row(query: QueryRow) -> dict[str, Any]:
    state_mib = None if query.state_memory_bytes is None else query.state_memory_bytes / _MIB
    return {
        "name": query.name,
        "healthy": query.healthy,
        "active": query.active,
        "last_progress_at": query.last_progress_at,
        "age_s": query.age_s,
        "batch_id": query.batch_id,
        "input_rows": query.input_rows,
        "batch_duration_ms": query.batch_duration_ms,
        "max_offsets_behind_latest": query.max_offsets_behind_latest,
        "state_mib": state_mib,
        "state_rows": query.state_rows,
        "message": query.message,
    }


def _render_control_plane(health: HealthSnapshot | None) -> None:
    st.subheader("Plano de control")
    if health is None:
        st.warning(NOT_CONFIGURED)
        return
    if health.error is not None:
        st.error(health.error)
        return

    unhealthy = [query.name for query in health.queries if not query.healthy]
    if health.ok:
        st.success("Todas las queries están sanas.")
    elif unhealthy:
        st.error(f"Queries no sanas: {', '.join(unhealthy)}")
    else:
        st.error("El plano de control dice que no está sano.")

    if health.queries:
        st.dataframe(
            pd.DataFrame([_query_table_row(query) for query in health.queries]),
            hide_index=True,
            column_config={
                "name": "Query",
                "healthy": "Sana",
                "active": "Activa",
                "last_progress_at": "Último progreso (UTC)",
                "age_s": st.column_config.NumberColumn(
                    "Edad del último progreso (s)", format="%.1f"
                ),
                "batch_id": "Lote",
                "input_rows": "Filas del lote",
                "batch_duration_ms": "Duración del lote (ms)",
                "max_offsets_behind_latest": "Offsets por leer",
                "state_mib": st.column_config.NumberColumn("Estado (MiB)", format="%.2f"),
                "state_rows": "Filas de estado",
                "message": "Estado",
            },
        )

    if health.maintenance_running is not None:
        st.info(f"Mantenimiento en curso: {health.maintenance_running}")
    else:
        st.caption("Sin mantenimiento en curso.")

    if health.kafka_lag:
        st.subheader("Retraso de Kafka")
        lag = pd.DataFrame(health.kafka_lag, columns=["topic", "offsets"])
        st.bar_chart(lag, x="topic", y="offsets", x_label="Topic", y_label="Offsets")

    if health.jvm_heap is not None:
        st.subheader("Driver")
        used_bytes, max_bytes = health.jvm_heap
        st.metric("Heap del driver", f"{used_bytes / _GIB:.2f} / {max_bytes / _GIB:.2f} GiB")


def _format_seconds(seconds: float | None) -> str:
    return "—" if seconds is None else f"{seconds:.0f} s"


def _render_api() -> ApiOverview | None:
    st.subheader("API")
    try:
        api = cache.api_snapshot()
    except ValidationError:
        st.error(views.SETTINGS_INVALID)
        return None
    if api is None:
        st.caption("Métricas de la API sin configurar.")
        return None
    if api.error is not None:
        st.error(api.error)
        return api

    st.caption("Acumulado desde el arranque de la API.")
    req_col, err_col, p95_col = st.columns(3)
    req_col.metric("Peticiones", str(api.requests))
    err_col.metric(
        "% 5xx",
        "—" if api.error_ratio is None else f"{api.error_ratio * 100:.2f} %",
    )
    p95_col.metric("p95 (ms)", "—" if api.p95_ms is None else f"{api.p95_ms:.1f}")

    exp_col, wait_col, anchor_col = st.columns(3)
    exp_col.metric(
        "Exportaciones pendientes",
        "—" if api.exports_pending is None else str(api.exports_pending),
    )
    wait_col.metric("La más antigua", _format_seconds(api.oldest_pending_s))
    anchor_col.metric("Ancla de la auditoría", _format_seconds(api.anchor_age_s))

    rejected = [(reason, count) for reason, count in api.auth_failures.items() if count > 0]
    if rejected:
        st.dataframe(
            pd.DataFrame(rejected, columns=["reason", "count"]),
            hide_index=True,
            column_config={"reason": "Causa (401)", "count": "Rechazos"},
        )
    else:
        st.caption("Sin rechazos 401.")
    return api


def _render_alerts(health: HealthSnapshot | None, api: ApiOverview | None) -> None:
    st.subheader("Alertas")
    try:
        thresholds = cache.alert_thresholds()
    except ValueError:
        st.error(views.SETTINGS_INVALID)
        return

    alerts = platform_alerts(health, api, thresholds)
    if not alerts:
        st.success("Sin alertas.")
        return
    for alert in alerts:
        line = f"{alert.tag()}: {alert.summary}"
        if alert.severity == "critical":
            st.error(line)
        else:
            st.warning(line)


@st.fragment(run_every=cache.HEALTH_TTL_S)
def _live_health() -> None:
    health = cache.health_snapshot()
    _render_control_plane(health)
    api = _render_api()
    _render_alerts(health, api)


st.title("Salud")
_live_health()

st.subheader("Gold")
try:
    last_update = cache.gold_last_update()
except GoldUnreadable:
    st.error(GoldUnreadable.MESSAGE)
except ValidationError:
    st.error(views.SETTINGS_INVALID)
else:
    if last_update is None:
        st.info("Gold no tiene sesiones todavía.")
    else:
        st.metric(
            "Antigüedad de Gold",
            views.format_age(cache.now() - last_update),
            help="Desde el último cambio de una sesión que Gold tiene; se reconstruye cada hora.",
        )
