"""Salud: the streaming queries as the control plane reports them, and the age of Gold."""

from __future__ import annotations

from dataclasses import asdict

import pandas as pd  # type: ignore[import-untyped]  # no stubs in the dev group
import streamlit as st
from pydantic import ValidationError

from streamhouse.dashboard import cache, views
from streamhouse.dashboard.data import GoldUnreadable
from streamhouse.dashboard.health import NOT_CONFIGURED

st.title("Salud")

st.subheader("Plano de control")
health = cache.control_plane_health()
if health is None:
    st.warning(NOT_CONFIGURED)
elif health.error is not None:
    st.error(health.error)
else:
    unhealthy = [query.name for query in health.queries if not query.healthy]
    if health.ok:
        st.success("Todas las queries están sanas.")
    elif unhealthy:
        st.error(f"Queries no sanas: {', '.join(unhealthy)}")
    else:
        st.error("El plano de control dice que no está sano.")
    if health.queries:
        st.dataframe(
            pd.DataFrame([asdict(query) for query in health.queries]),
            hide_index=True,
            column_config={
                "name": "Query",
                "healthy": "Sana",
                "active": "Activa",
                "last_progress_at": "Último progreso (UTC)",
                "batch_id": "Lote",
                "input_rows": "Filas del lote",
                "batch_duration_ms": "Duración del lote (ms)",
                "max_offsets_behind_latest": "Offsets por leer",
                "message": "Estado",
            },
        )
    if health.maintenance_running is not None:
        st.info(f"Mantenimiento en curso: {health.maintenance_running}")
    else:
        st.caption("Sin mantenimiento en curso.")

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
