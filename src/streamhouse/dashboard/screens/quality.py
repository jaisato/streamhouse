"""Calidad: the latest day's results of the quality suites, its Art. 10 report and the Data Docs."""

from __future__ import annotations

import json
from dataclasses import asdict

import pandas as pd  # type: ignore[import-untyped]  # no stubs in the dev group
import streamlit as st
from pydantic import ValidationError

from streamhouse.dashboard import cache, views
from streamhouse.dashboard.quality import QualityUnreadable

st.title("Calidad")
try:
    settings = cache.dashboard_settings()
except ValidationError:
    views.stop_with_error(views.SETTINGS_INVALID)
if settings.data_docs_url.strip():
    st.link_button(
        "Abrir las Data Docs de Great Expectations",
        settings.data_docs_url,
        icon=":material/open_in_new:",
    )
else:  # nothing serves them unless told where
    st.caption(views.DATA_DOCS_NOT_LINKED)
try:
    snapshot = cache.quality_snapshot(cache.now().date())
except QualityUnreadable:  # the store, or a connection that could not be set up
    views.stop_with_error(QualityUnreadable.MESSAGE)
except ValueError:  # a setting of the store, or a quality root that names a pattern
    views.stop_with_error(views.SETTINGS_INVALID)
if snapshot is None:
    st.info(views.NO_QUALITY_RESULTS)
    st.stop()

st.subheader(f"Resultados del {snapshot.day:%d/%m/%Y}")
status = snapshot.art10_status
suites, critical, warnings, report = st.columns(4)
suites.metric("Suites", len(snapshot.suites))
critical.metric("Con fallos críticos", sum(row.critical_failures > 0 for row in snapshot.suites))
warnings.metric("Con avisos", sum(row.warning_failures > 0 for row in snapshot.suites))
report.metric(
    "Informe del Art. 10",
    "Sin informe" if status is None else views.ART10_STATUS.get(status, status),
)
st.dataframe(
    pd.DataFrame([asdict(row) for row in snapshot.suites]),
    hide_index=True,
    column_config={
        "suite": "Suite",
        "layer": "Capa",
        "success": "Correcta",
        "critical_failures": "Fallos críticos",
        "warning_failures": "Avisos",
    },
)

st.subheader("Informe del Art. 10")
if status is None:
    st.info("Sin informe del Art. 10 de ese día.")
else:
    st.dataframe(
        pd.DataFrame(
            [
                {
                    "name": metric.get("name"),
                    "value": metric.get("value"),
                    "threshold": metric.get("threshold"),
                    "status": views.ART10_STATUS.get(str(metric.get("status")), "—"),
                    "detail": json.dumps(metric.get("detail"), ensure_ascii=False),
                }
                for metric in snapshot.art10_metrics
            ]
        ),
        hide_index=True,
        column_config={
            "name": "Métrica",
            "value": "Valor",
            "threshold": "Umbral",
            "status": "Veredicto",
            "detail": "Detalle",
        },
    )
