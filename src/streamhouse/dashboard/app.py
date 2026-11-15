"""The dashboard's entry point: ``streamlit run`` of this file navigates its six pages.

Each page is a script of ``screens/`` that ``st.navigation`` runs on every interaction; what they
read comes through :mod:`streamhouse.dashboard.cache`.

``streamhouse dashboard serve`` hands its process over to Streamlit, so the project's logging
(one JSON line per event on stdout, at ``STREAMHOUSE_LOG_LEVEL``, as every command logs) is set
up here, on the first run: the next ones find structlog configured and leave it as it is.
"""

from __future__ import annotations

import streamlit as st
import structlog

from streamhouse.config import get_settings
from streamhouse.logging import configure_logging

if not structlog.is_configured():
    _settings = get_settings()
    configure_logging(_settings.log_level, _settings.log_json, _settings.service)

# An emoji as the favicon: the browser draws it as a `data:` URI. Without one it takes each page's
# icon, and a `:material/…:` one becomes an address of fonts.gstatic.com, asked on every visit.
st.set_page_config(page_title="streamhouse", page_icon="⚡", layout="wide")
# The routes in Spanish, as the titles. The default page is served at the root, and its route
# must still be unique. None takes /quality/, which is left to whatever serves the Data Docs.
st.navigation(
    [
        st.Page(
            "screens/network.py", title="Red", icon=":material/hub:", url_path="red", default=True
        ),
        st.Page(
            "screens/charge_point.py",
            title="Punto de carga",
            icon=":material/ev_station:",
            url_path="punto-de-carga",
        ),
        st.Page(
            "screens/sessions.py",
            title="Sesiones",
            icon=":material/table_rows:",
            url_path="sesiones",
        ),
        st.Page(
            "screens/quality.py", title="Calidad", icon=":material/verified:", url_path="calidad"
        ),
        st.Page(
            "screens/health.py", title="Salud", icon=":material/monitor_heart:", url_path="salud"
        ),
        st.Page(
            "screens/portability.py",
            title="Portabilidad",
            icon=":material/badge:",
            url_path="portabilidad",
        ),
    ]
).run()
