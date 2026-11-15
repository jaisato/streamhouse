"""Portabilidad: what the portability API answers the demo key, with the ``curl`` of each call.

The key comes from ``STREAMHOUSE_DASHBOARD_DEMO_API_KEY`` and is never shown: each command shows
it masked. Every status is the API's answer and is shown with its body; only a call that gets no
answer at all is an error of the page.
"""

from __future__ import annotations

import streamlit as st
from pydantic import ValidationError

from streamhouse.api.portability.records import RecordType
from streamhouse.config import DashboardDemoSettings
from streamhouse.dashboard import cache, views
from streamhouse.dashboard.api_client import ApiUnreachable, DemoApiClient, masked_curl

#: The rows each call that pages asks for: a demo, not an export.
PAGE_ROWS = "10"

st.title("Portabilidad")
st.caption(
    "Lo que la API de portabilidad devuelve al titular de la clave de demo, con el curl "
    "equivalente de cada llamada (la clave, enmascarada)."
)
try:
    settings = cache.dashboard_settings()
    api_url = settings.api_url
    curl_url = settings.public_api_url or api_url
except ValidationError:
    views.stop_with_error(views.SETTINGS_INVALID)
try:
    key = DashboardDemoSettings().demo_api_key
except ValidationError:
    st.warning(views.DEMO_KEY_MISSING)
    st.caption("Define STREAMHOUSE_DASHBOARD_DEMO_API_KEY con la clave de API de un titular.")
    st.stop()
try:
    client = DemoApiClient(api_url, key)
except ValueError:
    views.stop_with_error(views.DEMO_KEY_INVALID)

record_type = st.selectbox("Tipo de registro de /me/data", [str(kind) for kind in RecordType])
calls: list[tuple[str, dict[str, str] | None]] = [
    ("/me", None),
    ("/me/sessions", {"limit": PAGE_ROWS}),
    ("/me/data", {"type": record_type, "limit": PAGE_ROWS}),
]
for path, params in calls:
    st.subheader(f"GET {path}")
    st.code(masked_curl(curl_url, path, params), language="bash")
    try:
        status, body = client.get_json(path, params)
    except ApiUnreachable:
        views.stop_with_error(ApiUnreachable.MESSAGE)
    if status != 200:
        st.warning(f"La API ha respondido {status}.")
    if body is None:
        st.caption("La respuesta no es JSON.")
    else:
        st.json(body, expanded=1)
