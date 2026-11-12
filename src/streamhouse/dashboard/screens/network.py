"""Red: the network over the last 24 hours or 7 days, and its sessions and energy per region.

The four KPIs and the table per region are of the same sessions, those that started in the window
up to the instant they were read (:func:`streamhouse.dashboard.cache.network`), which the page
names: the regions add up to the KPIs.
"""

from __future__ import annotations

import streamlit as st
from pydantic import ValidationError

from streamhouse.dashboard import cache, views
from streamhouse.dashboard.data import GoldUnreadable

#: The windows the page offers, in hours; the first is the default.
WINDOWS = {"Últimas 24 horas": 24, "Últimos 7 días": 7 * 24}

st.title("Red")
window = WINDOWS[st.radio("Ventana", list(WINDOWS), horizontal=True, key="network_window")]
try:
    network = cache.network(window)
except GoldUnreadable:
    views.stop_with_error(GoldUnreadable.MESSAGE)
except ValidationError:
    views.stop_with_error(views.SETTINGS_INVALID)
kpis, regions = network.kpis, network.by_region

st.caption(f"Del {network.since:%d/%m/%Y %H:%M} al {network.until:%d/%m/%Y %H:%M} (UTC).")
sessions, energy, revenue, charge_points = st.columns(4)
sessions.metric(
    "Sesiones", kpis.sessions, format="localized", help="Las que empezaron en la ventana."
)
energy.metric(
    "Energía (kWh)",
    kpis.energy_kwh,
    format="localized",
    help="La de los recibos de esas sesiones; una sin recibo cuenta 0.",
)
revenue.metric(
    "Ingresos con IVA",
    kpis.revenue_eur,
    format="euro",
    help="El importe de los recibos de esas sesiones; una sin recibo cuenta 0.",
)
charge_points.metric(
    "Puntos de carga activos",
    kpis.active_charge_points,
    format="localized",
    help="Los que tuvieron al menos una de esas sesiones.",
)

st.subheader("Por región")
if regions.empty:
    st.info("Sin sesiones en la ventana.")
else:
    st.dataframe(
        regions,
        hide_index=True,
        column_config={
            "region": "Región",
            "sessions": "Sesiones",
            "energy_kwh": st.column_config.NumberColumn("Energía (kWh)", format="%.2f"),
        },
    )
    st.bar_chart(regions, x="region", y="energy_kwh", x_label="Región", y_label="Energía (kWh)")
