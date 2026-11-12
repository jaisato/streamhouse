"""Punto de carga: the energy of one charge point per UTC hour, and its sessions, over some days."""

from __future__ import annotations

import streamlit as st
from pydantic import ValidationError

from streamhouse.dashboard import cache, views
from streamhouse.dashboard.data import GoldUnreadable

st.title("Punto de carga")
try:
    charge_points = cache.charge_point_ids()
except GoldUnreadable:
    views.stop_with_error(GoldUnreadable.MESSAGE)
except ValidationError:
    views.stop_with_error(views.SETTINGS_INVALID)
if not charge_points:
    st.info("Gold no tiene puntos de carga todavía.")
    st.stop()

charge_point = st.selectbox("Punto de carga", charge_points)
first_day, last_day = views.day_range(cache.now().date(), key="charge_point_days")
try:
    energy = cache.charge_point_energy(charge_point, first_day, last_day)
    sessions = cache.sessions(first_day, last_day, None, charge_point)
except GoldUnreadable:
    views.stop_with_error(GoldUnreadable.MESSAGE)

st.subheader("Energía por hora")
st.metric("Energía de esos días (kWh)", float(energy["energy_kwh"].sum()), format="localized")
if energy.empty:
    st.info("Sin lecturas de este punto en esos días.")
else:
    st.bar_chart(energy, x="hour", y="energy_kwh", x_label="Hora (UTC)", y_label="Energía (kWh)")

st.subheader("Sesiones")
views.show_sessions(sessions)
