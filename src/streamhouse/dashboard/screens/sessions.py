"""Sesiones: the sessions of some days and of one region or all, and how their duration and their
energy spread."""

from __future__ import annotations

import streamlit as st
from pydantic import ValidationError

from streamhouse.dashboard import cache, views
from streamhouse.dashboard.data import GoldUnreadable

st.title("Sesiones")
first_day, last_day = views.day_range(cache.now().date(), key="sessions_days")
try:
    regions = cache.sessions_by_region(first_day, last_day)
except GoldUnreadable:
    views.stop_with_error(GoldUnreadable.MESSAGE)
except ValidationError:
    views.stop_with_error(views.SETTINGS_INVALID)

# The regions with a session in the days; one without a region is only among all of them.
options = [views.ALL_REGIONS, *(region for region in regions["region"] if isinstance(region, str))]
region = st.selectbox("Región", options)
try:
    frame = cache.sessions(
        first_day, last_day, None if region == views.ALL_REGIONS else region, None
    )
except GoldUnreadable:
    views.stop_with_error(GoldUnreadable.MESSAGE)

shown = views.show_sessions(frame)
if not shown.empty:
    st.subheader("Distribución")
    duration, energy = st.columns(2)
    for column, source, label in (
        (duration, "duration_min", "Duración (min)"),
        (energy, "energy_kwh", "Energía (kWh)"),
    ):
        histogram = views.histogram(shown[source], label)
        if histogram.empty:  # no row has it (sessions still open): no chart, which would be empty
            column.caption(f"{label}: ninguna sesión de la tabla lo tiene.")
        else:
            column.bar_chart(histogram, x=label, y="Sesiones", sort=False)
    st.caption(views.DISTRIBUTION_NOTE)
