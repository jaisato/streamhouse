"""What more than one page of the dashboard shows: fixed texts, the table of sessions, the days.

A page shows a fixed text when a source fails, never the error's own: it would name a path or a
URL, and could quote a secret. The sources' texts are their errors' ``MESSAGE``; those of the
dashboard's own configuration are here.
"""

from __future__ import annotations

from datetime import date, timedelta
from itertools import pairwise
from typing import Any, NoReturn

import numpy as np
import pandas as pd  # type: ignore[import-untyped]  # no stubs in the dev group
import streamlit as st

from streamhouse.dashboard import cache

#: A setting of the dashboard or of the store is missing or not valid.
SETTINGS_INVALID = "La configuración del cuadro de mando no es válida."
#: The portability demo without ``STREAMHOUSE_DASHBOARD_DEMO_API_KEY``.
DEMO_KEY_MISSING = "Clave de demo sin configurar"
#: A demo key that cannot go in a header as it is (it is never shown).
DEMO_KEY_INVALID = (
    "La clave de demo no es válida: debe ser ASCII imprimible, sin espacios ni saltos de línea "
    "alrededor."
)
#: No day with a suite's results within the days the quality page looks back.
NO_QUALITY_RESULTS = f"Sin resultados de calidad en los últimos {cache.QUALITY_LOOKBACK_DAYS} días"
#: The quality page without ``STREAMHOUSE_DASHBOARD_DATA_DOCS_URL``: where the Data Docs are.
DATA_DOCS_NOT_LINKED = (
    "Las Data Docs de Great Expectations se publican en el bucket de calidad (data_docs/). "
    "Para enlazarlas desde aquí, define STREAMHOUSE_DASHBOARD_DATA_DOCS_URL."
)
#: The option of the sessions page for every region.
ALL_REGIONS = "Todas"
#: Under the distributions of the sessions page: they count the rows of its table.
DISTRIBUTION_NOTE = "Sobre las sesiones de la tabla."
#: The verdicts of the Art. 10 report.
ART10_STATUS = {
    "pass": "Cumple",
    "breach": "Incumple",
    "insufficient_data": "Datos insuficientes",
}
#: The columns of a table of sessions, as ``GoldReader.sessions`` names them, in Spanish.
SESSION_COLUMNS: dict[str, Any] = {
    "session_id": "Sesión",
    "charge_point_id": "Punto de carga",
    "site_id": "Sitio",
    "region": "Región",
    "started_at": "Inicio (UTC)",
    "ended_at": "Fin (UTC)",
    "duration_min": "Duración (min)",
    "energy_kwh": "Energía (kWh)",
    "price_total": "Importe con IVA (€)",
    "stop_reason": "Motivo del fin",
    "is_complete": "Completa",
}


def stop_with_error(text: str) -> NoReturn:
    """Show ``text`` as the page's error and end this run of the page."""
    st.error(text)
    st.stop()


def day_range(today: date, *, key: str) -> tuple[date, date]:
    """A range of whole UTC days, by default the seven up to ``today``.

    While only its first day is chosen the page stops here, saying that the last one is missing.
    """
    chosen = st.date_input(
        "Días (UTC)",
        value=(today - timedelta(days=6), today),
        format="DD/MM/YYYY",
        key=key,
    )
    if isinstance(chosen, tuple) and len(chosen) == 2:
        first, last = chosen
        return first, last
    st.info("Elige también el último día.")
    st.stop()


def show_sessions(frame: pd.DataFrame) -> pd.DataFrame:
    """A table of the newest :data:`cache.SESSIONS_SHOWN` of ``frame``; what it shows.

    ``frame`` comes from :func:`cache.sessions`, with one row more than a table shows when there
    are more: then a line above the table says so.
    """
    if frame.empty:
        st.info("Sin sesiones en esos días.")
        return frame
    shown = frame.head(cache.SESSIONS_SHOWN)
    if len(frame) > len(shown):
        st.caption(f"Hay más sesiones en esos días: se muestran las {len(shown)} más recientes.")
    st.dataframe(shown, hide_index=True, column_config=SESSION_COLUMNS)
    return shown


def histogram(values: pd.Series, label: str, bins: int = 10) -> pd.DataFrame:
    """How many of ``values`` (nulls left out) fall in each of ``bins`` equal intervals.

    One row per interval, in order: ``label`` names it (``"<from>-<to>"``) and ``Sesiones``
    counts its values. Values all equal, or too close for ``bins`` distinct intervals, are one
    interval; no values, no rows.
    """
    present = values.dropna().astype(float)
    if present.empty:
        return pd.DataFrame({label: pd.Series(dtype=str), "Sesiones": pd.Series(dtype=int)})
    low, high = float(present.min()), float(present.max())
    if low == high:
        return pd.DataFrame({label: [f"{low:.1f}"], "Sesiones": [len(present)]})
    # The last edge is the largest value itself: the sum of the steps could fall short of it.
    edges = [*(low + (high - low) * step / bins for step in range(bins)), high]
    if len(set(edges)) < len(edges):  # values a few units in the last place apart
        return pd.DataFrame({label: [f"{low:.1f}-{high:.1f}"], "Sesiones": [len(present)]})
    # By the number of each interval, not by its name: pandas names intervals whose edges are a
    # few units in the last place apart alike, and would count them as one.
    numbers = pd.cut(present, edges, labels=False, include_lowest=True).astype(int)
    return pd.DataFrame(
        {
            label: [f"{left:.1f}-{right:.1f}" for left, right in pairwise(edges)],
            "Sesiones": np.bincount(numbers, minlength=bins),
        }
    )


def format_age(age: timedelta) -> str:
    """``age`` in days and hours, hours and minutes, or minutes; under a minute (or below zero,
    with a clock behind Gold's), ``menos de 1 min``."""
    minutes = int(age.total_seconds() // 60)
    if minutes < 1:
        return "menos de 1 min"
    days, rest = divmod(minutes, 24 * 60)
    hours, minutes = divmod(rest, 60)
    if days:
        return f"{days} d {hours} h"
    if hours:
        return f"{hours} h {minutes:02d} min"
    return f"{minutes} min"
