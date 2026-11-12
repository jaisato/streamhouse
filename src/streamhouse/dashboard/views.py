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
#: The most decimals the names of a histogram's intervals show. Gold keeps energy to the Wh, so
#: two energies that differ are 0.001 kWh apart at least: ten intervals of that are 0.0001 wide,
#: which five decimals name apart. The fifth decimal of a minute is already 0.6 ms.
HISTOGRAM_DECIMALS = 5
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
    """How many of the finite ``values`` fall in each of ``bins`` equal intervals.

    One row per interval, in order: ``label`` names it (``"<from>-<to>"``) and ``Sesiones``
    counts its values. The edges have the decimals the intervals' width needs for each name to
    read apart from the next (:func:`_decimals`): one while the intervals are 0.2 wide or more,
    as with ranges of tens. Values all equal, or too close for ``bins`` intervals named apart
    with :data:`HISTOGRAM_DECIMALS`, are one interval named by their value (by its edges if they
    read apart); no finite values, no rows. Nulls and infinities are left out: with an infinity
    the edges would not be numbers.
    """
    numbers = values.dropna().astype(float)
    present = numbers[np.isfinite(numbers)]
    if present.empty:
        return pd.DataFrame({label: pd.Series(dtype=str), "Sesiones": pd.Series(dtype=int)})
    low, high = float(present.min()), float(present.max())
    # The last edge is the largest value itself: the sum of the steps could fall short of it.
    edges = [*(low + (high - low) * step / bins for step in range(bins)), high]
    decimals = _decimals((high - low) / bins)
    shown = [f"{edge:.{decimals}f}" for edge in edges]
    # Each edge must read above the one before: then no two names are alike and none reads as an
    # interval from a number to itself. Values all equal, or too close, fail it: one interval.
    if any(float(left) >= float(right) for left, right in pairwise(shown)):
        decimals = _decimals(max(abs(low), abs(high)) or 1)  # values all 0 read 0.0
        first, last = f"{low:.{decimals}f}", f"{high:.{decimals}f}"
        name = first if first == last else f"{first}-{last}"
        return pd.DataFrame({label: [name], "Sesiones": [len(present)]})
    intervals = pd.cut(present, edges, labels=False, include_lowest=True).astype(int)
    return pd.DataFrame(
        {
            label: [f"{left}-{right}" for left, right in pairwise(shown)],
            "Sesiones": np.bincount(intervals, minlength=bins),
        }
    )


def _decimals(scale: float) -> int:
    """The fewest decimals, one at least, in which ``scale`` spans two units of the last one;
    :data:`HISTOGRAM_DECIMALS` if it spans fewer.

    Rounding moves a number half a unit of its last decimal at most, so two numbers ``scale``
    apart still read a unit apart at least, wherever they fall: with only one unit between them
    they could read alike (0.05 and 0.15 both read 0.1). A value read with the decimals of its own
    size reads apart from 0 down to the cap of :data:`HISTOGRAM_DECIMALS`: one under half a unit
    of the last of them reads 0, with its sign (4e-7 reads 0.00000, and -4e-7, -0.00000).
    """
    return next(
        (places for places in range(1, HISTOGRAM_DECIMALS + 1) if scale >= 2 / 10**places),
        HISTOGRAM_DECIMALS,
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
