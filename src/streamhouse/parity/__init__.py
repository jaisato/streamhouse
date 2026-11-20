"""Parity between the local lakehouse engines (Spark + DuckDB) and Databricks Free Edition.

The sample exporter writes a deterministic Parquet slice of Silver and reference tables with a
hashed manifest (:mod:`streamhouse.parity.sample`). Dialect-neutral table metrics
(:mod:`streamhouse.parity.metrics`) and a tolerance-aware comparator
(:mod:`streamhouse.parity.compare`) verify that both engines produce identical aggregates and Gold
marts. The local oracle runs in :mod:`streamhouse.parity.expected`, the Databricks serverless entry
point lives in :mod:`streamhouse.parity.jobs`, and :mod:`streamhouse.parity.report` publishes the
result table into ``docs/databricks.md``.
"""

from __future__ import annotations
