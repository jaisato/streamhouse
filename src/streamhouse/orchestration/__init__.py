"""Orchestration helpers the Airflow image imports: standard library only.

The Airflow image installs ``streamhouse`` with ``--no-deps``, so nothing here may import pydantic,
typer, structlog, PySpark, DuckDB or another module of the package that does
(``tests/unit/orchestration/test_stdlib_only.py`` checks it). The DAGs in ``airflow/dags/`` are
thin wrappers over :mod:`.control_client`, :mod:`.schedules` and :mod:`.tasks`.
"""
