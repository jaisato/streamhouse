"""Gold: the star schema dbt builds over the lakehouse with DuckDB (``dbt/`` at the repo root).

``dbt_runner`` imports dbt (the ``quality`` extra); ``cli`` does not, so ``streamhouse --help``
works without it.
"""
