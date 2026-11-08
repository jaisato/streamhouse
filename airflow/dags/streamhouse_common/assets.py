"""Assets of the lakehouse layers: DAGs that write a layer list it in ``outlets``."""

from __future__ import annotations

from airflow.sdk import Asset

SILVER = Asset(name="silver", uri="s3://lakehouse/silver")
GOLD = Asset(name="gold", uri="s3://lakehouse/gold")
