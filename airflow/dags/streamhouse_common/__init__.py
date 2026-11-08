"""Code shared by the streamhouse DAGs: the restricted Docker operator and the lakehouse assets.

``.airflowignore`` keeps the DAG processor out of this package; the DAG folder is on ``sys.path``
in Airflow, so DAG files import it as ``streamhouse_common``.
"""
