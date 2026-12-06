"""Print task ids + description of the ingest_orders DAG as parsed from
airflow/dags-live (the GitSync target). Used for the hot-reload proof."""

from airflow.models import DagBag

bag = DagBag(dag_folder="airflow/dags-live")
print("dags parsed:", sorted(bag.dags.keys()))
dag = bag.dags["ingest_orders"]
print("description:", dag.description)
print("task_ids:", sorted(t.task_id for t in dag.tasks))
print("import_errors:", bag.import_errors)
