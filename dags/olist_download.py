import logging
from datetime import timedelta

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, Param, task

from olist_pipeline.dataset import KaggleSource, SnapshotStore, fetch_snapshot


@task(retries=1, retry_delay=timedelta(seconds=30))
def download() -> str:
    store = SnapshotStore.from_environment()
    snapshot_id = fetch_snapshot(KaggleSource(), store)
    logging.info("Published Olist snapshot %s at s3://%s/%s",
                 snapshot_id, store.bucket, store.key(snapshot_id))
    return snapshot_id


with DAG(
    dag_id="olist_download",
    description="Download the Olist snapshot from Kaggle and trigger a separate replay DAG",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    render_template_as_native_obj=True,
    params={
        "speed": Param(1_000_000.0, type="number", exclusiveMinimum=0),
        "max_orders": Param(0, type="integer", minimum=0),
    },
    tags=["olist", "FR-01"],
):
    snapshot = download()
    start_replay = TriggerDagRunOperator(
        task_id="start_replay",
        trigger_dag_id="olist_replay",
        trigger_run_id="replay__{{ run_id }}",
        conf={
            "snapshot_id": snapshot,
            "speed": "{{ params.speed }}",
            "max_orders": "{{ params.max_orders }}",
        },
        skip_when_already_exists=True,
    )
    snapshot >> start_replay
