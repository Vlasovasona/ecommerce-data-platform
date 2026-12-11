import logging
import os
from datetime import timedelta
from pathlib import Path

from airflow.sdk import DAG, Param, get_current_context, task

from olist_pipeline.dataset import SnapshotStore
from olist_pipeline.kafka import KafkaPublisher
from olist_pipeline.replay import replay


@task(retries=1, retry_delay=timedelta(seconds=30))
def publish_events() -> int:
    params = get_current_context()["params"]
    store = SnapshotStore(Path(os.environ["OLIST_SNAPSHOT_DIR"]))
    snapshot = store.resolve(params["snapshot_id"] or "")
    publisher = KafkaPublisher(os.environ["KAFKA_BOOTSTRAP_SERVERS"], os.environ["KAFKA_TOPIC"])
    published = replay(snapshot, publisher, params["speed"], params["max_orders"])
    logging.info("Acknowledged by Kafka: %s events from snapshot %s", published, snapshot.name)
    return published


with DAG(
    dag_id="olist_replay",
    description="Replay an immutable Olist snapshot into Kafka",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "snapshot_id": Param(None, type=["null", "string"], pattern="^[0-9a-f]{64}$"),
        "speed": Param(1_000_000.0, type="number", exclusiveMinimum=0),
        "max_orders": Param(0, type="integer", minimum=0),
    },
    tags=["olist", "FR-18"],
):
    publish_events()
