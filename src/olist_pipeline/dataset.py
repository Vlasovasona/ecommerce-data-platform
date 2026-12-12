''' Получить и сохранить снимок датасета Olist в хранилище S3. '''

from hashlib import file_digest
from pathlib import Path
from contextlib import closing, contextmanager
from tempfile import TemporaryDirectory
from typing import Protocol
from zipfile import Path as ZipPath, ZipFile
import os
import re
import subprocess

DATASET = "olistbr/brazilian-ecommerce"
ORDERS = "olist_orders_dataset.csv"
ITEMS = "olist_order_items_dataset.csv"
PAYMENTS = "olist_order_payments_dataset.csv"
REVIEWS = "olist_order_reviews_dataset.csv"
CSV_FILES = (
    ORDERS, ITEMS, PAYMENTS, REVIEWS,
    "olist_customers_dataset.csv",
    "olist_geolocation_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "product_category_name_translation.csv",
)


class ArchiveSource(Protocol):
    ''' Контракт источника архива датасета Olist. '''
    def download(self, dataset: str, destination: Path) -> Path:
        """Загрузка датасета в виде ZIP-архива в указанную директорию назначения и возврат пути к архиву."""
        ...


class KaggleSource:
    def download(self, dataset: str, destination: Path) -> Path:
        subprocess.run(
            ["kaggle", "datasets", "download", "-d", dataset, "-p", str(destination)],
            check=True,
            timeout=600,
        )
        return destination / f"{dataset.rsplit('/', 1)[-1]}.zip"


class SnapshotStore:
    def __init__(self, client, bucket: str, prefix: str):
        self.client = client
        self.bucket = bucket
        self.prefix = prefix.strip("/")

    @classmethod
    def from_environment(cls):
        import boto3
        from botocore.config import Config

        client = boto3.client(
            "s3",
            endpoint_url=os.environ["OLIST_S3_ENDPOINT"],
            config=Config(s3={"addressing_style": "path"}),
        )
        return cls(client, os.environ["OLIST_S3_BUCKET"], os.environ["OLIST_S3_PREFIX"])

    def key(self, snapshot_id: str) -> str:
        if not re.fullmatch(r"[0-9a-f]{64}", snapshot_id):
            raise ValueError("Expected a SHA-256 snapshot_id")
        return f"{self.prefix}/{snapshot_id}/brazilian-ecommerce.zip"

    def save(self, archive: Path) -> str:
        with ZipFile(archive) as zipped:
            for name in CSV_FILES:
                zipped.getinfo(name)
            corrupt = zipped.testzip()
            if corrupt is not None:
                raise ValueError(f"Corrupt ZIP entry: {corrupt}")

        with archive.open("rb") as stream:
            snapshot_id = file_digest(stream, "sha256").hexdigest()
            stream.seek(0)
            try:
                self.client.put_object(
                    Bucket=self.bucket,
                    Key=self.key(snapshot_id),
                    Body=stream,
                    ContentType="application/zip",
                    IfNoneMatch="*",
                )
            except self.client.exceptions.ClientError as error:
                if error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                    raise
        return snapshot_id

    @contextmanager
    def open(self, snapshot_id: str):
        response = self.client.get_object(Bucket=self.bucket, Key=self.key(snapshot_id))
        with closing(response["Body"]) as body, TemporaryDirectory() as directory:
            archive = Path(directory) / "snapshot.zip"
            with archive.open("wb") as output:
                for chunk in body.iter_chunks(chunk_size=1024 * 1024):
                    output.write(chunk)
            with archive.open("rb") as stream:
                if file_digest(stream, "sha256").hexdigest() != snapshot_id:
                    raise ValueError(f"Snapshot SHA-256 mismatch: {snapshot_id}")
            with ZipFile(archive) as zipped:
                yield ZipPath(zipped)


def fetch_snapshot(source: ArchiveSource, store: SnapshotStore, dataset: str = DATASET) -> str:
    with TemporaryDirectory() as workspace:
        return store.save(source.download(dataset, Path(workspace)))
