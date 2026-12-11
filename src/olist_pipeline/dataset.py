from hashlib import file_digest
from pathlib import Path
from shutil import copyfileobj
from tempfile import TemporaryDirectory
from typing import Protocol
from zipfile import ZipFile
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
    def download(self, dataset: str, destination: Path) -> Path:
        """Download a dataset archive to destination and return its path."""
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
    def __init__(self, directory: Path):
        self.directory = directory

    def resolve(self, snapshot_id: str) -> Path:
        if not re.fullmatch(r"[0-9a-f]{64}", snapshot_id):
            raise ValueError("Expected a SHA-256 snapshot_id")
        snapshot = self.directory / snapshot_id
        if not all((snapshot / name).is_file() for name in CSV_FILES):
            raise FileNotFoundError(f"Incomplete or missing Olist snapshot: {snapshot_id}")
        return snapshot

    def save(self, archive: Path, workspace: Path) -> str:
        with archive.open("rb") as stream:
            snapshot_id = file_digest(stream, "sha256").hexdigest()

        target = self.directory / snapshot_id
        if not target.exists():
            staging = workspace / "csv"
            staging.mkdir()
            with ZipFile(archive) as zipped:
                for name in CSV_FILES:
                    with zipped.open(name) as source, (staging / name).open("wb") as output:
                        copyfileobj(source, output)
            try:
                staging.rename(target)
            except OSError:
                # Another task may have published the same content while we extracted it.
                if not target.exists():
                    raise
        self.resolve(snapshot_id)
        return snapshot_id


def fetch_snapshot(source: ArchiveSource, store: SnapshotStore, dataset: str = DATASET) -> str:
    store.directory.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=store.directory) as workspace:
        temporary = Path(workspace)
        return store.save(source.download(dataset, temporary), temporary)
