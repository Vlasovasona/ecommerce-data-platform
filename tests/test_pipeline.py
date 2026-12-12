import csv
import json
import io
import unittest
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from zipfile import ZipFile

from olist_pipeline.dataset import CSV_FILES, ITEMS, ORDERS, PAYMENTS, REVIEWS, SnapshotStore, fetch_snapshot
from olist_pipeline.replay import replay


class FixtureSource:
    def __init__(self, files):
        self.files = files

    def download(self, dataset: str, destination: Path) -> Path:
        archive = destination / "fixture.zip"
        with ZipFile(archive, "w") as zipped:
            for name, contents in self.files.items():
                zipped.writestr(name, contents)
        return archive


def write_csv(path, columns, rows):
    with path.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(columns)
        writer.writerows(rows)


class ReplayTests(unittest.TestCase):
    def test_timeline_preserves_grain_and_replay_delays(self):
        with TemporaryDirectory() as directory:
            snapshot = Path(directory)
            write_csv(snapshot / ORDERS, (
                "order_id", "order_purchase_timestamp", "order_approved_at",
                "order_delivered_carrier_date", "order_delivered_customer_date",
            ), (
                ("second", "2018-02-01 10:00:30", "", "", ""),
                ("first", "2018-02-01 10:00:00", "2018-02-01 10:00:20", "", ""),
            ))
            write_csv(snapshot / ITEMS, ("order_id", "order_item_id"), (
                ("first", 1), ("first", 2),
            ))
            write_csv(snapshot / PAYMENTS, ("order_id", "payment_sequential"), (
                ("first", 1), ("first", 2),
            ))
            write_csv(snapshot / REVIEWS, (
                "order_id", "review_id", "review_creation_date", "review_answer_timestamp",
            ), (("first", "r1", "2018-02-01 10:00:40", "2018-02-01 10:01:00"),))

            class RecordingPublisher:
                def __init__(self):
                    self.messages = []
                    self.finished = False

                def publish(self, key, value):
                    self.messages.append((key, json.loads(value)))

                def finish(self):
                    self.finished = True

            clock = [0.0]

            def sleep(seconds):
                clock[0] += seconds

            publisher = RecordingPublisher()
            count = replay(snapshot, publisher, 10, 1, monotonic=lambda: clock[0], sleep=sleep)
            self.assertEqual(count, 8)
            self.assertTrue(publisher.finished)
            self.assertEqual({key for key, _ in publisher.messages}, {"first"})
            messages = [message for _, message in publisher.messages]
            self.assertEqual(Counter(message["event_type"] for message in messages), {
                "order_purchased": 1, "order_approved": 1, "order_item_recorded": 2,
                "payment_recorded": 2, "review_requested": 1, "review_answered": 1,
            })
            ids = [message["event_id"] for message in messages]
            self.assertEqual(len(set(ids)), count)
            self.assertEqual(sum(message["synthetic_time"] for message in messages), 4)
            self.assertEqual(messages[0]["event_time"], "2018-02-01T12:00:00+00:00")
            self.assertEqual(clock[0], 6.0)
            another = RecordingPublisher()
            replay(snapshot, another, 10, 1, monotonic=lambda: clock[0], sleep=sleep)
            self.assertEqual(another.messages, publisher.messages)

    def test_snapshot_is_validated_and_read_in_chunks(self):
        class ClientError(Exception):
            response = {"ResponseMetadata": {"HTTPStatusCode": 412}}

        class Body(io.BytesIO):
            def iter_chunks(self, chunk_size):
                while chunk := self.read(7):
                    yield chunk

        class ObjectClient:
            exceptions = SimpleNamespace(ClientError=ClientError)

            def __init__(self):
                self.objects = {}

            def put_object(self, *, Bucket, Key, Body, ContentType, IfNoneMatch):
                self.assert_conditional(IfNoneMatch)
                if (Bucket, Key) in self.objects:
                    raise ClientError()
                self.objects[Bucket, Key] = Body.read()

            def assert_conditional(self, condition):
                if condition != "*":
                    raise AssertionError("Expected conditional creation")

            def get_object(self, *, Bucket, Key):
                return {"Body": Body(self.objects[Bucket, Key])}

        client = ObjectClient()
        store = SnapshotStore(client, "warehouse", "raw/olist")
        with self.assertRaises(KeyError):
            fetch_snapshot(FixtureSource({ORDERS: "order_id\n"}), store)
        self.assertEqual(client.objects, {})

        fixture = FixtureSource({name: "id\n" for name in CSV_FILES})
        with TemporaryDirectory() as directory:
            archive = fixture.download("", Path(directory))
            snapshot_id = store.save(archive)
            self.assertEqual(store.save(archive), snapshot_id)
        self.assertEqual(len(client.objects), 1)

        with store.open(snapshot_id) as snapshot:
            self.assertEqual({path.name for path in snapshot.iterdir()}, set(CSV_FILES))
            with (snapshot / ORDERS).open(newline="", encoding="utf-8-sig") as orders:
                self.assertEqual(orders.read(), "id\n")

        client.objects[store.bucket, store.key(snapshot_id)] = b"invalid content"
        with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
            with store.open(snapshot_id):
                self.fail("Corrupt snapshot opened")


if __name__ == "__main__":
    unittest.main()
