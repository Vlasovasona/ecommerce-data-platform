import csv
import json
import unittest
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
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

    def test_incomplete_archive_is_never_published(self):
        with TemporaryDirectory() as directory:
            store = SnapshotStore(Path(directory))
            with self.assertRaises(KeyError):
                fetch_snapshot(FixtureSource({ORDERS: "order_id\n"}), store)
            self.assertEqual(list(store.directory.iterdir()), [])
            fixture = FixtureSource({name: "id\n" for name in CSV_FILES})
            snapshot = store.resolve(fetch_snapshot(fixture, store))
            self.assertEqual({path.name for path in snapshot.iterdir()}, set(CSV_FILES))


if __name__ == "__main__":
    unittest.main()
