'''Превратить строки таблиц в события, которые можно хранить в хранилище событий.'''

import csv
import hashlib
import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from zipfile import Path as ZipPath
from zoneinfo import ZoneInfo

from olist_pipeline.dataset import ITEMS, ORDERS, PAYMENTS, REVIEWS

SOURCE_TIMEZONE = ZoneInfo("America/Sao_Paulo")


def utc_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=SOURCE_TIMEZONE).astimezone(timezone.utc)


@dataclass(frozen=True, slots=True)
class Event:
    ''' Общий класс для всех событий, которые будут публиковаться в хранилище событий. '''
    event_id: str
    order_id: str
    event_type: str
    event_time: datetime
    synthetic_time: bool
    source_file: str
    payload: dict[str, str]

    def to_json(self) -> bytes:
        return json.dumps({
            "schema_version": 1,
            "event_id": self.event_id,
            "order_id": self.order_id,
            "event_type": self.event_type,
            "event_time": self.event_time.isoformat(),
            "synthetic_time": self.synthetic_time,
            "source_file": self.source_file,
            "payload": self.payload,
        }, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


@dataclass(frozen=True)
class EventRule:
    event_type: str
    time_column: str | None
    key_columns: tuple[str, ...]
    source_file: str

    def build(self, row: dict[str, str], purchase_time: datetime) -> Event | None:
        value = row[self.time_column] if self.time_column else None
        if self.time_column and not value:
            return None
        order_id = row["order_id"]
        key = (self.event_type, order_id, *(row[column] for column in self.key_columns))
        event_id = hashlib.sha256(json.dumps(key, separators=(",", ":")).encode()).hexdigest()
        return Event(
            event_id=event_id,
            order_id=order_id,
            event_type=self.event_type,
            event_time=utc_timestamp(value) if value else purchase_time,
            synthetic_time=self.time_column is None,
            source_file=self.source_file,
            payload=row,
        )


REVIEW_KEY = ("review_id", "review_creation_date", "review_answer_timestamp")
RULES = {
    ORDERS: (
        EventRule("order_purchased", "order_purchase_timestamp", (), ORDERS),
        EventRule("order_approved", "order_approved_at", (), ORDERS),
        EventRule("order_handed_to_carrier", "order_delivered_carrier_date", (), ORDERS),
        EventRule("order_delivered", "order_delivered_customer_date", (), ORDERS),
    ),
    ITEMS: (EventRule("order_item_recorded", None, ("order_item_id",), ITEMS),),
    PAYMENTS: (EventRule("payment_recorded", None, ("payment_sequential",), PAYMENTS),),
    REVIEWS: (
        EventRule("review_requested", "review_creation_date", REVIEW_KEY, REVIEWS),
        EventRule("review_answered", "review_answer_timestamp", REVIEW_KEY, REVIEWS),
    ),
}
ALL_RULES = [rule for rules in RULES.values() for rule in rules]
EVENT_ORDER = {
    rule.event_type: index for index, rule in enumerate(ALL_RULES)
}


def csv_rows(path: Path | ZipPath) -> Iterator[dict[str, str]]:
    with path.open(newline="", encoding="utf-8-sig") as stream:
        yield from csv.DictReader(stream)


def build_timeline(snapshot: Path | ZipPath, max_orders: int = 0) -> list[Event]:
    orders = sorted(
        csv_rows(snapshot / ORDERS),
        key=lambda row: (row["order_purchase_timestamp"], row["order_id"]),
    )
    if max_orders:
        orders = orders[:max_orders]
    purchases = {
        row["order_id"]: utc_timestamp(row["order_purchase_timestamp"]) for row in orders
    }

    timeline = []
    for source_file, rules in RULES.items():
        rows = orders if source_file == ORDERS else csv_rows(snapshot / source_file)
        for row in rows:
            purchase_time = purchases.get(row["order_id"])
            if purchase_time is None:
                continue
            for rule in rules:
                event = rule.build(row, purchase_time)
                if event is not None:
                    timeline.append(event)
    timeline.sort(key=lambda event: (
        event.event_time, EVENT_ORDER[event.event_type], event.order_id, event.event_id,
    ))
    return timeline
