import csv
import io
import random
import zipfile
from datetime import datetime, timedelta, timezone

import requests

SEED = 42
DATASET_URL = "https://archive.ics.uci.edu/static/public/368/facebook+metrics.zip"
CSV_NAME = "dataset_Facebook.csv"

INGEST_YEAR = 2014

DUPLICATE_RATE = 0.08
RESYNC_RATE = 0.10
STALE_REPLAY_RATE = 0.06
MALFORMED_RATE = 0.05


def _to_int(value: str):
    value = (value or "").strip()
    return int(value) if value else None


def _to_bool(value: str):
    value = (value or "").strip()
    return bool(int(value)) if value else None


def fetch_real_campaign_posts() -> list[dict]:
    resp = requests.get(DATASET_URL, timeout=15)
    resp.raise_for_status()

    with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
        with zf.open(CSV_NAME) as f:
            text = io.TextIOWrapper(f, encoding="utf-8")
            reader = csv.DictReader(text, delimiter=";")
            rows = list(reader)

    posts = []
    for i, row in enumerate(rows, start=1):
        month = _to_int(row["Post Month"]) or 1
        posts.append(
            {
                "id": i,
                "post_type": row["Type"],
                "category": _to_int(row["Category"]),
                "paid": _to_bool(row["Paid"]),
                "impressions": _to_int(row["Lifetime Post Total Impressions"]),
                "reach": _to_int(row["Lifetime Post Total Reach"]),
                "engaged_users": _to_int(row["Lifetime Engaged Users"]),
                "total_interactions": _to_int(row["Total Interactions"]),
                "updated_at": datetime(INGEST_YEAR, month, 1, tzinfo=timezone.utc).isoformat(),
            }
        )
    return posts


def _corrupt(record: dict, rng: random.Random) -> dict:
    r = dict(record)
    choice = rng.randint(0, 4)
    if choice == 0:
        del r["post_type"]
    elif choice == 1:
        r["impressions"] = "not-a-number"
    elif choice == 2:
        r["paid"] = "maybe"
    elif choice == 3:
        r["updated_at"] = "not-a-timestamp"
    else:
        r["id"] = None
    return r


def build_stream(real_records: list[dict]) -> list[dict]:
    rng = random.Random(SEED)
    events: list[dict] = []

    for base in real_records:
        events.append(dict(base))

        if rng.random() < DUPLICATE_RATE:
            events.append(dict(base))

        if rng.random() < RESYNC_RATE:
            later_ts = (
                datetime.fromisoformat(base["updated_at"]) + timedelta(hours=1)
            ).isoformat()
            resync = dict(base)
            resync["updated_at"] = later_ts
            events.append(resync)

            if rng.random() < STALE_REPLAY_RATE / max(RESYNC_RATE, 1e-9):
                events.append(dict(base))

    rng.shuffle(events)

    n_malformed = int(len(events) * MALFORMED_RATE)
    idxs = rng.sample(range(len(events)), n_malformed)
    for i in idxs:
        events[i] = _corrupt(events[i], rng)

    return events
