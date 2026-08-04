import hashlib
import json
import logging

from pydantic import ValidationError

from . import db
from .schema import CampaignPostRecord

logger = logging.getLogger("pipeline.load")

UPSERT_SQL = """
INSERT INTO records (id, post_type, category, paid, impressions, reach, engaged_users, total_interactions, updated_at)
VALUES (%(id)s, %(post_type)s, %(category)s, %(paid)s, %(impressions)s, %(reach)s, %(engaged_users)s, %(total_interactions)s, %(updated_at)s)
ON CONFLICT (id) DO UPDATE SET
    post_type = EXCLUDED.post_type,
    category = EXCLUDED.category,
    paid = EXCLUDED.paid,
    impressions = EXCLUDED.impressions,
    reach = EXCLUDED.reach,
    engaged_users = EXCLUDED.engaged_users,
    total_interactions = EXCLUDED.total_interactions,
    updated_at = EXCLUDED.updated_at,
    loaded_at = now()
WHERE records.updated_at < EXCLUDED.updated_at
"""

DEAD_LETTER_SQL = """
INSERT INTO errors (dedupe_key, raw_payload, reason)
VALUES (%s, %s, %s)
ON CONFLICT (dedupe_key, reason) DO NOTHING
"""

CHECKPOINT_SQL = """
INSERT INTO checkpoint (pipeline_name, last_cursor, status, updated_at)
VALUES (%s, %s, %s, now())
ON CONFLICT (pipeline_name) DO UPDATE SET
    last_cursor = EXCLUDED.last_cursor,
    status = EXCLUDED.status,
    updated_at = now()
"""


def _dedupe_key(raw: dict) -> str:
    rid = raw.get("id")
    if rid is not None:
        return str(rid)
    return hashlib.md5(json.dumps(raw, sort_keys=True, default=str).encode()).hexdigest()


def process_page(
    records: list[dict],
    resume_cursor: int,
    done: bool,
    pipeline_name: str,
) -> tuple[int, int]:
    valid = 0
    invalid = 0

    with db.pool.connection() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                for raw in records:
                    try:
                        rec = CampaignPostRecord.model_validate(raw)
                    except ValidationError as exc:
                        cur.execute(
                            DEAD_LETTER_SQL,
                            (_dedupe_key(raw), json.dumps(raw, default=str), str(exc)),
                        )
                        invalid += 1
                        continue

                    cur.execute(UPSERT_SQL, rec.model_dump())
                    valid += 1

                status = "completed" if done else "running"
                cur.execute(CHECKPOINT_SQL, (pipeline_name, resume_cursor, status))

    return valid, invalid
