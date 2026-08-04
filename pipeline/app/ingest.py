import logging

from . import db

logger = logging.getLogger("pipeline.ingest")

PIPELINE_NAME = "facebook_campaign_posts"


def _get_checkpoint() -> tuple[int, str]:
    with db.pool.connection() as conn:
        row = conn.execute(
            "SELECT last_cursor, status FROM checkpoint WHERE pipeline_name = %s",
            (PIPELINE_NAME,),
        ).fetchone()
    if row is None:
        return 0, "idle"
    return row[0], row[1]
