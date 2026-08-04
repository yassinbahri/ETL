import logging
import os
import time

from . import db, extract, load

logger = logging.getLogger("pipeline.ingest")

PIPELINE_NAME = "facebook_campaign_posts"

PAGE_DELAY_SECONDS = float(os.environ.get("PAGE_DELAY_SECONDS", "0.5"))


def _get_checkpoint() -> tuple[int, str]:
    with db.pool.connection() as conn:
        row = conn.execute(
            "SELECT last_cursor, status FROM checkpoint WHERE pipeline_name = %s",
            (PIPELINE_NAME,),
        ).fetchone()
    if row is None:
        return 0, "idle"
    return row[0], row[1]


def run() -> None:
    cursor, status = _get_checkpoint()
    if status == "completed":
        logger.info("checkpoint already marked completed at cursor=%s, nothing to do", cursor)
        return

    logger.info("starting ingestion at cursor=%s (status=%s)", cursor, status)

    while True:
        page = extract.fetch_page(cursor)
        records = page["records"]
        next_cursor = page["next_cursor"]
        done = next_cursor is None
        resume_cursor = next_cursor if not done else cursor + len(records)

        valid, invalid = load.process_page(records, resume_cursor, done, PIPELINE_NAME)
        logger.info(
            "page cursor=%s size=%d valid=%d invalid=%d resume_cursor=%d done=%s",
            cursor, len(records), valid, invalid, resume_cursor, done,
        )

        if done:
            logger.info("ingestion complete")
            break

        cursor = next_cursor
        time.sleep(PAGE_DELAY_SECONDS)
