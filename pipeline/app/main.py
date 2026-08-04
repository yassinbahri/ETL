import logging
import threading

from fastapi import FastAPI

from . import db, ingest

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("pipeline")

app = FastAPI(title="ETL Pipeline")


@app.on_event("startup")
def startup() -> None:
    db.apply_schema("/app/init.sql")
    thread = threading.Thread(target=ingest.run, name="ingest", daemon=True)
    thread.start()
    logger.info("ingestion started in background thread")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/stats")
def stats():
    with db.pool.connection() as conn:
        loaded = conn.execute("SELECT count(*) FROM records").fetchone()[0]
        errored = conn.execute("SELECT count(*) FROM errors").fetchone()[0]
        checkpoint = conn.execute(
            "SELECT last_cursor, status, updated_at FROM checkpoint WHERE pipeline_name = %s",
            (ingest.PIPELINE_NAME,),
        ).fetchone()

    return {
        "records_loaded": loaded,
        "records_errored": errored,
        "checkpoint_cursor": checkpoint[0] if checkpoint else 0,
        "status": checkpoint[1] if checkpoint else "idle",
        "checkpoint_updated_at": checkpoint[2].isoformat() if checkpoint else None,
    }
