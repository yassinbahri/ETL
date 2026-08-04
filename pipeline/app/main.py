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
