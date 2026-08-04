import logging

from fastapi import FastAPI

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("pipeline")

app = FastAPI(title="ETL Pipeline")


@app.get("/health")
def health():
    return {"status": "ok"}
