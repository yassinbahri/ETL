import logging

from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse

from . import data_gen, faults

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("source")

app = FastAPI(title="Simulated External Source")


@app.on_event("startup")
def startup() -> None:
    logger.info("fetching real campaign metrics dataset from %s ...", data_gen.DATASET_URL)
    real_records = data_gen.fetch_real_campaign_posts()
    app.state.stream = data_gen.build_stream(real_records)
    logger.info(
        "source ready: %d real campaign posts -> %d wire events (dupes/resyncs/malformed injected)",
        len(real_records),
        len(app.state.stream),
    )


@app.get("/health")
def health():
    return {"status": "ok", "stream_size": len(getattr(app.state, "stream", []))}


@app.get("/records")
def get_records(cursor: int = Query(0, ge=0), limit: int = Query(50, ge=1, le=200)):
    faults.enforce_rate_limit()
    faults.maybe_fail_transiently()

    stream = app.state.stream
    page = stream[cursor : cursor + limit]
    next_cursor = cursor + limit if cursor + limit < len(stream) else None

    return JSONResponse(
        {
            "records": page,
            "cursor": cursor,
            "next_cursor": next_cursor,
            "total": len(stream),
        }
    )
