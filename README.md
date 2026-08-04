# ETL Pipeline

Extracts real ad/social campaign performance data from a simulated external source
and loads it into Postgres, idempotently, with retries, rate-limit handling,
dead-lettering of malformed records, and resume-after-crash support.

## Architecture

```
source (FastAPI, :8000)  --HTTP-->  pipeline (FastAPI, :8001)  --SQL-->  postgres (:5432)
  proxy in front of a          extract (retry+backoff) -> validate ->
  real dataset                 upsert (idempotent) -> dead-letter -> checkpoint
```

- **source**: a small proxy service. On startup it downloads and parses the
  **UCI Machine Learning Repository "Facebook metrics" dataset** — 500 real
  posts published by an actual (anonymized) cosmetics brand's Facebook page in
  2014, each flagged `paid` (a genuine ad campaign post) or organic, with real
  recorded impressions, reach, and engagement
  ([dataset page](https://archive.ics.uci.edu/dataset/368/facebook+metrics),
  Moro, Rita & Vala, 2016). The business data is real, not fabricated. It's
  then served back over a paginated `GET /records?cursor&limit` endpoint.
  Because that dataset is a static historical export with no id or
  update-timestamp column, this layer adds exactly that at the *transport*
  level, on top of the real rows: a deterministic id, duplicate delivery, a
  "resync" event that re-announces a row with a later `updated_at`, an
  occasional stale replay of the older timestamp after that, ~5% wire-corrupted
  (malformed) records, randomized 500s, and a 5 req/sec rate limit (429 +
  `Retry-After`). A handful of dead-lettered records aren't even synthetic —
  the source CSV genuinely has a few missing values (e.g. one post has no
  `Paid` flag at all), and those flow through and get isolated exactly like
  the injected ones.
- **pipeline**: extracts pages from `source` with exponential backoff + jitter on
  5xx/connection errors and exact `Retry-After` compliance on 429s; validates each
  record against a schema; idempotently upserts valid records into `records`
  (`ON CONFLICT ... WHERE records.updated_at < EXCLUDED.updated_at`, so duplicates
  and out-of-order stale versions are both no-ops); dead-letters invalid records
  into `errors`; and advances a `checkpoint` row in the *same transaction* as the
  page's data, so a crash can never leave the checkpoint ahead of what was actually
  committed. Exposes `GET /stats` and `GET /errors` to query results.
- **postgres**: the destination store — see [init.sql](init.sql) for the schema.

See [DECISIONS.md](DECISIONS.md) for the reasoning behind these choices and the
simplifications made under the time box.

## Running it

```
docker compose up --build
```

That's it — no manual steps. On startup the pipeline waits for Postgres and the
source to be healthy, applies the schema, and starts ingesting in the background.
A full run (~610 wire events from 500 real posts) completes in well under a minute.

## Querying the result

```
curl http://localhost:8001/stats
```

```json
{
  "records_loaded": 479,
  "records_errored": 31,
  "checkpoint_cursor": 610,
  "status": "completed",
  "checkpoint_updated_at": "2026-08-04T21:31:12.399851+00:00"
}
```

- `records_loaded` — distinct posts currently in the `records` table (`SELECT count(*)`).
- `records_errored` — distinct dead-lettered records in the `errors` table.
- `status` — `running` while ingestion is in progress, `completed` when the source
  is fully drained.

List dead-lettered records (paginated, newest first):

```
curl "http://localhost:8001/errors?limit=10&offset=0"
```

Each entry includes the raw payload as received and the validation failure reason.

You can also inspect Postgres directly:

```
docker compose exec postgres psql -U etl -d etl -c "SELECT * FROM records LIMIT 5;"
docker compose exec postgres psql -U etl -d etl -c "SELECT * FROM checkpoint;"
```

## Demonstrating resume after interruption

The pipeline paces itself with a small artificial delay between pages
(`PAGE_DELAY_SECONDS`, default 0.5s) purely so this is easy to observe live —
in a real deployment this would just be the natural request cadence.

```
docker compose up -d
sleep 3
docker compose kill pipeline        # simulate a crash mid-run
curl http://localhost:8001/stats    # status: "running", partial counts

docker compose up -d pipeline       # bring it back
sleep 16
curl http://localhost:8001/stats    # status: "completed", same final counts
                                     # as an uninterrupted run — no data lost,
                                     # no duplicates created
```

Re-running the pipeline again after it's already `completed` (e.g. `docker compose
restart pipeline`) is a no-op: it checks the checkpoint status and skips
re-ingestion, and even if it did re-ingest, the upsert guard makes it safe.

## Configuration

Environment variables (set in `docker-compose.yml`):

| Variable | Default | Purpose |
|---|---|---|
| `DATABASE_URL` | `postgresql://etl:etl@postgres:5432/etl` | Postgres connection string |
| `SOURCE_URL` | `http://source:8000` | Base URL of the simulated source |
| `PAGE_SIZE` | `20` | Records requested per page |
| `PAGE_DELAY_SECONDS` | `0.5` | Artificial pacing delay between pages (demo aid) |
