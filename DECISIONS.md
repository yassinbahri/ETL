# Decisions

## Stack

**Python + FastAPI + Postgres**, no message broker. The assignment leaves the
transport unspecified, and a polling HTTP source is enough to exercise every
required behavior (retries, rate limits, malformed records, at-least-once
delivery) without the operational weight of Kafka/RabbitMQ. Postgres gives
transactional `UPSERT` (`ON CONFLICT`) for idempotency and a real JSONB column
for dead-lettered payloads, both of which are the crux of this exercise.

## Real data, and a domain that matches the role

The dataset is deliberately chosen to mirror what this pipeline would carry in
practice: the UCI Machine Learning Repository's "Facebook metrics" dataset
(Moro, Rita & Vala, 2016) — 500 real posts from an actual cosmetics brand's
page, each flagged `paid` (a genuine ad campaign) or organic, with real
recorded impressions, reach, and engagement. It's not survey data or a toy
CSV — it's the same shape of paid-vs-organic performance metrics a digital ad
agency would ingest for reporting.

The assignment allows a real, simulated, or generated source, but specifically
asks for at-least-once duplicates, stale-version replays, malformed records,
and rate limiting — behaviors a static, historical dataset will not organically
produce on demand (it has no id or update-timestamp column at all, since it's
a one-time export). The compromise: `source` downloads and parses the real CSV
at startup, and only the *delivery* is synthetic — an assigned id, duplicate
re-sends, a later "resync" event, an occasional stale replay after it, ~5%
wire-corrupted payloads, randomized 500s, and a request-rate limit. This
mirrors a common real pattern (a chaos-injection proxy in front of a real
upstream) rather than fabricating the business data itself. As a bonus, the
raw dataset already has a few genuinely missing values (one post has no `Paid`
flag) — those flow through untouched and get dead-lettered exactly like the
injected ones, which is a nice authenticity check on the isolation logic.

## Idempotency

`records.id` is the primary key, and the upsert is guarded with
`WHERE records.updated_at < EXCLUDED.updated_at`. This single guard handles
both required cases for free: an exact duplicate is a no-op (condition false,
same timestamp), and a stale/older version arriving after a newer one is also a
no-op — without needing separate duplicate-detection logic.

## Resilience

The extraction client distinguishes two failure modes deliberately: 5xx/connection
errors get exponential backoff + jitter with a bounded retry count (a real
failure, capped so the pipeline doesn't hang forever on a truly dead source);
429s sleep for exactly the source's `Retry-After` header and don't count against
the retry budget (rate limiting is expected flow control, not a failure).

## Malformed records

Each record is validated against a Pydantic schema before upsert. Failures are
dead-lettered into an `errors` table (raw payload + reason) and processing
continues with the rest of the page — one bad record never halts the batch.
Dead-letter inserts are deduplicated on `(dedupe_key, reason)` so retries or a
resumed run don't spam the same failure repeatedly.

## Resume after interruption

The checkpoint (`last_cursor`, `status`) is advanced in the *same transaction*
as the page's records and dead-letters. A crash can therefore never leave the
checkpoint ahead of committed data — worst case it's slightly behind, and
re-fetching that page is safe because of the idempotent upsert guard above. On
restart, a `status = 'completed'` checkpoint short-circuits re-ingestion
entirely.

## Simplifications made for time

- **Single logical source stream, no partitioning/concurrency.** The pipeline
  processes one page at a time sequentially. A production system moving real
  volume would parallelize extraction across shards/workers; here it would add
  complexity (coordinating checkpoints across workers) disproportionate to the
  ~500-record demo dataset.
- **Fixed dataset per run.** The source parses the CSV once at container
  startup rather than continuously polling for live upstream changes — fitting,
  since the underlying dataset is itself a one-time historical export, not a
  live feed. A real integration against a live ads API would need a
  change-feed or scheduled re-poll strategy instead.
- **Artificial pacing delay (`PAGE_DELAY_SECONDS`, default 0.5s)** between pages,
  purely so the resume-after-crash behavior can be observed within a short demo
  window (an uninterrupted run otherwise finishes in well under a second). Not
  part of the core logic — safe to set to `0`.
- **No auth/TLS** between services — not relevant to the properties being
  tested, and out of scope for a local docker-compose demo.
- **Dead-letter records are never retried automatically.** They're isolated and
  reportable via `/errors`, but reprocessing a corrected record would currently
  require re-delivering it through the source rather than an explicit
  "reprocess dead-letter" endpoint. Given the time box, isolation + visibility
  was prioritized over building a full remediation workflow.
