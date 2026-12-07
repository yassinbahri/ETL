import logging
import math
import os
import random
import time

import requests

logger = logging.getLogger("pipeline.extract")

SOURCE_URL = os.environ.get("SOURCE_URL", "http://source:8000")
PAGE_SIZE = int(os.environ.get("PAGE_SIZE", "50"))

MAX_RETRIES = 8
BASE_BACKOFF = 0.5
MAX_BACKOFF = 10.0


def _sleep_with_backoff(attempt: int, reason: str) -> None:
    delay = min(MAX_BACKOFF, BASE_BACKOFF * (2 ** (attempt - 1)))
    sleep_for = delay + random.uniform(0, delay * 0.3)
    logger.warning("transient failure (%s), retrying in %.2fs (attempt %d/%d)", reason, sleep_for, attempt, MAX_RETRIES)
    time.sleep(sleep_for)


def fetch_page(cursor: int, limit: int = PAGE_SIZE) -> dict:
    attempt = 0
    while True:
        try:
            resp = requests.get(
                f"{SOURCE_URL}/records", params={"cursor": cursor, "limit": limit}, timeout=5.0
            )
        except requests.RequestException as exc:
            attempt += 1
            if attempt > MAX_RETRIES:
                raise
            _sleep_with_backoff(attempt, f"connection error: {exc}")
            continue

        if resp.status_code == 429:
            attempt += 1
            if attempt > MAX_RETRIES:
                resp.raise_for_status()
            try:
                retry_after = float(resp.headers.get("Retry-After", 1.0))
            except (TypeError, ValueError):
                retry_after = -1.0
            if not math.isfinite(retry_after) or retry_after < 0:
                _sleep_with_backoff(attempt, "HTTP 429 with invalid Retry-After")
            else:
                logger.info("rate limited by source, sleeping %.2fs", retry_after)
                time.sleep(retry_after)
            continue

        if resp.status_code >= 500:
            attempt += 1
            if attempt > MAX_RETRIES:
                resp.raise_for_status()
            _sleep_with_backoff(attempt, f"HTTP {resp.status_code}")
            continue

        resp.raise_for_status()
        return resp.json()
