import random
import time
from collections import deque

from fastapi import HTTPException

TRANSIENT_ERROR_RATE = 0.15
RATE_LIMIT_PER_SECOND = 5
RATE_LIMIT_WINDOW = 1.0

_request_times: deque[float] = deque()


def enforce_rate_limit() -> None:
    now = time.monotonic()
    while _request_times and now - _request_times[0] > RATE_LIMIT_WINDOW:
        _request_times.popleft()

    if len(_request_times) >= RATE_LIMIT_PER_SECOND:
        retry_after = round(RATE_LIMIT_WINDOW - (now - _request_times[0]), 2)
        raise HTTPException(
            status_code=429,
            detail="rate limit exceeded",
            headers={"Retry-After": str(max(retry_after, 0.1))},
        )

    _request_times.append(now)


def maybe_fail_transiently() -> None:
    if random.random() < TRANSIENT_ERROR_RATE:
        raise HTTPException(status_code=500, detail="transient upstream error, retry")
