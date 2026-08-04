import os
import time

import psycopg
from psycopg_pool import ConnectionPool

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://etl:etl@postgres:5432/etl"
)


def _wait_for_db(url: str, attempts: int = 30, delay: float = 1.0) -> None:
    last_exc = None
    for _ in range(attempts):
        try:
            with psycopg.connect(url, connect_timeout=3):
                return
        except psycopg.OperationalError as exc:
            last_exc = exc
            time.sleep(delay)
    raise RuntimeError(f"database never became available: {last_exc}")


_wait_for_db(DATABASE_URL)

pool = ConnectionPool(DATABASE_URL, min_size=1, max_size=5, open=True)


def apply_schema(schema_path: str) -> None:
    with open(schema_path, "r", encoding="utf-8") as f:
        ddl = f.read()
    with pool.connection() as conn:
        conn.execute(ddl)
