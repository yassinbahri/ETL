import unittest
from unittest.mock import Mock, call, patch

import requests

from app import extract


def response(status, header=None):
    result = Mock(status_code=status, headers={})
    if header is not None:
        result.headers["Retry-After"] = header
    if status >= 400:
        result.raise_for_status.side_effect = requests.HTTPError(f"HTTP {status}")
    result.json.return_value = {"records": []}
    return result


class FetchPageRetryTests(unittest.TestCase):
    def test_repeated_rate_limits_exhaust_the_retry_budget(self):
        with (
            patch.object(extract, "MAX_RETRIES", 2),
            patch.object(
                extract.requests, "get", side_effect=[response(429, "0.25")] * 3
            ) as get,
            patch.object(extract.time, "sleep") as sleep,
        ):
            with self.assertRaisesRegex(requests.HTTPError, "HTTP 429"):
                extract.fetch_page(17)
        self.assertEqual(get.call_count, 3)
        self.assertEqual(sleep.call_args_list, [call(0.25), call(0.25)])

    def test_invalid_retry_after_uses_normal_backoff(self):
        for header in ("invalid", "-1", "NaN", "Infinity"):
            with (
                self.subTest(header=header),
                patch.object(
                    extract.requests,
                    "get",
                    side_effect=[response(429, header), response(200)],
                ),
                patch.object(extract, "_sleep_with_backoff") as backoff,
                patch.object(extract.time, "sleep") as sleep,
            ):
                self.assertEqual(extract.fetch_page(17), {"records": []})
                backoff.assert_called_once_with(1, "HTTP 429 with invalid Retry-After")
                sleep.assert_not_called()

    def test_missing_header_keeps_one_second_delay(self):
        with (
            patch.object(
                extract.requests, "get", side_effect=[response(429), response(200)]
            ),
            patch.object(extract.time, "sleep") as sleep,
        ):
            self.assertEqual(extract.fetch_page(17), {"records": []})
        sleep.assert_called_once_with(1.0)

    def test_rate_limit_shares_budget_with_other_transient_errors(self):
        with (
            patch.object(extract, "MAX_RETRIES", 2),
            patch.object(
                extract.requests,
                "get",
                side_effect=[
                    requests.RequestException("offline"),
                    response(500),
                    response(429, "0.25"),
                ],
            ) as get,
            patch.object(extract, "_sleep_with_backoff") as backoff,
            patch.object(extract.time, "sleep") as sleep,
        ):
            with self.assertRaisesRegex(requests.HTTPError, "HTTP 429"):
                extract.fetch_page(17)
        self.assertEqual(get.call_count, 3)
        self.assertEqual(backoff.call_count, 2)
        sleep.assert_not_called()
