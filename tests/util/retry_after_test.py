# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Unit tests for bounded Retry-After handling and throttle lock behavior."""

import asyncio
import threading
import time
import unittest
from unittest import mock

from util import batch_client
from util import connectors
from util.state_registry import MetricsRegistry


class _NoOpLimiter:

  def wait(self):
    pass

  async def __aenter__(self):
    return self

  async def __aexit__(self, exc_type, exc, tb):
    return False


class _FakeAsyncResponse:

  def __init__(self, status: int, headers: dict[str, str], payload=None):
    self.status = status
    self.headers = headers
    self._payload = payload or {}

  async def json(self):
    return self._payload

  async def text(self):
    return ""

  async def __aenter__(self):
    return self

  async def __aexit__(self, exc_type, exc, tb):
    return False


class BoundedRetryAfterTest(unittest.TestCase):
  """Verifies Retry-After bounds and non-blocking throttle lock release."""

  def test_parse_retry_after_rejects_negative_nan_inf_and_clamps(self):
    for mod in (connectors, batch_client):
      parse = mod._parse_retry_after
      self.assertEqual(parse("12", default=5.0), 12.0)
      self.assertEqual(parse("999999", default=5.0), mod.MAX_RETRY_AFTER_SEC)
      self.assertEqual(parse("-10", default=5.0), 5.0)
      self.assertEqual(parse("nan", default=5.0), 5.0)
      self.assertEqual(parse("inf", default=5.0), 5.0)
      self.assertEqual(parse("-inf", default=5.0), 5.0)
      self.assertEqual(parse("not-a-number", default=5.0), 5.0)
      self.assertEqual(parse(None, default=5.0), 5.0)

  def test_connectors_inner_429_clamps_throttle_until_and_sleep(self):
    tm = mock.Mock()
    tm.retries = 2
    invoker = connectors.UrlInvoker(tm, 1, 1, 0, 0.0)
    session = mock.Mock()
    resp_429 = mock.Mock(status_code=200)
    resp_429.json.return_value = {
        "responses": [
            {
                "id": "1",
                "status": 429,
                "headers": {"Retry-After": "999999999"},
                "body": {"error": {"code": "TooManyRequests"}},
            }
        ]
    }
    resp_ok = mock.Mock(status_code=200)
    resp_ok.json.return_value = {
        "responses": [{"id": "1", "status": 200, "body": {"value": []}}]
    }
    session.post.side_effect = [resp_429, resp_ok]

    sleeps = []
    with (
        mock.patch.object(
            connectors.time, "sleep", side_effect=sleeps.append
        ),
        mock.patch.object(connectors.random, "uniform", return_value=0.0),
    ):
      before = time.time()
      result = invoker.execute_batch_request(
          session=session,
          batch_url="https://graph.microsoft.com/v1.0/$batch",
          token_manager=tm,
          token_data={"token": "tok", "client_id": "cid"},
          requests_payload=[{"id": "1", "method": "GET", "url": "/users"}],
          logger=lambda _m: None,
          context="test",
      )

    self.assertIn("1", result)
    self.assertLessEqual(
        invoker.throttle_until - before, connectors.MAX_RETRY_AFTER_SEC + 5.0
    )
    self.assertTrue(all(0.0 <= s <= connectors.MAX_RETRY_AFTER_SEC for s in sleeps))

  def test_connectors_global_throttle_releases_lock_before_sleeping_and_honors_stop(self):
    tm = mock.Mock()
    tm.retries = 1
    invoker = connectors.UrlInvoker(tm, 1, 1, 0, 0.0)
    invoker.throttle_until = time.time() + 1000.0
    stop_event = threading.Event()
    lock_was_free = []

    def fake_wait(timeout=None):
      # The lock must NOT be held while waiting on the throttle window.
      acquired = invoker.lock.acquire(blocking=False)
      lock_was_free.append(acquired)
      if acquired:
        invoker.lock.release()
      self.assertLessEqual(timeout, connectors.MAX_RETRY_AFTER_SEC)
      stop_event.set()
      return True

    session = mock.Mock()
    with mock.patch.object(stop_event, "wait", side_effect=fake_wait):
      result = invoker.execute_batch_request(
          session=session,
          batch_url="https://graph.microsoft.com/v1.0/$batch",
          token_manager=tm,
          token_data={"token": "tok", "client_id": "cid"},
          requests_payload=[{"id": "1", "method": "GET", "url": "/users"}],
          logger=lambda _m: None,
          stop_event=stop_event,
          context="test",
      )

    self.assertEqual(result, {})
    self.assertEqual(lock_was_free, [True])
    session.post.assert_not_called()

  def test_batch_client_get_with_retry_bounds_malformed_retry_after(self):
    client = batch_client.GraphBatchClient(log_func=lambda _m: None)
    metrics = MetricsRegistry()
    tm = mock.Mock()
    session = mock.Mock()

    bad_headers = ["999999", "-5", "nan", "inf"]
    for raw_header in bad_headers:
      resp_429 = mock.Mock(
          status_code=429, headers={"Retry-After": raw_header}, text=""
      )
      resp_ok = mock.Mock(status_code=200, headers={}, text="{}")
      session.get.side_effect = [resp_429, resp_ok]

      sleeps = []
      with mock.patch.object(
          batch_client.time, "sleep", side_effect=sleeps.append
      ):
        res = client.get_with_retry(
            session=session,
            url="https://graph.microsoft.com/v1.0/users",
            headers={"Authorization": "Bearer tok"},
            token_manager=tm,
            token_data={"token": "tok"},
            metrics=metrics,
            limiter=_NoOpLimiter(),
            max_retries=2,
            backoff=2,
        )
      self.assertEqual(res.status_code, 200)
      self.assertEqual(len(sleeps), 1)
      expected = batch_client.MAX_RETRY_AFTER_SEC if raw_header == "999999" else 2.0
      self.assertEqual(sleeps[0], expected)

  def test_batch_client_get_with_retry_async_bounds_malformed_retry_after(self):
    client = batch_client.GraphBatchClient(log_func=lambda _m: None)
    metrics = MetricsRegistry()
    tm = mock.Mock()

    async def run_case(raw_header: str) -> list[float]:
      responses = iter([
          _FakeAsyncResponse(429, {"Retry-After": raw_header}),
          _FakeAsyncResponse(200, {}, {"value": []}),
      ])
      session = mock.Mock()
      session.get.side_effect = lambda *_a, **_kw: next(responses)
      sleeps = []

      async def fake_sleep(sec):
        sleeps.append(sec)

      with mock.patch.object(
          batch_client.asyncio, "sleep", side_effect=fake_sleep
      ):
        payload, status = await client.get_with_retry_async(
            session=session,
            url="https://graph.microsoft.com/v1.0/users",
            headers={"Authorization": "Bearer tok"},
            token_manager=tm,
            token_data={"token": "tok"},
            metrics=metrics,
            limiter=_NoOpLimiter(),
            max_retries=2,
            backoff=2,
        )
      self.assertEqual(status, 200)
      self.assertEqual(payload, {"value": []})
      return sleeps

    for raw_header, expected in (
        ("999999", batch_client.MAX_RETRY_AFTER_SEC),
        ("-3", 5.0),
        ("nan", 5.0),
        ("inf", 5.0),
    ):
      sleeps = asyncio.run(run_case(raw_header))
      self.assertEqual(sleeps, [expected])


if __name__ == "__main__":
  unittest.main()
