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
"""Unit tests for structured error log formatting in batch and GET clients."""

import asyncio
import json
import unittest
from unittest import mock

from util import batch_client
from util import connectors
from util import redactor
from util.state_registry import MetricsRegistry


class _NoOpLimiter:

  def wait(self):
    pass

  async def __aenter__(self):
    return self

  async def __aexit__(self, exc_type, exc, tb):
    return False


class BatchErrorLogFormattingTest(unittest.TestCase):
  """Verifies batch and GET error logs emit bounded, sanitized summaries."""

  def setUp(self):
    redactor.clear_registered()

  def tearDown(self):
    redactor.clear_registered()

  def test_get_with_retry_formats_403_and_unexpected_status_via_redactor(self):
    redactor.register_secret("top-secret-403-token")
    logs = []
    client = batch_client.GraphBatchClient(log_func=logs.append)
    metrics = MetricsRegistry()
    session = mock.Mock()

    payload_403 = {
        "error": {
            "code": "Authorization_RequestDenied",
            "message": "Insufficient privileges Bearer top-secret-403-token",
            "innerError": {"request-id": "req-403-id"},
        },
        "extra_unstructured_blob": "should-not-appear-in-summary",
    }
    resp_403 = mock.Mock(
        status_code=403, text=json.dumps(payload_403)
    )
    resp_403.json.return_value = payload_403
    session.get.return_value = resp_403

    client.get_with_retry(
        session=session,
        url="https://graph.microsoft.com/v1.0/users",
        headers={"Authorization": "Bearer tok"},
        token_manager=mock.Mock(),
        token_data={"token": "tok"},
        metrics=metrics,
        limiter=_NoOpLimiter(),
        max_retries=1,
    )

    self.assertEqual(len(logs), 1)
    self.assertIn("code=Authorization_RequestDenied", logs[0])
    self.assertIn("request_id=req-403-id", logs[0])
    self.assertNotIn("top-secret-403-token", logs[0])
    self.assertNotIn("should-not-appear-in-summary", logs[0])

    # Unexpected non-retryable status (e.g., 400) also formats via redactor.
    logs.clear()
    payload_400 = {
        "error": {
            "code": "BadRequest",
            "message": "Invalid filter Bearer top-secret-403-token",
            "innerError": {"request-id": "req-400-id"},
        },
        "extra_unstructured_blob": "also-omitted",
    }
    resp_400 = mock.Mock(status_code=400, text=json.dumps(payload_400))
    resp_400.json.return_value = payload_400
    session.get.return_value = resp_400
    with mock.patch.object(batch_client.time, "sleep"):
      with self.assertRaises(ConnectionError):
        client.get_with_retry(
            session=session,
            url="https://graph.microsoft.com/v1.0/users",
            headers={"Authorization": "Bearer tok"},
            token_manager=mock.Mock(),
            token_data={"token": "tok"},
            metrics=metrics,
            limiter=_NoOpLimiter(),
            max_retries=1,
        )

    self.assertEqual(len(logs), 1)
    self.assertIn("code=BadRequest", logs[0])
    self.assertIn("request_id=req-400-id", logs[0])
    self.assertNotIn("top-secret-403-token", logs[0])
    self.assertNotIn("also-omitted", logs[0])

  def test_get_with_retry_and_async_truncate_and_sanitize_exceptions(self):
    redactor.register_secret("leak-in-exc-999")
    logs = []
    client = batch_client.GraphBatchClient(log_func=logs.append)
    metrics = MetricsRegistry()
    long_msg = "failure leak-in-exc-999 " + ("x" * 500)

    session = mock.Mock()
    session.get.side_effect = RuntimeError(long_msg)
    with mock.patch.object(batch_client.time, "sleep"):
      with self.assertRaises(ConnectionError):
        client.get_with_retry(
            session=session,
            url="https://graph.microsoft.com/v1.0/users",
            headers={"Authorization": "Bearer tok"},
            token_manager=mock.Mock(),
            token_data={"token": "tok"},
            metrics=metrics,
            limiter=_NoOpLimiter(),
            max_retries=1,
        )

    self.assertEqual(len(logs), 1)
    self.assertIn("RuntimeError:", logs[0])
    self.assertNotIn("leak-in-exc-999", logs[0])
    self.assertLess(len(logs[0]), 400)

    async_logs = []
    async_client = batch_client.GraphBatchClient(log_func=async_logs.append)
    async_session = mock.Mock()
    async_session.get.side_effect = RuntimeError(long_msg)

    async def run_async():
      with mock.patch.object(batch_client.asyncio, "sleep"):
        with self.assertRaises(ConnectionError):
          await async_client.get_with_retry_async(
              session=async_session,
              url="https://graph.microsoft.com/v1.0/users",
              headers={"Authorization": "Bearer tok"},
              token_manager=mock.Mock(),
              token_data={"token": "tok"},
              metrics=metrics,
              limiter=_NoOpLimiter(),
              max_retries=1,
          )

    asyncio.run(run_async())
    self.assertEqual(len(async_logs), 1)
    self.assertIn("RuntimeError:", async_logs[0])
    self.assertNotIn("leak-in-exc-999", async_logs[0])
    self.assertLess(len(async_logs[0]), 400)

  def test_batch_network_exceptions_truncate_and_sanitize_secrets(self):
    redactor.register_secret("batch-net-secret-xyz")
    long_msg = "connection reset batch-net-secret-xyz " + ("y" * 500)

    # 1. GraphBatchClient.execute_batch_request
    gbc_logs = []
    client = batch_client.GraphBatchClient(log_func=gbc_logs.append)
    session = mock.Mock()
    session.post.side_effect = RuntimeError(long_msg)
    tm = mock.Mock()
    tm.retries = 1
    with mock.patch.object(batch_client.time, "sleep"):
      with self.assertRaises(RuntimeError):
        client.execute_batch_request(
            session=session,
            batch_url="https://graph.microsoft.com/v1.0/$batch",
            token_manager=tm,
            token_data={"token": "tok"},
            requests_payload=[{"id": "1", "method": "GET", "url": "/users/1"}],
            metrics=MetricsRegistry(),
            limiter=_NoOpLimiter(),
            context="test_gbc_exc",
        )

    joined_gbc = "\n".join(gbc_logs)
    self.assertIn("RuntimeError:", joined_gbc)
    self.assertNotIn("batch-net-secret-xyz", joined_gbc)
    self.assertLess(len(gbc_logs[0]), 400)

    # 2. UrlInvoker.execute_batch_request
    conn_logs = []
    invoker = connectors.UrlInvoker(tm, 1, 1, 0, 0.0)
    with mock.patch.object(connectors.time, "sleep"):
      invoker.execute_batch_request(
          session=session,
          batch_url="https://graph.microsoft.com/v1.0/$batch",
          token_manager=tm,
          token_data={"token": "tok", "client_id": "cid"},
          requests_payload=[{"id": "1", "method": "GET", "url": "/users/1"}],
          logger=conn_logs.append,
          context="test_conn_exc",
      )

    joined_conn = "\n".join(conn_logs)
    self.assertIn("RuntimeError:", joined_conn)
    self.assertNotIn("batch-net-secret-xyz", joined_conn)
    self.assertLess(len(conn_logs[0]), 400)


if __name__ == "__main__":
  unittest.main()
