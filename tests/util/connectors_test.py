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

"""Unit tests for UrlInvoker retry, cancellation, and error-handling paths."""

import threading
import unittest
from unittest import mock

from util import connectors
from util import security_validators

BASE_URL = "https://graph.microsoft.com/v1.0"
BATCH_URL = f"{BASE_URL}/$batch"


def _json_response(items: list[dict[str, object]]) -> mock.Mock:
  resp = mock.Mock(status_code=200, headers={})
  resp.json.return_value = {"responses": items}
  return resp


class UrlInvokerTest(unittest.TestCase):
  """Verifies UrlInvoker handling of retries, throttling, and cancellation."""

  def setUp(self):
    super().setUp()
    self.token_manager = mock.create_autospec(
        connectors.TokenManager, instance=True
    )
    self.token_manager.retries = 2
    self.token_manager.refresh_token_data.return_value = True
    self.token_data = {"token": "slot-token", "client_id": "client-12345"}
    self.session = mock.Mock()
    self.token_manager.get_valid_token_slot.return_value = self.token_data
    self.token_manager.get_session.return_value = self.session
    self.invoker = connectors.UrlInvoker(self.token_manager, 1, 1, 0, 0.0)
    self.logs: list[str] = []
    self.sleeps: list[float] = []
    self.request = [{"id": "1", "method": "GET", "url": "/users"}]

    sleep_patcher = mock.patch.object(
        connectors.time, "sleep", side_effect=self.sleeps.append
    )
    uniform_patcher = mock.patch.object(
        connectors.random, "uniform", return_value=0.0
    )
    self.addCleanup(sleep_patcher.stop)
    self.addCleanup(uniform_patcher.stop)
    sleep_patcher.start()
    uniform_patcher.start()

  def _execute(
      self, stop_event: threading.Event | mock.Mock | None = None
  ) -> dict[str, dict[str, object]]:
    return self.invoker.execute_batch_request(
        self.session,
        BATCH_URL,
        self.token_manager,
        self.token_data,
        self.request,
        self.logs.append,
        stop_event=stop_event,
        context="unit_test",
    )

  def test_invoke_with_none_logger_succeeds_and_returns_slot(self):
    self.session.post.return_value = _json_response(
        [{"id": "1", "status": 200, "body": {"value": []}}]
    )

    result = self.invoker.invoke(BASE_URL, self.request, None)

    self.assertEqual(len(result), 1)
    self.assertEqual(result[0]["status"], 200)
    self.token_manager.return_token_slot.assert_called_once_with(
        self.token_data
    )

  def test_execute_stops_immediately_when_stop_event_is_set(self):
    stop_event = threading.Event()
    stop_event.set()

    result = self._execute(stop_event=stop_event)

    self.assertEqual(result, {})
    self.session.post.assert_not_called()

  def test_execute_retries_on_invalid_json_response(self):
    bad_resp = mock.Mock(status_code=200, headers={})
    bad_resp.json.side_effect = ValueError("malformed json")
    ok_resp = _json_response([{"id": "1", "status": 200, "body": {}}])
    self.session.post.side_effect = [bad_resp, ok_resp]

    result = self._execute()

    self.assertEqual(result["1"]["status"], 200)
    self.assertEqual(self.sleeps, [0.0, 2, 0.0])
    self.assertTrue(any("Invalid JSON response" in msg for msg in self.logs))

  def test_execute_inner_429_without_retry_after_uses_backoff(self):
    resp_429 = _json_response(
        [{"id": "1", "status": 429, "headers": {}, "body": {}}]
    )
    ok_resp = _json_response([{"id": "1", "status": 200, "body": {}}])
    self.session.post.side_effect = [resp_429, ok_resp]

    result = self._execute()

    self.assertEqual(result["1"]["status"], 200)
    self.assertEqual(self.sleeps, [0.0, 1, 0.0])

  def test_execute_inner_503_retries_matched_string_id(self):
    resp_503 = _json_response([{"id": "1", "status": 503, "body": {}}])
    ok_resp = _json_response([{"id": "1", "status": 200, "body": {}}])
    self.session.post.side_effect = [resp_503, ok_resp]

    result = self._execute()

    self.assertEqual(result["1"]["status"], 200)
    self.assertEqual(self.sleeps, [0.0, 2.0, 0.0])

  def test_execute_stops_before_partial_retry_processing(self):
    stop_event = threading.Event()
    resp_401 = mock.Mock(status_code=200, headers={})

    def parse_and_cancel():
      stop_event.set()
      return {"responses": [{"id": "1", "status": 401, "body": {}}]}

    resp_401.json.side_effect = parse_and_cancel
    self.session.post.return_value = resp_401

    result = self._execute(stop_event=stop_event)

    self.assertEqual(result, {})
    self.token_manager.refresh_token_data.assert_not_called()

  def test_execute_stops_before_partial_retry_sleep(self):
    stop_event = threading.Event()
    self.session.post.return_value = _json_response(
        [{"id": "1", "status": 401, "body": {}}]
    )

    def refresh_and_cancel(*unused_args, **unused_kwargs):
      stop_event.set()
      return True

    self.token_manager.refresh_token_data.side_effect = refresh_and_cancel

    with mock.patch.object(stop_event, "wait") as mock_wait:
      result = self._execute(stop_event=stop_event)

    self.assertEqual(result, {})
    self.assertEqual(self.session.post.call_count, 1)
    mock_wait.assert_not_called()
    self.assertTrue(any("Batch partial failure" in msg for msg in self.logs))

  def test_execute_outer_429_retries_without_stop_event(self):
    resp_429 = mock.Mock(status_code=429, headers={"Retry-After": "4"})
    ok_resp = _json_response([{"id": "1", "status": 200, "body": {}}])
    self.session.post.side_effect = [resp_429, ok_resp]

    result = self._execute()

    self.assertEqual(result["1"]["status"], 200)
    self.assertEqual(self.sleeps, [0.0, 4.0, 0.0])
    self.assertTrue(any("Batch 429 Throttled" in msg for msg in self.logs))

  def test_execute_outer_429_stops_when_event_set_during_post(self):
    stop_event = threading.Event()

    def post_and_cancel(*unused_args, **unused_kwargs):
      stop_event.set()
      return mock.Mock(status_code=429, headers={})

    self.session.post.side_effect = post_and_cancel

    result = self._execute(stop_event=stop_event)

    self.assertEqual(result, {})
    self.assertEqual(self.session.post.call_count, 1)

  def test_execute_outer_429_stops_when_event_set_during_wait(self):
    stop_event = mock.Mock(spec=threading.Event)
    stop_event.is_set.return_value = False
    stop_event.wait.return_value = True
    self.session.post.return_value = mock.Mock(status_code=429, headers={})

    result = self._execute(stop_event=stop_event)

    self.assertEqual(result, {})
    self.assertEqual(self.session.post.call_count, 1)
    stop_event.wait.assert_called_once_with(timeout=5.0)

  def test_execute_outer_401_stops_when_event_set_during_post(self):
    stop_event = threading.Event()

    def post_and_cancel(*unused_args, **unused_kwargs):
      stop_event.set()
      return mock.Mock(status_code=401, headers={})

    self.session.post.side_effect = post_and_cancel

    result = self._execute(stop_event=stop_event)

    self.assertEqual(result, {})
    self.token_manager.refresh_token_data.assert_not_called()

  def test_execute_outer_unexpected_status_logs_and_stops(self):
    self.session.post.return_value = mock.Mock(
        status_code=500,
        headers={},
        text="Internal error",
        reason="Internal Server Error",
    )

    result = self._execute()

    self.assertEqual(result, {})
    self.assertEqual(self.session.post.call_count, 1)
    self.assertTrue(any("Batch failed with 500" in msg for msg in self.logs))

  def test_execute_reraises_disallowed_host_error(self):
    self.session.post.side_effect = security_validators.DisallowedHostError(
        "blocked"
    )

    with self.assertRaises(security_validators.DisallowedHostError):
      self._execute()

  def test_execute_exception_retries_without_stop_event(self):
    ok_resp = _json_response([{"id": "1", "status": 200, "body": {}}])
    self.session.post.side_effect = [RuntimeError("boom"), ok_resp]

    result = self._execute()

    self.assertEqual(result["1"]["status"], 200)
    self.assertEqual(self.sleeps, [0.0, 2, 0.0])

  def test_execute_exception_stops_when_event_set_during_post(self):
    stop_event = threading.Event()

    def post_and_fail(*unused_args, **unused_kwargs):
      stop_event.set()
      raise RuntimeError("boom")

    self.session.post.side_effect = post_and_fail

    result = self._execute(stop_event=stop_event)

    self.assertEqual(result, {})
    self.assertEqual(self.session.post.call_count, 1)

  def test_execute_exception_stops_when_event_set_during_wait(self):
    stop_event = mock.Mock(spec=threading.Event)
    stop_event.is_set.return_value = False
    stop_event.wait.return_value = True
    self.session.post.side_effect = RuntimeError("boom")

    result = self._execute(stop_event=stop_event)

    self.assertEqual(result, {})
    self.assertEqual(self.session.post.call_count, 1)
    stop_event.wait.assert_called_once_with(timeout=2)


if __name__ == "__main__":
  unittest.main()
