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

"""Unit tests for UrlInvoker log summaries of batch sub-responses."""

import unittest
from unittest import mock

from util import connectors
from util import redactor

PAYLOAD_MARKER = "payload-marker-value"
BATCH_URL = "https://graph.microsoft.com/v1.0/$batch"
SLOT_TOKEN = "slot-credential-value"


def _item(item_id: str, status: int, **fields) -> dict:
  return {"id": item_id, "status": status, **fields}


def _coded_body(code: str) -> dict:
  return {"error": {"code": code, "message": f"{code} occurred."}}


class UrlInvokerLoggingTestCase(unittest.TestCase):

  def setUp(self):
    super().setUp()
    redactor.clear_registered()
    self.addCleanup(redactor.clear_registered)
    self.token_manager = mock.Mock()
    self.token_manager.retries = 3
    self.token_data = {"token": SLOT_TOKEN, "client_id": "client-12345"}
    self.token_manager.get_valid_token_slot.return_value = self.token_data
    self.invoker = connectors.UrlInvoker(self.token_manager, 1, 1, 0, 0.0)
    self.logs: list[str] = []


class InvokeSummaryTest(UrlInvokerLoggingTestCase):

  def _invoke_with_responses(self, responses: dict) -> list:
    batch = [{"id": item_id, "url": "/users"} for item_id in responses]
    with mock.patch.object(
        self.invoker, "execute_batch_request", return_value=responses
    ), mock.patch("util.connectors.time.sleep", return_value=None):
      return self.invoker.invoke(
          "https://graph.microsoft.com/v1.0", batch, self.logs.append,
          context="summary_test",
      )

  def test_summary_handles_every_body_shape(self):
    responses = {
        "1": _item("1", 503, body=_coded_body("serviceNotAvailable")),
        "2": _item("2", 503, body=PAYLOAD_MARKER),
        "3": _item("3", 504, body=None),
        "4": _item("4", 500, body=[PAYLOAD_MARKER]),
        "5": _item("5", 502, body={"value": [{"name": PAYLOAD_MARKER}]}),
    }

    result = self._invoke_with_responses(responses)

    self.assertEqual(len(result), len(responses))
    summary_lines = [
        line for line in self.logs if "Consistent failures observed" in line
    ]
    self.assertEqual(len(summary_lines), 1)
    summary = summary_lines[0]
    self.assertIn("id=1; status=503; code=serviceNotAvailable", summary)
    self.assertIn("id=3; status=504", summary)
    self.assertIn("id=5; status=502", summary)
    for line in self.logs:
      self.assertNotIn(PAYLOAD_MARKER, line)
      self.assertNotIn("Error in summary_test", line)
    self.token_manager.return_token_slot.assert_called_once_with(
        self.token_data
    )

  def test_summary_lists_a_bounded_number_of_items(self):
    extra_items = 3
    total = connectors.MAX_LOGGED_BATCH_ITEMS + extra_items
    responses = {
        str(index): _item(str(index), 503, body=_coded_body("busy"))
        for index in range(total)
    }

    self._invoke_with_responses(responses)

    summary = next(
        line for line in self.logs if "Consistent failures observed" in line
    )
    self.assertEqual(
        summary.count("status=503"), connectors.MAX_LOGGED_BATCH_ITEMS
    )
    self.assertTrue(summary.endswith(f"and {extra_items} more"))

  def test_invoke_returns_empty_list_when_slot_checkout_raises(self):
    self.token_manager.get_valid_token_slot.side_effect = RuntimeError(
        "pool unavailable"
    )

    result = self.invoker.invoke(
        "https://graph.microsoft.com/v1.0",
        [{"id": "1", "url": "/users"}],
        self.logs.append,
        context="checkout_test",
    )

    self.assertEqual(result, [])
    self.assertEqual(self.logs, ["Error in checkout_test: pool unavailable"])
    self.token_manager.return_token_slot.assert_not_called()


class ExecuteBatchRequestLoggingTest(UrlInvokerLoggingTestCase):

  def _execute(self, batch_responses: list, request_ids: list) -> dict:
    session = mock.Mock()
    response = mock.Mock(status_code=200)
    response.json.return_value = {"responses": batch_responses}
    session.post.return_value = response
    self.session = session
    with mock.patch(
        "util.connectors.time.sleep", return_value=None
    ), mock.patch("util.connectors.random.uniform", return_value=0.0):
      return self.invoker.execute_batch_request(
          session=session,
          batch_url=BATCH_URL,
          token_manager=self.token_manager,
          token_data=self.token_data,
          requests_payload=[
              {"id": item_id, "method": "GET", "url": "/users"}
              for item_id in request_ids
          ],
          logger=self.logs.append,
          context="shape_test",
      )

  def test_items_with_any_body_shape_are_returned_in_one_request(self):
    batch_responses = [
        _item("1", 204),
        _item("2", 200, body=None),
        _item("3", 200, body=f"{PAYLOAD_MARKER} error text"),
        _item("4", 404, body=_coded_body("itemNotFound")),
        _item("5", 200, body={"value": []}),
    ]

    result = self._execute(batch_responses, ["1", "2", "3", "4", "5"])

    self.assertEqual(self.session.post.call_count, 1)
    self.assertEqual(sorted(result), ["1", "2", "3", "4", "5"])
    for item in batch_responses:
      self.assertIs(result[item["id"]], item)
    self.assertTrue(
        any("id=4; status=404; code=itemNotFound" in line for line in self.logs)
    )
    for line in self.logs:
      self.assertNotIn(PAYLOAD_MARKER, line)
      self.assertNotIn("Network Exception", line)

  def test_throttled_item_log_holds_summary_only(self):
    throttled = _item(
        "1",
        429,
        headers={"Retry-After": "1"},
        body={
            "error": {"code": "TooManyRequests", "message": "Slow down."},
            "detail": PAYLOAD_MARKER,
        },
    )
    self.token_manager.retries = 1

    self._execute([throttled], ["1"])

    throttle_lines = [
        line for line in self.logs if "Received Throttling error" in line
    ]
    self.assertEqual(len(throttle_lines), 1)
    self.assertIn("id=1; status=429; code=TooManyRequests", throttle_lines[0])
    for line in self.logs:
      self.assertNotIn(PAYLOAD_MARKER, line)
      self.assertNotIn(SLOT_TOKEN, line)


if __name__ == "__main__":
  unittest.main()
