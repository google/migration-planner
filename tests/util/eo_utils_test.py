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
"""Unit tests for Exchange Online batch query helpers in util.eo_utils."""

import unittest
from unittest import mock

from util import eo_utils


class EoUtilsSelectFieldsTest(unittest.TestCase):
  """Verifies calendar and event queries request only required ID fields."""

  def test_fetch_user_batch_data_calendars_uses_select_id_only(self):
    token_manager = mock.Mock()
    token_data = {"token": "tok"}
    token_manager.get_valid_token_slot.return_value = token_data
    token_manager.get_session.return_value = mock.Mock()

    user_chunk = [
        {
            "User ID / Group ID": "user-1",
            "User Principal Name / Group Mail": "alice@example.com",
        }
    ]
    captured_payloads = []

    def fake_execute_batch(
        session,
        batch_url,
        tm,
        td,
        requests_payload,
        logger,
        stop_event=None,
        context="",
    ):
      captured_payloads.append(requests_payload)
      return {
          "0": {
              "status": 200,
              "body": {"value": [{"id": "cal-1"}, {"id": "cal-2"}]},
          }
      }

    with (
        mock.patch.object(
            eo_utils.UrlInvoker,
            "execute_batch_request",
            side_effect=fake_execute_batch,
        ),
        mock.patch.object(
            eo_utils, "fetch_calendar_events", return_value=42
        ) as mock_fetch_events,
    ):
      result = eo_utils.fetch_user_batch_data(
          user_chunk=user_chunk,
          resource_type="calendars",
          token_manager=token_manager,
          logger=mock.Mock(),
      )

    self.assertEqual(len(captured_payloads), 1)
    url = captured_payloads[0][0]["url"]
    self.assertEqual(url, "/users/user-1/calendars?$select=id&$top=100")
    self.assertNotIn("name", url)
    mock_fetch_events.assert_called_once()
    self.assertEqual(result["calendars"], 2)
    self.assertEqual(result["events"], 42)
    self.assertEqual(user_chunk[0]["Calendar Count"], 2)
    self.assertEqual(user_chunk[0]["Event Count"], 42)
    token_manager.return_token_slot.assert_called_once_with(token_data)

  def test_fetch_calendar_events_uses_select_id_only(self):
    captured_payloads = []

    def fake_execute_batch(
        session,
        batch_url,
        tm,
        td,
        requests_payload,
        logger,
        stop_event=None,
        context="",
    ):
      captured_payloads.append(requests_payload)
      return {
          "0": {"status": 200, "body": {"@odata.count": 15}},
          "1": {"status": 200, "body": {"@odata.count": 7}},
      }

    with mock.patch.object(
        eo_utils.UrlInvoker,
        "execute_batch_request",
        side_effect=fake_execute_batch,
    ):
      total = eo_utils.fetch_calendar_events(
          user_id="user-1",
          calendars=[{"id": "cal/primary"}, {"id": "cal-2"}],
          session=mock.Mock(),
          token_manager=mock.Mock(),
          token_data={"token": "tok"},
          logger=mock.Mock(),
      )

    self.assertEqual(total, 22)
    self.assertEqual(len(captured_payloads), 1)
    urls = [req["url"] for req in captured_payloads[0]]
    self.assertEqual(
        urls,
        [
            "/users/user-1/calendars/cal%2Fprimary/events?$count=true&$top=1&$select=id",
            "/users/user-1/calendars/cal-2/events?$count=true&$top=1&$select=id",
        ],
    )
    for url in urls:
      self.assertNotIn("organizer", url)


if __name__ == "__main__":
  unittest.main()
