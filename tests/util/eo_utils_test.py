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


class _Response:

  def __init__(self, status_code):
    self.status_code = status_code


def _session(*status_codes):
  session = mock.Mock()
  session.get.side_effect = [_Response(code) for code in status_codes]
  return session


class MailboxAccessProbeTest(unittest.TestCase):
  """Verifies the single mailbox request made after sign-in."""

  def test_readable_mailbox_gives_ok_with_one_small_request(self):
    session = _session(200)
    outcome = eo_utils.probe_mailbox_access(session, "tok", ["user 1", "u2"])
    self.assertEqual(outcome, eo_utils.MAILBOX_ACCESS_OK)
    session.get.assert_called_once()
    url = session.get.call_args.args[0]
    self.assertEqual(
        url,
        f"{eo_utils.GRAPH_BASE_URL}/users/user%201/mailFolders/inbox?$select=id",
    )
    self.assertEqual(
        session.get.call_args.kwargs["headers"], {"Authorization": "Bearer tok"}
    )
    self.assertIsNotNone(session.get.call_args.kwargs["timeout"])

  def test_refused_mailbox_gives_forbidden(self):
    self.assertEqual(
        eo_utils.probe_mailbox_access(_session(403), "tok", ["u1"]),
        eo_utils.MAILBOX_ACCESS_FORBIDDEN,
    )

  def test_users_without_a_mailbox_are_skipped(self):
    session = _session(404, 404, 200)
    self.assertEqual(
        eo_utils.probe_mailbox_access(session, "tok", ["u1", "u2", "u3", "u4"]),
        eo_utils.MAILBOX_ACCESS_OK,
    )
    self.assertEqual(session.get.call_count, 3)

  def test_three_users_without_a_mailbox_give_unknown(self):
    session = _session(404, 404, 404)
    self.assertEqual(
        eo_utils.probe_mailbox_access(session, "tok", ["u1", "u2", "u3", "u4"]),
        eo_utils.MAILBOX_ACCESS_UNKNOWN,
    )
    self.assertEqual(session.get.call_count, 3)

  def test_refused_mailbox_followed_by_a_readable_one_gives_ok(self):
    session = _session(403, 200)
    self.assertEqual(
        eo_utils.probe_mailbox_access(session, "tok", ["u1", "u2", "u3"]),
        eo_utils.MAILBOX_ACCESS_OK,
    )

  def test_refused_mailboxes_give_forbidden_after_three_users(self):
    session = _session(403, 404, 403)
    self.assertEqual(
        eo_utils.probe_mailbox_access(session, "tok", ["u1", "u2", "u3", "u4"]),
        eo_utils.MAILBOX_ACCESS_FORBIDDEN,
    )
    self.assertEqual(session.get.call_count, 3)

  def test_other_answers_and_network_errors_give_unknown(self):
    for status_code in (401, 429, 500, 503):
      with self.subTest(status_code=status_code):
        session = _session(status_code)
        self.assertEqual(
            eo_utils.probe_mailbox_access(session, "tok", ["u1", "u2"]),
            eo_utils.MAILBOX_ACCESS_UNKNOWN,
        )
        session.get.assert_called_once()
    session = mock.Mock()
    session.get.side_effect = ConnectionError("offline")
    self.assertEqual(
        eo_utils.probe_mailbox_access(session, "tok", ["u1"]),
        eo_utils.MAILBOX_ACCESS_UNKNOWN,
    )

  def test_missing_user_ids_are_skipped_without_a_request(self):
    session = _session()
    self.assertEqual(
        eo_utils.probe_mailbox_access(session, "tok", [None, ""]),
        eo_utils.MAILBOX_ACCESS_UNKNOWN,
    )
    session.get.assert_not_called()


if __name__ == "__main__":
  unittest.main()
