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

"""Tests for cloud-aware Graph URL resolution in Chat/Teams modules.

Run with:
  python3 -m unittest tests.chat.cloud_urls_test -v
"""

import asyncio
import os
import threading
import time
import unittest
from unittest import mock

from chat import chat_service
from chat import scanner as chat_scanner
from ui import chats_ui
from util.cloud_environment import CLOUD_ENVIRONMENT_ENV_VAR
from util.cloud_environment import CloudEnvironment


def _make_token_manager(session=None):
  tm = mock.Mock()
  tm.get_valid_token_slot.return_value = {
      "token": "fake-token",
      "expires_at": time.time() + 3600,
  }
  tm.get_session.return_value = session or mock.Mock()
  return tm


def _make_scanner():
  db = mock.Mock()
  db.get_processed_chat.return_value = None
  db.get_processed_channel.return_value = None
  db.get_processed_user.return_value = None
  db.get_processed_team.return_value = None
  db.get_roster_teams.return_value = None
  db.get_discovered_chat_count.return_value = 0
  client = mock.Mock()
  metrics = mock.Mock()
  return (
      chat_scanner.MigrationScanner(
          db=db,
          client=client,
          metrics=metrics,
          stop_event=threading.Event(),
      ),
      client,
  )


class ChatCloudUrlsTest(unittest.TestCase):
  """Verifies Commercial vs. GCC High Graph URLs across Chat modules."""

  def test_teams_d180_reports_use_beta_in_gcc_high_and_v1_in_commercial(self):
    cases = [
        (CloudEnvironment.COMMERCIAL.value, "https://graph.microsoft.com/v1.0"),
        (CloudEnvironment.GCC_HIGH.value, "https://graph.microsoft.us/beta"),
    ]
    for cloud_val, expected_prefix in cases:
      with self.subTest(cloud=cloud_val):
        scanner, client = _make_scanner()
        tm = _make_token_manager()

        user_resp = mock.Mock(
            status_code=200,
            text="User Principal Name,Private Chat Message Count\na@b.gov,7\n",
        )
        team_resp = mock.Mock(
            status_code=200,
            text="Team Id,Active Channels,Channel Messages\nt1,2,10\n",
        )
        client.get_with_retry.side_effect = [user_resp, team_resp]

        with mock.patch.dict(
            os.environ, {CLOUD_ENVIRONMENT_ENV_VAR: cloud_val}, clear=True
        ):
          user_stats = scanner.fetch_report_user_detail(tm)
          team_stats = scanner.fetch_report_team_activity(tm)

        self.assertEqual(user_stats, {"total_users": 1, "total_chats": 7})
        self.assertEqual(
            team_stats,
            {"teams": 1, "channels": 2, "messages": 10, "ids": ["t1"]},
        )
        called_urls = [
            call.args[1] for call in client.get_with_retry.call_args_list
        ]
        self.assertEqual(
            called_urls,
            [
                f"{expected_prefix}/reports/getTeamsUserActivityUserDetail(period='D180')",
                f"{expected_prefix}/reports/getTeamsTeamActivityDetail(period='D180')",
            ],
        )

  def test_count_chat_messages_uses_gcc_high_graph_url(self):
    scanner, client = _make_scanner()
    tm = _make_token_manager()
    resp = mock.Mock()
    resp.json.return_value = {"value": [{"id": "m1"}, {"id": "m2"}]}
    client.get_with_retry.return_value = resp

    with mock.patch.dict(
        os.environ,
        {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
        clear=True,
    ):
      count = scanner.count_chat_messages(tm, "chat-1")

    self.assertEqual(count, 2)
    self.assertEqual(
        client.get_with_retry.call_args.args[1],
        "https://graph.microsoft.us/v1.0/chats/chat-1/messages?$top=50",
    )

  def test_count_channel_messages_async_uses_gcc_high_graph_url(self):
    scanner, client = _make_scanner()
    tm = _make_token_manager()
    client.get_with_retry_async = mock.AsyncMock(
        return_value=({"value": [{"id": "m1"}, {"id": "m2"}]}, 200)
    )

    with mock.patch.dict(
        os.environ,
        {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
        clear=True,
    ):
      result = asyncio.run(
          scanner.count_channel_messages_async(
              tm,
              mock.Mock(),
              "team-1",
              "chan-1",
              {"token": "fake-token"},
          )
      )

    self.assertEqual(result, (2, 1, 3))
    self.assertEqual(
        client.get_with_retry_async.call_args.args[1],
        "https://graph.microsoft.us/v1.0/teams/team-1/channels/chan-1/messages?$top=50",
    )

  def test_scanner_batch_and_discovery_endpoints_use_gcc_high_graph_url(self):
    scanner, client = _make_scanner()
    tm = _make_token_manager()

    client.execute_batch_request.side_effect = [
        # Page 1 of user chats with GCC High @odata.nextLink.
        {
            "0": {
                "status": 200,
                "body": {
                    "value": [{"id": "c1"}],
                    "@odata.nextLink": (
                        "https://graph.microsoft.us/v1.0/users/u1/chats"
                        "?$select=id&$top=50&$skiptoken=abc"
                    ),
                },
            }
        },
        # Page 2 of user chats.
        {"0": {"status": 200, "body": {"value": [{"id": "c2"}]}}},
        # Joined teams batch.
        {
            "0": {
                "status": 200,
                "body": {"value": [{"id": "t1", "displayName": "Team 1"}]},
            }
        },
        # Team channels batch.
        {"0_ch": {"status": 200, "body": {"value": [{"id": "ch1"}]}}},
        # Team details batch.
        {
            "0_ch": {"status": 200, "body": {"value": [{"id": "ch1"}]}},
            "0_mem": {"status": 200, "body": {"value": [{"id": "mem1"}]}},
        },
    ]

    users_resp = mock.Mock(status_code=200)
    users_resp.json.return_value = {"value": [{"id": "u1"}]}
    teams_resp = mock.Mock(status_code=200)
    teams_resp.json.return_value = {"value": [{"id": "t1"}]}
    client.get_with_retry.side_effect = [users_resp, teams_resp]

    with mock.patch.dict(
        os.environ,
        {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
        clear=True,
    ):
      chats = scanner.fetch_user_chat_counts_batch(tm, [{"id": "u1"}])
      joined = scanner.fetch_users_joined_teams_batch(tm, [{"id": "u1"}])
      channels = scanner.fetch_all_channels_for_teams_batch(tm, ["t1"])
      details = scanner.fetch_team_details_batch(tm, ["t1"])
      users = scanner.fetch_all_users_graph(tm)
      teams = scanner.fetch_all_teams_graph(tm)

    self.assertEqual(chats, {"u1": ["c1", "c2"]})
    self.assertEqual(joined, {"t1": "Team 1"})
    self.assertIn("t1", channels)
    self.assertIn("t1", details)
    self.assertEqual(users, [{"id": "u1"}])
    self.assertEqual(teams, [{"id": "t1"}])

    batch_urls = [
        call.args[1] for call in client.execute_batch_request.call_args_list
    ]
    self.assertEqual(batch_urls, ["https://graph.microsoft.us/v1.0/$batch"] * 5)
    # Confirm page 2 converted the GCC High nextLink into a relative batch URL.
    page2_requests = client.execute_batch_request.call_args_list[1].args[4]
    self.assertEqual(
        page2_requests[0]["url"],
        "/users/u1/chats?$select=id&$top=50&$skiptoken=abc",
    )

    discovery_urls = [
        call.args[1] for call in client.get_with_retry.call_args_list
    ]
    self.assertTrue(
        discovery_urls[0].startswith("https://graph.microsoft.us/v1.0/users?")
    )
    self.assertTrue(
        discovery_urls[1].startswith("https://graph.microsoft.us/v1.0/groups?")
    )

  def test_chat_service_process_single_chat_uses_gcc_high_graph_url(self):
    client = mock.Mock()
    members_resp = mock.Mock()
    members_resp.json.return_value = {"value": [{"id": "m1"}, {"id": "m2"}]}
    client.get_with_retry.return_value = members_resp

    service = chat_service.ChatScannerService(
        db=mock.Mock(),
        client=client,
        metrics=mock.Mock(),
        audit_logger=mock.Mock(),
        stop_event=threading.Event(),
        log_func=lambda _: None,
        ui_callback=mock.Mock(),
    )
    scanner = mock.Mock()
    scanner.count_chat_messages.return_value = 5

    with (
        mock.patch.dict(
            os.environ,
            {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
            clear=True,
        ),
        mock.patch.object(chat_service.time, "sleep"),
    ):
      ok, msg_count, member_count = service._process_single_chat(
          "chat-42",
          mock.Mock(),
          scanner,
          {"token": "fake-token"},
          mock.Mock(),
      )

    self.assertEqual((ok, msg_count, member_count), (True, 5, 2))
    self.assertEqual(
        client.get_with_retry.call_args.args[1],
        "https://graph.microsoft.us/v1.0/chats/chat-42/members",
    )

  def test_chats_ui_user_discovery_and_csv_resolution_use_gcc_high_url(self):
    tool = chats_ui.ChatMigrationEstimatorTool.__new__(
        chats_ui.ChatMigrationEstimatorTool
    )
    tool.stop_scan_event = threading.Event()
    tool.ui_update = mock.Mock()

    session = mock.Mock()
    resp = mock.Mock(status_code=200)
    resp.json.return_value = {
        "value": [{"id": "u1", "userPrincipalName": "alice@contoso.us"}]
    }
    session.get.return_value = resp
    tm = _make_token_manager(session=session)

    with mock.patch.dict(
        os.environ,
        {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
        clear=True,
    ):
      all_users = tool._get_all_users_graph(tm)
      csv_users = tool._resolve_from_csv(tm, ["alice@contoso.us"])

    self.assertEqual(len(all_users), 1)
    self.assertEqual(len(csv_users), 1)
    called_urls = [call.args[0] for call in session.get.call_args_list]
    self.assertTrue(
        called_urls[0].startswith("https://graph.microsoft.us/v1.0/users?")
    )
    self.assertEqual(
        called_urls[1],
        "https://graph.microsoft.us/v1.0/users?"
        "$filter=userPrincipalName eq 'alice@contoso.us'"
        "&$select=id,userPrincipalName",
    )


if __name__ == "__main__":
  unittest.main()
