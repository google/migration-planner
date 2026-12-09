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

"""Tests for MigrationScanner in v2."""

import asyncio
from unittest import mock
import unittest
from chat.scanner import MigrationScanner
from util.auth_manager import TokenManager
from util.batch_client import GraphBatchClient
from util.state_registry import MetricsRegistry


class TestMigrationScanner(unittest.TestCase):

  def setUp(self):
    self.client = mock.Mock(spec=GraphBatchClient)
    self.metrics = mock.Mock(spec=MetricsRegistry)
    self.token_manager = mock.Mock(spec=TokenManager)

    self.scanner = MigrationScanner(
        client=self.client, metrics=self.metrics
    )

    self.token_data = {"token": "fake_token"}
    self.token_manager.get_valid_token_slot.return_value = self.token_data
    self.session = mock.Mock()
    self.token_manager.get_session.return_value = self.session

  def test_count_channel_messages_async_density_fail_cap(self):
    """Verify that count is capped at 10k when density estimation fails."""

    async def _run():
      call_count = 0

      async def mock_get(*args, **kwargs):
        nonlocal call_count
        call_count += 1
        if call_count < 20:
          return {"value": [{"id": "1"}], "@odata.nextLink": "http://dummy?$top=50"}, 200
        return {"value": [{"id": "1"}]}, 200

      self.client.get_with_retry_async.side_effect = mock_get
      self.scanner._jump_scan = mock.AsyncMock(return_value=(10000, None))

      root_count, reply_count, total = (
          await self.scanner.count_channel_messages_async(
              self.token_manager,
              self.session,
              "team_id",
              "channel_id",
              self.token_data,
          )
      )

      self.assertEqual(root_count, 10000)
      self.assertEqual(reply_count, 5000)
      self.assertEqual(total, 15000)

    asyncio.run(_run())

  def test_count_channel_messages_async_density_success(self):
    """Verify that count is estimated when density estimation succeeds."""

    async def _run():
      self.scanner._jump_scan = mock.AsyncMock(return_value=(10000, None))

      call_count = 0

      async def mock_get(*args, **kwargs):
        nonlocal call_count
        url = args[1]
        if "$top=50" in url:
          call_count += 1
          if call_count < 20:
            return {"value": [{"id": "1"}], "@odata.nextLink": "http://dummy?$top=50"}, 200
          return {"value": [{"id": "1"}]}, 200
        elif "messages?$top=1" in url and "$skip=" not in url:
          return {"value": [{"createdDateTime": "2026-05-07T08:00:00Z"}]}, 200
        elif "$skip=10000" in url:
          return {"value": [{"createdDateTime": "2026-05-07T07:00:00Z"}]}, 200
        elif "/channels/channel_id" in url and "/messages" not in url:
          return {"createdDateTime": "2026-05-07T06:00:00Z"}, 200
        return {"value": []}, 200

      self.client.get_with_retry_async.side_effect = mock_get

      root_count, reply_count, total = (
          await self.scanner.count_channel_messages_async(
              self.token_manager,
              self.session,
              "team_id",
              "channel_id",
              self.token_data,
          )
      )

      self.assertEqual(root_count, 20000)
      self.assertEqual(reply_count, 10000)
      self.assertEqual(total, 30000)

    asyncio.run(_run())

  def test_count_channel_messages_async_binary_search(self):
    """Verify that binary search is used when count < 10k."""

    async def _run():
      self.scanner._jump_scan = mock.AsyncMock(return_value=(4000, 8000))
      self.scanner._binary_search = mock.AsyncMock(return_value=5000)

      call_count = 0

      async def mock_get(*args, **kwargs):
        nonlocal call_count
        url = args[1]
        if "$top=50" in url:
          call_count += 1
          if call_count < 20:
            return {"value": [{"id": "1"}], "@odata.nextLink": "http://dummy?$top=50"}, 200
          return {"value": [{"id": "1"}]}, 200
        return {"value": []}, 200

      self.client.get_with_retry_async.side_effect = mock_get

      root_count, reply_count, total = (
          await self.scanner.count_channel_messages_async(
              self.token_manager,
              self.session,
              "team_id",
              "channel_id",
              self.token_data,
          )
      )

      self.assertEqual(root_count, 5000)
      self.assertEqual(reply_count, 2500)
      self.assertEqual(total, 7500)

    asyncio.run(_run())

  def test_fetch_users_joined_teams_batch(self):
    """Verify fetch_users_joined_teams_batch successfully resolves joined teams."""
    users = [{"id": "user1"}, {"id": "user2"}]
    
    def mock_batch(*args, **kwargs):
      requests = args[4]
      self.assertEqual(len(requests), 2)
      self.assertEqual(requests[0]["url"], "/users/user1/joinedTeams?$select=id,displayName")
      self.assertEqual(requests[1]["url"], "/users/user2/joinedTeams?$select=id,displayName")
      return {
          "0": {"status": 200, "body": {"value": [{"id": "teamA", "displayName": "Team A"}]}},
          "1": {"status": 200, "body": {"value": [{"id": "teamB", "displayName": "Team B"}]}}
      }

    self.client.execute_batch_request.side_effect = mock_batch
    self.scanner.chat_batch_limiter = mock.Mock()
    
    unique_teams = self.scanner.fetch_users_joined_teams_batch(
        self.token_manager, users
    )
    
    self.assertEqual(unique_teams, {"teamA": "Team A", "teamB": "Team B"})

  def test_fetch_user_chat_counts_batch_with_pagination(self):
    """Verify fetch_user_chat_counts_batch handles pagination via nextLink correctly."""
    users = [{"id": "user1"}, {"id": "user2"}]
    self.scanner.chat_batch_limiter = mock.Mock()

    call_count = 0

    def mock_batch(*args, **kwargs):
      nonlocal call_count
      call_count += 1
      requests_payload = args[4]

      if call_count == 1:
        self.assertEqual(len(requests_payload), 2)
        self.assertEqual(requests_payload[0]["url"], "/users/user1/chats?$select=id&$top=50")
        self.assertEqual(requests_payload[1]["url"], "/users/user2/chats?$select=id&$top=50")
        return {
            "0": {
                "status": 200,
                "body": {
                    "value": [{"id": "chat1"}, {"id": "chat2"}],
                    "@odata.nextLink": "https://graph.microsoft.com/v1.0/users/user1/chats?$select=id&$top=50&$skip=50"
                }
            },
            "1": {
                "status": 200,
                "body": {
                    "value": [{"id": "chat3"}]
                }
            }
        }
      elif call_count == 2:
        self.assertEqual(len(requests_payload), 1)
        self.assertEqual(requests_payload[0]["url"], "/users/user1/chats?$select=id&$top=50&$skip=50")
        return {
            "0": {
                "status": 200,
                "body": {
                    "value": [{"id": "chat4"}]
                }
            }
        }
      return {}

    self.client.execute_batch_request.side_effect = mock_batch

    counts, discovered = self.scanner.fetch_user_chat_counts_batch(
        self.token_manager, users
    )

    self.assertEqual(call_count, 2)
    self.assertEqual(counts["user1"], 3)
    self.assertEqual(counts["user2"], 1)
    self.assertEqual(discovered, {"chat1", "chat2", "chat3", "chat4"})

  def test_fetch_user_chat_counts_batch_deduplicates_across_pages(self):
    """Verify chats shifting across @odata.nextLink pages are only counted once."""
    users = [{"id": "user1"}]
    self.scanner.chat_batch_limiter = mock.Mock()
    call_count = 0

    def mock_batch(*args, **kwargs):
      nonlocal call_count
      call_count += 1
      if call_count == 1:
        return {
            "0": {
                "status": 200,
                "body": {
                    "value": [{"id": "chat1"}, {"id": "chat2"}],
                    "@odata.nextLink": "https://graph.microsoft.com/v1.0/users/user1/chats?$skip=50",
                },
            }
        }
      return {
          "0": {
              "status": 200,
              "body": {"value": [{"id": "chat2"}, {"id": "chat3"}]},
          }
      }

    self.client.execute_batch_request.side_effect = mock_batch
    counts, discovered = self.scanner.fetch_user_chat_counts_batch(
        self.token_manager, users
    )

    self.assertEqual(counts["user1"], 3)
    self.assertEqual(discovered, {"chat1", "chat2", "chat3"})

  def test_fetch_user_chat_counts_batch_includes_meeting_chats(self):
    """Verify fetch_user_chat_counts_batch includes meeting chats."""
    users = [{"id": "user1"}]
    self.scanner.chat_batch_limiter = mock.Mock()

    def mock_batch(*args, **kwargs):
      return {
          "0": {
              "status": 200,
              "body": {
                  "value": [
                      {"id": "chat1"},
                      {"id": "19:meeting_A@thread.v2"},
                      {"id": "chat2"}
                  ]
              }
          }
      }

    self.client.execute_batch_request.side_effect = mock_batch

    counts, discovered = self.scanner.fetch_user_chat_counts_batch(
        self.token_manager, users
    )

    self.assertEqual(counts["user1"], 3)
    self.assertEqual(discovered, {"chat1", "19:meeting_A@thread.v2", "chat2"})

  def test_fetch_user_chat_counts_batch_deduplicates_across_users(self):
    """Verify fetch_user_chat_counts_batch deduplicates shared chats across users."""
    users = [{"id": "user1"}, {"id": "user2"}]
    self.scanner.chat_batch_limiter = mock.Mock()

    def mock_batch(*args, **kwargs):
      return {
          "0": {
              "status": 200,
              "body": {
                  "value": [{"id": "chat1"}, {"id": "chat_shared"}, {"id": "19:meeting_shared"}]
              },
          },
          "1": {
              "status": 200,
              "body": {
                  "value": [{"id": "chat_shared"}, {"id": "19:meeting_shared"}, {"id": "chat2"}]
              },
          },
      }

    self.client.execute_batch_request.side_effect = mock_batch
    counts, discovered = self.scanner.fetch_user_chat_counts_batch(
        self.token_manager, users
    )

    self.assertEqual(counts["user1"], 3)
    self.assertEqual(counts["user2"], 1)
    self.assertEqual(
        discovered, {"chat1", "chat_shared", "19:meeting_shared", "chat2"}
    )

  def test_fetch_user_chat_counts_batch_reports_cumulative_unique_chats(self):
    """Verify ui_callback receives accurate unique chat counts in memory."""
    users = [{"id": "user1"}, {"id": "user2"}]
    self.scanner.chat_batch_limiter = mock.Mock()
    ui_callback = mock.Mock()

    self.client.execute_batch_request.return_value = {
        "0": {
            "status": 200,
            "body": {"value": [{"id": "chat1"}, {"id": "chat_shared"}]},
        },
        "1": {
            "status": 200,
            "body": {"value": [{"id": "chat_shared"}, {"id": "chat2"}]},
        },
    }

    self.scanner.fetch_user_chat_counts_batch(
        self.token_manager, users, ui_callback=ui_callback
    )

    ui_callback.assert_called_once()
    _, kwargs = ui_callback.call_args
    self.assertEqual(kwargs["processed"], 2)
    self.assertEqual(kwargs["cumulative"], 3)

  def test_count_chat_messages_scans_live_and_skips_meeting_chats(self):
    """Verify count_chat_messages skips meeting chats and paginates live."""
    self.assertEqual(
        self.scanner.count_chat_messages(
            self.token_manager, "19:meeting_abc@thread.v2"
        ),
        0,
    )
    self.client.get_with_retry.assert_not_called()

    page1 = mock.Mock()
    page1.json.return_value = {
        "value": [{"id": "m1"}, {"id": "m2"}],
        "@odata.nextLink": "https://graph.microsoft.com/v1.0/chats/c1/messages?next",
    }
    page2 = mock.Mock()
    page2.json.return_value = {"value": [{"id": "m3"}]}
    self.client.get_with_retry.side_effect = [page1, page2]

    count = self.scanner.count_chat_messages(self.token_manager, "c1")
    self.assertEqual(count, 3)
    self.assertEqual(self.client.get_with_retry.call_count, 2)

  def test_fetch_all_teams_graph_fetches_live_each_call(self):
    """Verify fetch_all_teams_graph queries Graph fresh on every call."""
    resp1 = mock.Mock(status_code=200)
    resp1.json.return_value = {"value": [{"id": "t1", "displayName": "Team 1"}]}
    resp2 = mock.Mock(status_code=200)
    resp2.json.return_value = {"value": [{"id": "t2", "displayName": "Team 2"}]}
    self.client.get_with_retry.side_effect = [resp1, resp2]

    teams_first = self.scanner.fetch_all_teams_graph(self.token_manager)
    teams_second = self.scanner.fetch_all_teams_graph(self.token_manager)

    self.assertEqual(teams_first, [{"id": "t1", "displayName": "Team 1"}])
    self.assertEqual(teams_second, [{"id": "t2", "displayName": "Team 2"}])
    self.assertEqual(self.client.get_with_retry.call_count, 2)

  def test_fetch_all_users_graph_filters_non_user_mailboxes(self):
    """Verify fetch_all_users_graph filters out non-user mailboxes and guests."""
    mock_response = mock.Mock()
    mock_response.status_code = 200
    mock_response.json.return_value = {
        "value": [
            {"id": "user1", "userPrincipalName": "user1@example.com"},
            {"id": "user2", "userPrincipalName": "user2@example.com"},
        ]
    }
    self.client.get_with_retry.return_value = mock_response

    users = self.scanner.fetch_all_users_graph(self.token_manager)

    self.assertEqual(len(users), 2)
    self.client.get_with_retry.assert_called_once()
    call_args = self.client.get_with_retry.call_args
    called_url = call_args[0][1]
    called_headers = call_args[0][2]
    self.assertIn(
        "userType eq 'Member' and assignedPlans/any(c:c/service eq 'TeamspaceAPI' and c/capabilityStatus eq 'Enabled')",
        called_url,
    )
    self.assertIn("$count=true", called_url)
    self.assertEqual(called_headers.get("ConsistencyLevel"), "eventual")




from chat.chat_service import ChatScannerService
import pandas as pd

class TestChatScannerService(unittest.TestCase):

  def setUp(self):
    self.client = mock.Mock(spec=GraphBatchClient)
    self.metrics = mock.Mock(spec=MetricsRegistry)
    self.audit_logger = mock.Mock()
    self.stop_event = mock.Mock()
    self.stop_event.is_set.return_value = False
    self.log_func = mock.Mock()
    self.ui_callback = mock.Mock()

    self.service = ChatScannerService(
        client=self.client,
        metrics=self.metrics,
        audit_logger=self.audit_logger,
        stop_event=self.stop_event,
        log_func=self.log_func,
        ui_callback=self.ui_callback,
    )

    self.token_manager = mock.Mock(spec=TokenManager)
    self.token_data = {"token": "fake_token"}
    self.token_manager.get_valid_token_slot.return_value = self.token_data
    self.session = mock.Mock()
    self.token_manager.get_session.return_value = self.session

  @mock.patch('pandas.read_csv')
  @mock.patch('os.path.exists')
  def test_execute_scan_heuristics_with_csv(self, mock_exists, mock_read_csv):
    """Verify heuristics mode uses CSV baseline."""
    mock_exists.return_value = True
    
    real_df = pd.DataFrame({
        "Email or Team ID": ["user1@test.com", "user2@test.com", "team1", "team2"],
        "Type": ["User", "User", "Team", "Team"]
    })
    mock_read_csv.return_value = real_df

    config = mock.Mock()
    config.mode = "heuristics"
    config.user_source = "csv"
    config.csv_path = "fake.csv"
    config.tenant_id = "tenant_id"
    config.percent = 10.0
    config.sample_percentage = 10.0

    scanner_mock = mock.Mock()
    scanner_mock.fetch_report_user_detail.return_value = {"total_users": 100, "total_chats": 1000}
    scanner_mock.fetch_report_team_activity.return_value = {"teams": 10, "channels": 50, "messages": 5000}
    
    with mock.patch('chat.chat_service.MigrationScanner') as mock_scanner_class:
        mock_scanner_class.return_value = scanner_mock
        
        result = self.service.execute_scan(config, self.token_manager, 10)
        
        self.assertEqual(result["total_users"], 2)
        self.assertEqual(result["total_teams"], 2)
        self.assertEqual(result["private_chats"], 100) # 2 * 150 / 3
        self.assertEqual(result["channels"], 7) # 2 * 3.5

  @mock.patch('pandas.read_csv')
  @mock.patch('os.path.exists')
  def test_execute_scan_sampling_with_csv(self, mock_exists, mock_read_csv):
    """Verify sampling mode uses CSV entities."""
    mock_exists.return_value = True
    
    real_df = pd.DataFrame({
        "Email or Team ID": ["user1@test.com", "user2@test.com", "team1", "team2"],
        "Type": ["User", "User", "Team", "Team"]
    })
    mock_read_csv.return_value = real_df

    config = mock.Mock()
    config.mode = "sampling"
    config.user_source = "csv"
    config.csv_path = "fake.csv"
    config.tenant_id = "tenant_id"
    config.percent = 100.0
    config.sample_percentage = 100.0

    scanner_mock = mock.Mock()
    scanner_mock.fetch_user_chat_counts_batch.return_value = (
        {"user1@test.com": 1, "user2@test.com": 1},
        {"chat1", "chat2"},
    )
    scanner_mock.fetch_all_channels_for_teams_batch.return_value = {"team1": {"channels": 2, "all_channel_ids": ["ch1", "ch2"]}, "team2": {"channels": 1, "all_channel_ids": ["ch3"]}}
    scanner_mock.fetch_team_details_batch.return_value = {"team1": {"members": 5}, "team2": {"members": 3}}

    with mock.patch('chat.chat_service.MigrationScanner') as mock_scanner_class:
        mock_scanner_class.return_value = scanner_mock
        
        self.service._scan_sampled_chats = mock.Mock(return_value=(10, 20, 2))
        
        async def mock_async_scan(*args, **kwargs):
            return 100, 2
            
        self.service._scan_sampled_channels_async = mock_async_scan
        
        result = self.service.execute_scan(config, self.token_manager, 10)
        
        self.assertEqual(result["total_users"], 2)
        self.assertEqual(result["total_teams"], 2)
        self.assertEqual(result["channels"], 3)
        self.assertIn("u_map", result)
        self.assertEqual(len(result["u_map"]), 2)
        self.assertEqual(result["u_map"]["user1@test.com"]["chats"], 1)
        # Average messages = 10 / 2 = 5 per chat, so 1 chat * 5 = 5
        self.assertEqual(result["u_map"]["user1@test.com"]["messages"], 5)
        # Average memberships = 20 / 2 = 10 per chat, so 1 chat * 10 = 10
        self.assertEqual(result["u_map"]["user1@test.com"]["memberships"], 10)

  @mock.patch('pandas.read_csv')
  @mock.patch('os.path.exists')
  def test_execute_scan_sampling_with_overlapping_chats(self, mock_exists, mock_read_csv):
    """Verify sampling mode deduplicates overlapping chats across users."""
    mock_exists.return_value = True
    
    real_df = pd.DataFrame({
        "Email or Team ID": ["user1@test.com", "user2@test.com"],
        "Type": ["User", "User"]
    })
    mock_read_csv.return_value = real_df

    config = mock.Mock()
    config.mode = "sampling"
    config.user_source = "csv"
    config.csv_path = "fake.csv"
    config.tenant_id = "tenant_id"
    config.percent = 100.0
    config.sample_percentage = 100.0

    scanner_mock = mock.Mock()
    # Both users share 'chat_shared', user1 claims both and user2 claims 0
    scanner_mock.fetch_user_chat_counts_batch.return_value = (
        {"user1@test.com": 2, "user2@test.com": 0},
        {"chat1", "chat_shared"},
    )
    scanner_mock.fetch_all_channels_for_teams_batch.return_value = {}
    scanner_mock.fetch_team_details_batch.return_value = {}
    scanner_mock.fetch_users_joined_teams_batch.return_value = {}

    with mock.patch('chat.chat_service.MigrationScanner') as mock_scanner_class:
        mock_scanner_class.return_value = scanner_mock
        
        # We sample 100%, so both unique chats (chat1 and chat_shared) are scanned.
        # Suppose scan of those 2 unique chats returns 10 messages and 6 memberships in total.
        self.service._scan_sampled_chats = mock.Mock(return_value=(10, 6, 2))
        
        async def mock_async_scan(*args, **kwargs):
            return 0, 0
            
        self.service._scan_sampled_channels_async = mock_async_scan
        
        result = self.service.execute_scan(config, self.token_manager, 10)
        
        self.assertEqual(result["total_users"], 2)
        # Unique chats: 'chat1', 'chat_shared' -> total 2 unique chats
        self.assertEqual(result["private_chats"], 2)
        
        # Average messages per chat = 10 / 2 = 5
        # Average memberships per chat = 6 / 2 = 3
        # user1 claims both 'chat1' and 'chat_shared' -> 2 chats, messages = 10, memberships = 6
        self.assertEqual(result["u_map"]["user1@test.com"]["chats"], 2)
        self.assertEqual(result["u_map"]["user1@test.com"]["messages"], 10)
        self.assertEqual(result["u_map"]["user1@test.com"]["memberships"], 6)
        
        # user2's 'chat_shared' was already claimed by user1 -> 0 additional unique chats
        self.assertEqual(result["u_map"]["user2@test.com"]["chats"], 0)
        self.assertEqual(result["u_map"]["user2@test.com"]["messages"], 0)
        self.assertEqual(result["u_map"]["user2@test.com"]["memberships"], 0)

  def test_execute_scan_sampling_resolves_guid_key_in_u_map(self):
    """Verify tenant scan resolves chat_counts keyed by GUID when u_map keys by userPrincipalName."""
    config = mock.Mock()
    config.mode = "sampling"
    config.user_source = "tenant"
    config.csv_path = None
    config.tenant_id = "tenant_id"
    config.percent = 100.0
    config.sample_percentage = 100.0

    scanner_mock = mock.Mock()
    scanner_mock.fetch_all_users_graph.return_value = [
        {"id": "guid_1", "userPrincipalName": "u1@test.com"},
        {"id": "guid_2", "userPrincipalName": "u2@test.com"},
    ]
    scanner_mock.fetch_all_teams_graph.return_value = []
    scanner_mock.fetch_user_chat_counts_batch.return_value = (
        {"guid_1": 3, "guid_2": 1},
        {"c1", "c2", "c3", "c4"},
    )
    scanner_mock.fetch_all_channels_for_teams_batch.return_value = {}
    scanner_mock.fetch_team_details_batch.return_value = {}

    with mock.patch('chat.chat_service.MigrationScanner') as mock_scanner_class:
      mock_scanner_class.return_value = scanner_mock
      self.service._scan_sampled_chats = mock.Mock(return_value=(40, 8, 4))
      self.service._scan_sampled_channels_async = mock.AsyncMock(return_value=(0, 0))

      result = self.service.execute_scan(config, self.token_manager, 10)

      self.assertEqual(result["u_map"]["u1@test.com"]["chats"], 3)
      self.assertEqual(result["u_map"]["u1@test.com"]["messages"], 30)
      self.assertEqual(result["u_map"]["u2@test.com"]["chats"], 1)
      self.assertEqual(result["u_map"]["u2@test.com"]["messages"], 10)

  @mock.patch('pandas.read_csv')
  @mock.patch('os.path.exists')
  def test_execute_scan_sampling_with_only_teams_csv(self, mock_exists, mock_read_csv):
    """Verify sampling mode works with only teams in CSV."""
    mock_exists.return_value = True
    
    real_df = pd.DataFrame({
        "Email or Team ID": ["team1", "team2"],
        "Type": ["Team", "Team"]
    })
    mock_read_csv.return_value = real_df

    config = mock.Mock()
    config.mode = "sampling"
    config.user_source = "csv"
    config.csv_path = "fake.csv"
    config.tenant_id = "tenant_id"
    config.percent = 100.0
    config.sample_percentage = 100.0

    scanner_mock = mock.Mock()
    scanner_mock.fetch_all_channels_for_teams_batch.return_value = {"team1": {"channels": 2, "all_channel_ids": ["ch1", "ch2"]}, "team2": {"channels": 1, "all_channel_ids": ["ch3"]}}
    scanner_mock.fetch_team_details_batch.return_value = {"team1": {"members": 5}, "team2": {"members": 3}}

    with mock.patch('chat.chat_service.ChatScannerService._scan_sampled_channels_async') as mock_async_scan:
        mock_async_scan.return_value = (100, 2)
        
        with mock.patch('chat.chat_service.MigrationScanner') as mock_scanner_class:
            mock_scanner_class.return_value = scanner_mock
            
            result = self.service.execute_scan(config, self.token_manager, 10)
            
            self.assertEqual(result["total_users"], 0)
            self.assertEqual(result["total_teams"], 2)
            self.assertEqual(result["channels"], 3)
            self.assertEqual(result["private_chats"], 0)

  @mock.patch('pandas.read_csv')
  @mock.patch('os.path.exists')
  def test_execute_scan_sampling_with_only_users_csv(self, mock_exists, mock_read_csv):
    """Verify sampling mode resolves teams from users if no teams in CSV."""
    mock_exists.return_value = True
    
    real_df = pd.DataFrame({
        "Email or Team ID": ["user1@test.com", "user2@test.com"],
        "Type": ["User", "User"]
    })
    mock_read_csv.return_value = real_df

    config = mock.Mock()
    config.mode = "sampling"
    config.user_source = "csv"
    config.csv_path = "fake.csv"
    config.tenant_id = "tenant_id"
    config.percent = 100.0
    config.sample_percentage = 100.0

    scanner_mock = mock.Mock()
    scanner_mock.fetch_user_chat_counts_batch.return_value = (
        {"user1@test.com": 1, "user2@test.com": 1},
        {"chat1", "chat2"},
    )
    scanner_mock.fetch_users_joined_teams_batch.return_value = {"team_resolved_1": "Team Resolved 1"}
    scanner_mock.fetch_all_channels_for_teams_batch.return_value = {"team_resolved_1": {"channels": 2, "all_channel_ids": ["ch1", "ch2"]}}
    scanner_mock.fetch_team_details_batch.return_value = {"team_resolved_1": {"members": 5}}

    with mock.patch('chat.chat_service.MigrationScanner') as mock_scanner_class:
        mock_scanner_class.return_value = scanner_mock
        
        self.service._scan_sampled_chats = mock.Mock(return_value=(10, 20, 2))
        
        async def mock_async_scan(*args, **kwargs):
            return 100, 2
            
        self.service._scan_sampled_channels_async = mock_async_scan
        
        result = self.service.execute_scan(config, self.token_manager, 10)
        
        self.assertEqual(result["total_users"], 2)
        self.assertEqual(result["total_teams"], 1)
        self.assertEqual(result["channels"], 2)
        self.assertEqual(
            result["team_display_names"], {"team_resolved_1": "Team Resolved 1"}
        )
        scanner_mock.fetch_users_joined_teams_batch.assert_called_once()

  def test_execute_scan_sampling_zero_discovered_chats(self):
    """Verify sampling mode handles users with zero discovered chats cleanly."""
    config = mock.Mock()
    config.mode = "sampling"
    config.user_source = "tenant"
    config.csv_path = None
    config.tenant_id = "tenant_zero"
    config.percent = 10.0
    config.sample_percentage = 10.0

    scanner_mock = mock.Mock()
    scanner_mock.fetch_all_users_graph.return_value = [
        {"id": "guid_1", "userPrincipalName": "u1@test.com"},
    ]
    scanner_mock.fetch_all_teams_graph.return_value = []
    scanner_mock.fetch_user_chat_counts_batch.return_value = (
        {"guid_1": 0},
        set(),
    )
    scanner_mock.fetch_all_channels_for_teams_batch.return_value = {}
    scanner_mock.fetch_team_details_batch.return_value = {}

    with mock.patch('chat.chat_service.MigrationScanner') as mock_scanner_class:
      mock_scanner_class.return_value = scanner_mock
      self.service._scan_sampled_chats = mock.Mock(return_value=(0, 0, 0))
      self.service._scan_sampled_channels_async = mock.AsyncMock(return_value=(0, 0))

      result = self.service.execute_scan(config, self.token_manager, 10)

      self.assertEqual(result["total_users"], 1)
      self.assertEqual(result["private_chats"], 0)
      self.service._scan_sampled_chats.assert_called_once_with(
          self.token_manager, scanner_mock, [], 10
      )

  def test_execute_scan_sequential_tenants_do_not_mix_data(self):
    """Verify scanning two tenants sequentially produces isolated results and display names."""
    config_a = mock.Mock(
        mode="sampling",
        user_source="tenant",
        csv_path=None,
        tenant_id="tenant_a",
        percent=100.0,
        sample_percentage=100.0,
    )
    config_b = mock.Mock(
        mode="sampling",
        user_source="tenant",
        csv_path=None,
        tenant_id="tenant_b",
        percent=100.0,
        sample_percentage=100.0,
    )

    scanner_a = mock.Mock()
    scanner_a.fetch_all_users_graph.return_value = [
        {"id": "a_u1", "userPrincipalName": "a1@tenanta.com"}
    ]
    scanner_a.fetch_all_teams_graph.return_value = [
        {"id": "a_t1", "displayName": "Tenant A Team"}
    ]
    scanner_a.fetch_user_chat_counts_batch.return_value = (
        {"a_u1": 2},
        {"a_chat1", "a_chat2"},
    )
    scanner_a.fetch_all_channels_for_teams_batch.return_value = {
        "a_t1": {"channels": 1, "all_channel_ids": ["a_ch1"], "private_channels": 0}
    }
    scanner_a.fetch_team_details_batch.return_value = {"a_t1": {"members": 4}}

    scanner_b = mock.Mock()
    scanner_b.fetch_all_users_graph.return_value = [
        {"id": "b_u1", "userPrincipalName": "b1@tenantb.com"}
    ]
    scanner_b.fetch_all_teams_graph.return_value = [
        {"id": "b_t1", "displayName": "Tenant B Team"}
    ]
    scanner_b.fetch_user_chat_counts_batch.return_value = (
        {"b_u1": 1},
        {"b_chat1"},
    )
    scanner_b.fetch_all_channels_for_teams_batch.return_value = {
        "b_t1": {"channels": 2, "all_channel_ids": ["b_ch1", "b_ch2"], "private_channels": 1}
    }
    scanner_b.fetch_team_details_batch.return_value = {"b_t1": {"members": 7}}

    with mock.patch(
        'chat.chat_service.MigrationScanner', side_effect=[scanner_a, scanner_b]
    ):
      self.service._scan_sampled_chats = mock.Mock(
          side_effect=[(20, 4, 2), (5, 2, 1)]
      )
      self.service._scan_sampled_channels_async = mock.AsyncMock(
          side_effect=[(50, 1), (100, 2)]
      )

      result_a = self.service.execute_scan(config_a, self.token_manager, 10)
      result_b = self.service.execute_scan(config_b, self.token_manager, 10)

      self.assertEqual(result_a["private_chats"], 2)
      self.assertEqual(result_a["team_display_names"], {"a_t1": "Tenant A Team"})
      self.assertEqual(result_b["private_chats"], 1)
      self.assertEqual(result_b["total_teams"], 1)
      self.assertEqual(result_b["channels"], 2)
      self.assertEqual(result_b["team_display_names"], {"b_t1": "Tenant B Team"})
      self.assertNotIn("a_t1", result_b["t_map"])
      self.assertNotIn("a1@tenanta.com", result_b["u_map"])

  def test_scan_sampled_chats_bounded_futures(self):
    """Verify _scan_sampled_chats processes all chats with bounded in-flight futures."""
    scanner_mock = mock.Mock()
    chat_ids = [f"chat_{i}" for i in range(12)]
    self.service._process_single_chat = mock.Mock(
        side_effect=lambda cid, *args: (True, 10, 2)
    )

    msgs, members, successes = self.service._scan_sampled_chats(
        self.token_manager, scanner_mock, chat_ids, concurrency_val=2
    )

    self.assertEqual(msgs, 120)
    self.assertEqual(members, 24)
    self.assertEqual(successes, 12)
    self.assertEqual(self.ui_callback.call_count, 12)
    _, last_kwargs = self.ui_callback.call_args
    self.assertEqual(last_kwargs["processed"], 12)
    self.assertEqual(last_kwargs["cumulative"], 120)
    self.token_manager.return_token_slot.assert_called_once_with(
        self.token_data
    )

  def test_scan_sampled_chats_empty_pool(self):
    """Verify _scan_sampled_chats handles an empty chat pool cleanly."""
    scanner_mock = mock.Mock()
    msgs, members, successes = self.service._scan_sampled_chats(
        self.token_manager, scanner_mock, [], concurrency_val=4
    )
    self.assertEqual((msgs, members, successes), (0, 0, 0))
    self.token_manager.return_token_slot.assert_called_once_with(
        self.token_data
    )

  def test_process_single_chat_selects_member_ids_only(self):
    """Verify chat member queries request $select=id."""
    scanner_mock = mock.Mock()
    scanner_mock.count_chat_messages.return_value = 3
    members_resp = mock.Mock()
    members_resp.json.return_value = {"value": [{"id": "m1"}, {"id": "m2"}]}
    self.client.get_with_retry.return_value = members_resp

    ok, msg_count, member_count = self.service._process_single_chat(
        "chat_123", self.token_manager, scanner_mock, self.token_data, self.session
    )

    self.assertTrue(ok)
    self.assertEqual(msg_count, 3)
    self.assertEqual(member_count, 2)
    called_url = self.client.get_with_retry.call_args[0][1]
    self.assertTrue(called_url.endswith("/chats/chat_123/members?$select=id"))


class TestGraphSelectQueryParams(unittest.TestCase):
  """Verify Chat and Teams Graph endpoints specify explicit $select fields."""

  def setUp(self):
    self.client = mock.Mock(spec=GraphBatchClient)
    self.metrics = mock.Mock(spec=MetricsRegistry)
    self.scanner = MigrationScanner(client=self.client, metrics=self.metrics)
    self.token_manager = mock.Mock(spec=TokenManager)
    self.token_data = {"token": "fake_token"}
    self.token_manager.get_valid_token_slot.return_value = self.token_data
    self.session = mock.Mock()
    self.token_manager.get_session.return_value = self.session

  def test_count_chat_messages_uses_select_id(self):
    requested_urls = []

    def mock_get(*args, **kwargs):
      url = args[1]
      requested_urls.append(url)
      resp = mock.Mock()
      if len(requested_urls) <= 15:
        resp.json.return_value = {
            "value": [{"id": f"m{i}"} for i in range(50)],
            "@odata.nextLink": f"https://graph.microsoft.com/v1.0/chats/c1/messages?$top=50&$select=id&page={len(requested_urls)}",
        }
      elif "$skip=" in url:
        resp.json.return_value = {"value": []}
      else:
        resp.json.return_value = {"value": [{"id": "last"}]}
      return resp

    self.client.get_with_retry.side_effect = mock_get
    self.scanner.count_chat_messages(self.token_manager, "c1")

    self.assertIn("$select=id", requested_urls[0])
    skip_urls = [u for u in requested_urls if "$skip=" in u]
    self.assertTrue(skip_urls)
    for url in skip_urls:
      self.assertIn("$select=id", url)

  def test_count_channel_messages_async_uses_select_params(self):
    requested_urls = []

    async def _run():
      call_idx = 0

      async def mock_get(*args, **kwargs):
        nonlocal call_idx
        url = args[1]
        requested_urls.append(url)
        if "$top=50" in url:
          call_idx += 1
          if call_idx < 16:
            return {
                "value": [{"id": "1"}],
                "@odata.nextLink": f"http://dummy/messages?$top=50&$select=id&p={call_idx}",
            }, 200
          return {"value": [{"id": "1"}]}, 200
        if "$skip=10000" in url:
          return {"value": [{"createdDateTime": "2026-05-07T07:00:00Z"}]}, 200
        if "$top=1" in url and "$skip=" not in url:
          return {"value": [{"createdDateTime": "2026-05-07T08:00:00Z"}]}, 200
        if "/channels/channel_id?" in url:
          return {"createdDateTime": "2026-05-07T06:00:00Z"}, 200
        return {"value": [{"id": "1"}]}, 200

      self.client.get_with_retry_async.side_effect = mock_get
      self.scanner._jump_scan = mock.AsyncMock(return_value=(10000, None))

      await self.scanner.count_channel_messages_async(
          self.token_manager, self.session, "team_id", "channel_id", self.token_data
      )

    asyncio.run(_run())

    self.assertIn("$select=id", requested_urls[0])
    probe_urls = [u for u in requested_urls if "$skip=" in u and "$skip=10000" not in u]
    self.assertTrue(all("$select=id" in u for u in probe_urls))
    density_urls = [
        u for u in requested_urls
        if ("$top=1" in u and "$skip=" not in u)
        or "$skip=10000" in u
        or "/channels/channel_id?" in u
    ]
    self.assertEqual(len(density_urls), 3)
    for url in density_urls:
      self.assertIn("$select=id,createdDateTime", url)

  def test_channel_and_team_details_batches_use_select(self):
    captured_urls = []

    def mock_batch(*args, **kwargs):
      requests_payload = args[4]
      for req in requests_payload:
        captured_urls.append(req["url"])
      return {
          req["id"]: {"status": 200, "body": {"value": []}}
          for req in requests_payload
      }

    self.client.execute_batch_request.side_effect = mock_batch
    self.scanner.fetch_all_channels_for_teams_batch(self.token_manager, ["t1"])
    self.scanner.fetch_team_details_batch(self.token_manager, ["t1"])

    self.assertEqual(
        captured_urls,
        [
            "/teams/t1/channels?$select=id,membershipType",
            "/teams/t1/channels?$select=id,membershipType",
            "/teams/t1/members?$select=id",
        ],
    )


if __name__ == "__main__":
  unittest.main()
