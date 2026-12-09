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

"""Tests that Exchange Online modules resolve Graph URLs from cloud config.

Run with:
  python3 -m unittest tests.exchange_urls_test -v
"""

import os
import threading
import time
import unittest
from unittest import mock

from estimators.eo_email_estimator import EOEmailEstimator
from estimators.eo_group_mailbox_estimator import EOGroupMailBoxEstimator
from estimators.eo_in_place_archive_estimator import EOInPlaceArchiveEstimator
from estimators.eo_shared_mailbox_estimator import EOSharedMailBoxEstimator
from ui import exchange_online_ui
from util import eo_utils
from util.auth_manager import TokenManager
from util.cloud_environment import (
    CLOUD_ENVIRONMENT_ENV_VAR,
    CLOUD_PROFILES,
    CloudEnvironment,
)
from util.utils import ScanConfig


def _make_config() -> ScanConfig:
  return ScanConfig(
      tenant_id="tenant-1",
      client_ids=["client-1"],
      client_secrets=["secret-1"],
      user_source="tenant",
      csv_path="",
      concurrency=1,
      parallel_batches=5,
  )


class _FakeTokenManager:
  """Minimal offline TokenManager stub for Exchange helpers."""

  def __init__(self, session=None):
    self._session = session or mock.Mock()
    self.retries = 1

  def get_valid_token_slot(self, _logger=None):
    return {"token": "tok", "expires_at": time.time() + 3600, "client_id": "c1"}

  def return_token_slot(self, _token_data):
    pass

  def get_session(self):
    return self._session


class EOUtilsCloudUrlTest(unittest.TestCase):
  """Covers batch URLs in util/eo_utils.py."""

  def test_fetch_user_batch_data_uses_active_cloud_graph_url(self):
    for cloud_env in CloudEnvironment:
      profile = CLOUD_PROFILES[cloud_env]
      with self.subTest(cloud=cloud_env.value):
        tm = _FakeTokenManager()
        user_chunk = [
            {"User ID / Group ID": "u1", "User Principal Name / Group Mail": "u1@t.com"}
        ]
        with (
            mock.patch.dict(
                os.environ,
                {CLOUD_ENVIRONMENT_ENV_VAR: cloud_env.value},
                clear=True,
            ),
            mock.patch.object(
                eo_utils.UrlInvoker,
                "execute_batch_request",
                return_value={"0": {"status": 200, "body": {"@odata.count": 7}}},
            ) as mock_exec,
        ):
          result = eo_utils.fetch_user_batch_data(
              user_chunk, "messages", tm, lambda _: None
          )

        self.assertEqual(result["emails"], 7)
        called_batch_url = mock_exec.call_args.args[1]
        self.assertEqual(called_batch_url, f"{profile.graph_base_url}/$batch")

  def test_fetch_calendar_events_uses_active_cloud_graph_url(self):
    for cloud_env in CloudEnvironment:
      profile = CLOUD_PROFILES[cloud_env]
      with self.subTest(cloud=cloud_env.value):
        tm = _FakeTokenManager()
        with (
            mock.patch.dict(
                os.environ,
                {CLOUD_ENVIRONMENT_ENV_VAR: cloud_env.value},
                clear=True,
            ),
            mock.patch.object(
                eo_utils.UrlInvoker,
                "execute_batch_request",
                return_value={"0": {"status": 200, "body": {"@odata.count": 3}}},
            ) as mock_exec,
        ):
          count = eo_utils.fetch_calendar_events(
              "u1",
              [{"id": "cal-1"}],
              tm.get_session(),
              tm,
              {"token": "tok"},
              lambda _: None,
          )

        self.assertEqual(count, 3)
        called_batch_url = mock_exec.call_args.args[1]
        self.assertEqual(called_batch_url, f"{profile.graph_base_url}/$batch")


class ExchangeDiscoveryCloudUrlTest(unittest.TestCase):
  """Covers Exchange Online UI tenant user and CSV resolution URLs."""

  def _make_stub_tool(self):
    tool = exchange_online_ui.MigrationEstimatorTool.__new__(
        exchange_online_ui.MigrationEstimatorTool
    )
    tool.stop_scan_event = threading.Event()
    tool.log_msg = lambda _: None
    tool.ui_update = mock.Mock()
    return tool

  def test_get_all_users_graph_uses_active_cloud_url(self):
    for cloud_env in CloudEnvironment:
      profile = CLOUD_PROFILES[cloud_env]
      with self.subTest(cloud=cloud_env.value):
        resp = mock.Mock(status_code=200)
        resp.json.return_value = {"value": [{"id": "u1"}]}
        session = mock.Mock()
        session.get.return_value = resp
        tm = _FakeTokenManager(session=session)
        tool = self._make_stub_tool()

        with mock.patch.dict(
            os.environ,
            {CLOUD_ENVIRONMENT_ENV_VAR: cloud_env.value},
            clear=True,
        ):
          users = tool._get_all_users_graph(tm)

        self.assertEqual(users, [{"id": "u1"}])
        called_url = session.get.call_args.args[0]
        self.assertTrue(
            called_url.startswith(f"{profile.graph_base_url}/users?"),
            called_url,
        )

  def test_resolve_from_csv_uses_active_cloud_url_for_users_and_groups(self):
    with mock.patch.dict(
        os.environ,
        {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
        clear=True,
    ):
      expected_base = CLOUD_PROFILES[CloudEnvironment.GCC_HIGH].graph_base_url
      resp = mock.Mock(status_code=200)
      resp.json.return_value = {"value": [{"id": "u1", "userPrincipalName": "a@gov.us"}]}
      session = mock.Mock()
      session.get.return_value = resp
      tm = _FakeTokenManager(session=session)
      tool = self._make_stub_tool()

      users = tool._resolve_from_csv(tm, ["a@gov.us"])
      self.assertEqual(len(users), 1)
      self.assertTrue(
          session.get.call_args.args[0].startswith(f"{expected_base}/users?"),
          session.get.call_args.args[0],
      )

      session.get.reset_mock()
      groups = tool._resolve_from_csv(
          tm,
          ["grp@gov.us"],
          url="{GRAPH_BASE_URL}/groups?$filter=mail eq '{cln}'&$select=id,mail",
          entity_label="group",
      )
      self.assertEqual(len(groups), 1)
      self.assertTrue(
          session.get.call_args.args[0].startswith(f"{expected_base}/groups?"),
          session.get.call_args.args[0],
      )


class EOEstimatorsCloudUrlTest(unittest.TestCase):
  """Covers all four Exchange Online estimators routing to GCC High URLs."""

  def test_eo_email_estimator_uses_gcc_high_graph_base_url(self):
    invoker = mock.Mock()
    invoker.invoke.return_value = [
        {"id": 0, "status": 200, "body": {"value": [{"totalItemCount": 5, "childFolderCount": 0}]}}
    ]
    estimator = EOEmailEstimator(_make_config(), invoker, invoker)
    try:
      with mock.patch.dict(
          os.environ,
          {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
          clear=True,
      ):
        counts = estimator.calculate_resource_count({"user_ids": ["u1"]}, [])
      self.assertEqual(counts, {"u1": 5})
      self.assertEqual(
          invoker.invoke.call_args.args[0],
          CLOUD_PROFILES[CloudEnvironment.GCC_HIGH].graph_base_url,
      )
    finally:
      estimator.shutdown()

  def test_eo_shared_mailbox_estimator_uses_gcc_high_graph_base_url(self):
    invoker = mock.Mock()
    invoker.invoke.side_effect = [
        [{"id": 0, "status": 200, "body": {"value": "shared"}}],
        [{"id": 0, "status": 200, "body": {"@odata.count": 12}}],
    ]
    estimator = EOSharedMailBoxEstimator(_make_config(), invoker)
    try:
      with mock.patch.dict(
          os.environ,
          {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
          clear=True,
      ):
        counts = estimator.calculate_resource_count({"user_ids": ["u1"]}, [])
      self.assertEqual(counts, {"u1": 12})
      expected = CLOUD_PROFILES[CloudEnvironment.GCC_HIGH].graph_base_url
      self.assertEqual(
          [call.args[0] for call in invoker.invoke.call_args_list],
          [expected, expected],
      )
    finally:
      estimator.archive_executor.shutdown(wait=False)

  def test_eo_group_mailbox_estimator_uses_gcc_high_graph_base_url(self):
    invoker = mock.Mock()
    invoker.invoke.side_effect = [
        [{"id": 0, "status": 200, "body": {"value": [{"id": "g1", "mail": "g1@gov.us"}]}}],
        [{"id": 0, "status": 200, "body": {"value": [{"id": "t1"}]}}],
        [{"id": 0, "status": 200, "body": {"@odata.count": 4}}],
    ]
    estimator = EOGroupMailBoxEstimator(_make_config(), invoker)
    try:
      with mock.patch.dict(
          os.environ,
          {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
          clear=True,
      ):
        post_counts, thread_counts = estimator.calculate_resource_count({}, [])
      self.assertEqual(post_counts, {"g1": 4})
      self.assertEqual(thread_counts, {"g1": 1})
      expected = CLOUD_PROFILES[CloudEnvironment.GCC_HIGH].graph_base_url
      self.assertEqual(
          [call.args[0] for call in invoker.invoke.call_args_list],
          [expected, expected, expected],
      )
    finally:
      estimator.archive_executor.shutdown(wait=False)

  def test_eo_in_place_archive_estimator_uses_gcc_high_graph_beta_url(self):
    invoker = mock.Mock()
    invoker.invoke.side_effect = [
        [{"id": 0, "status": 200, "body": {"inPlaceArchiveMailboxId": "mbx-1"}}],
        [{"id": 0, "status": 200, "body": {"value": [{"id": "f1", "totalItemCount": 9, "childFolderCount": 0}]}}],
    ]
    stop_event = threading.Event()
    with mock.patch.object(TokenManager, "authenticate_all", return_value=None):
      estimator = EOInPlaceArchiveEstimator(
          _make_config(), invoker, invoker, stop_event=stop_event
      )
    try:
      with mock.patch.dict(
          os.environ,
          {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
          clear=True,
      ):
        counts = estimator.calculate_resource_count({"user_ids": ["u1"]}, [])
      self.assertEqual(counts, {"u1": 9})
      expected = CLOUD_PROFILES[CloudEnvironment.GCC_HIGH].graph_beta_url
      self.assertEqual(
          [call.args[0] for call in invoker.invoke.call_args_list],
          [expected, expected],
      )
    finally:
      estimator.aux_manager.close()
      estimator.shutdown()


if __name__ == "__main__":
  unittest.main()
