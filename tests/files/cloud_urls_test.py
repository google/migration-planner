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

"""Tests that FileEstimator resolves Graph v1.0 and beta URLs from cloud config.

Run with:
  python3 -m unittest tests.files.cloud_urls_test -v
"""

import os
import threading
import time
import unittest
from unittest import mock

from estimators.file_estimator import FileEstimator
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
      retries=0,
      backoff=1,
      parallel_batches=5,
  )


class _FakeTokenManager:
  """Minimal offline TokenManager stub."""

  def __init__(self, session):
    self._session = session
    self.retries = 1

  def get_valid_token_slot(self, _logger=None):
    return {"token": "tok", "expires_at": time.time() + 3600, "client_id": "c1"}

  def return_token_slot(self, _token_data):
    pass

  def get_session(self):
    return self._session


class FileEstimatorCloudUrlsTest(unittest.TestCase):
  """Covers direct GET and $batch Graph endpoints in FileEstimator."""

  def _make_estimator(self, session=None, invoke_side_effect=None):
    invoker = mock.Mock()
    invoker.token_manager = _FakeTokenManager(session or mock.Mock())
    if invoke_side_effect is not None:
      invoker.invoke.side_effect = invoke_side_effect
    else:
      invoker.invoke.return_value = []
    estimator = FileEstimator(
        config=_make_config(),
        url_invoker=invoker,
        logger=lambda _: None,
        stop_event=threading.Event(),
        progress_update_callback=lambda *args, **kwargs: None,
    )
    estimator.id_to_display = {}
    estimator.site_to_metadata = {}
    return estimator

  def test_get_license_metrics_uses_active_cloud_url(self):
    for cloud_env in CloudEnvironment:
      profile = CLOUD_PROFILES[cloud_env]
      with self.subTest(cloud=cloud_env.value):
        resp = mock.Mock(status_code=200)
        resp.json.return_value = {"value": []}
        session = mock.Mock()
        session.get.return_value = resp
        estimator = self._make_estimator(session=session)
        try:
          with mock.patch.dict(
              os.environ,
              {CLOUD_ENVIRONMENT_ENV_VAR: cloud_env.value},
              clear=True,
          ):
            estimator.get_license_metrics([])

          called_url = session.get.call_args.args[0]
          self.assertEqual(
              called_url,
              f"{profile.graph_base_url}/subscribedSkus"
              "?$select=prepaidUnits,consumedUnits,servicePlans,appliesTo",
          )
        finally:
          estimator.shutdown()

  def test_get_top_level_sites_uses_gcc_high_url(self):
    resp = mock.Mock(status_code=200)
    resp.json.return_value = {"value": []}
    session = mock.Mock()
    session.get.return_value = resp
    estimator = self._make_estimator(session=session)
    try:
      with mock.patch.dict(
          os.environ,
          {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
          clear=True,
      ):
        estimator._get_top_level_sites(
            {"personalSiteCount": 0, "teamSiteCount": 0},
            {"siteCount": 0, "personalSiteCount": 0, "teamSiteCount": 0},
            [],
        )

      called_url = session.get.call_args.args[0]
      expected_base = CLOUD_PROFILES[CloudEnvironment.GCC_HIGH].graph_base_url
      self.assertEqual(
          called_url,
          f"{expected_base}/sites?$select=id,webUrl,isPersonalSite,parentReference&$top=999",
      )
    finally:
      estimator.shutdown()

  def test_get_sites_from_urls_handles_sharepoint_us_under_gcc_high(self):
    resp = mock.Mock(status_code=200)
    resp.json.return_value = {"id": "site-1", "isPersonalSite": False}
    session = mock.Mock()
    session.get.return_value = resp
    estimator = self._make_estimator(session=session)
    try:
      with mock.patch.dict(
          os.environ,
          {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
          clear=True,
      ):
        result = estimator._get_sites_from_urls(
            ["https://contoso.sharepoint.us/sites/gov/"],
            {"siteCount": 0, "personalSiteCount": 0, "teamSiteCount": 0},
            [],
        )

      self.assertEqual(
          result, {"https://contoso.sharepoint.us/sites/gov/": "site-1"}
      )
      expected_base = CLOUD_PROFILES[CloudEnvironment.GCC_HIGH].graph_base_url
      self.assertEqual(
          session.get.call_args.args[0],
          f"{expected_base}/sites/contoso.sharepoint.us:/sites/gov"
          "?$select=id,isPersonalSite",
      )
    finally:
      estimator.shutdown()

  def test_get_sites_for_users_uses_gcc_high_url(self):
    resp = mock.Mock(status_code=200)
    resp.json.return_value = {
        "value": [
            {
                "sharePointIds": {
                    "siteId": "od-site-1",
                    "siteUrl": "https://contoso-my.sharepoint.us/personal/u_gov_us",
                }
            }
        ]
    }
    session = mock.Mock()
    session.get.return_value = resp
    estimator = self._make_estimator(session=session)
    try:
      with mock.patch.dict(
          os.environ,
          {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
          clear=True,
      ):
        result = estimator._get_sites_for_users(
            ["u@gov.us"],
            {"siteCount": 0, "personalSiteCount": 0, "teamSiteCount": 0},
        )

      self.assertEqual(result, {"u@gov.us": "od-site-1"})
      expected_base = CLOUD_PROFILES[CloudEnvironment.GCC_HIGH].graph_base_url
      self.assertEqual(
          session.get.call_args.args[0],
          f"{expected_base}/users/u%40gov.us/drives?$select=sharePointIds",
      )
    finally:
      estimator.shutdown()

  def test_batch_helpers_use_gcc_high_v1_and_beta_urls(self):
    estimator = self._make_estimator()
    estimator.url_invoker.invoke.return_value = [
        {"id": 0, "status": 200, "body": {"value": []}}
    ]
    try:
      with mock.patch.dict(
          os.environ,
          {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
          clear=True,
      ):
        estimator._get_list_count(
            ["site-1"],
            {"siteMetrics": {"site-1": {"listCount": 0}}},
            {"listCount": 0},
            [],
        )
        estimator._update_recycle_bin_metrics(
            ["site-1"],
            {
                "recycleBinSize": 0,
                "siteMetrics": {"site-1": {"recycleBinSize": 0}},
            },
            {"recycleBinCount": 0},
            [],
        )

      profile = CLOUD_PROFILES[CloudEnvironment.GCC_HIGH]
      self.assertEqual(
          [c.args[0] for c in estimator.url_invoker.invoke.call_args_list],
          [profile.graph_base_url, profile.graph_beta_url],
      )
    finally:
      estimator.shutdown()


if __name__ == "__main__":
  unittest.main()
