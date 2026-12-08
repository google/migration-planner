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

"""Tests for cloud-aware core auth, connector cleanup, and batch URL helpers.

Run with:
  python3 -m unittest tests.core_urls_test -v
"""

import os
import unittest
from unittest import mock

from util import auth_manager
from util import connectors
from util import utils as core_utils
from util.cloud_environment import (
    CLOUD_ENVIRONMENT_ENV_VAR,
    CLOUD_PROFILES,
    CloudEnvironment,
)


def _mock_token_response(token: str = "tok-123", expires_in: int = 3600):
  resp = mock.Mock()
  resp.raise_for_status = mock.Mock()
  resp.json.return_value = {"access_token": token, "expires_in": expires_in}
  return resp


class TokenManagerCloudEndpointsTest(unittest.TestCase):
  """Covers TokenManager using active cloud token URL and OAuth scope."""

  def test_authenticate_all_uses_active_cloud_token_url_and_scope(self):
    for cloud_env in CloudEnvironment:
      profile = CLOUD_PROFILES[cloud_env]
      with self.subTest(cloud=cloud_env.value):
        with mock.patch.dict(
            os.environ,
            {CLOUD_ENVIRONMENT_ENV_VAR: cloud_env.value},
            clear=True,
        ):
          tm = auth_manager.TokenManager(
              tenant_id="tenant-xyz",
              client_ids=["client-1"],
              client_secrets=["secret-1"],
              concurrency=1,
              retries=1,
              backoff=1,
          )
          try:
            with mock.patch.object(
                tm.session, "post", return_value=_mock_token_response()
            ) as mock_post:
              tm.authenticate_all()

            mock_post.assert_called_once()
            called_url = mock_post.call_args.args[0]
            called_data = mock_post.call_args.kwargs["data"]
            self.assertEqual(
                called_url, profile.token_url_template.format("tenant-xyz")
            )
            self.assertEqual(called_data["scope"], profile.graph_scope)
            self.assertEqual(called_data["client_id"], "client-1")
            self.assertEqual(called_data["client_secret"], "secret-1")
          finally:
            tm.close()

  def test_refresh_token_data_uses_active_cloud_token_url_and_scope(self):
    for cloud_env in CloudEnvironment:
      profile = CLOUD_PROFILES[cloud_env]
      with self.subTest(cloud=cloud_env.value):
        with mock.patch.dict(
            os.environ,
            {CLOUD_ENVIRONMENT_ENV_VAR: cloud_env.value},
            clear=True,
        ):
          tm = auth_manager.TokenManager(
              tenant_id="tenant-xyz",
              client_ids=["client-1"],
              client_secrets=["secret-1"],
              concurrency=1,
              retries=1,
              backoff=1,
          )
          try:
            token_data = {
                "token": "old-tok",
                "expires_at": 0,
                "client_id": "client-1",
            }
            with mock.patch.object(
                tm.session,
                "post",
                return_value=_mock_token_response(token="new-tok"),
            ) as mock_post:
              ok = tm.refresh_token_data(token_data)

            self.assertTrue(ok)
            self.assertEqual(token_data["token"], "new-tok")
            called_url = mock_post.call_args.args[0]
            called_data = mock_post.call_args.kwargs["data"]
            self.assertEqual(
                called_url, profile.token_url_template.format("tenant-xyz")
            )
            self.assertEqual(called_data["scope"], profile.graph_scope)
          finally:
            tm.close()


class GetRelativeUrlCloudTest(unittest.TestCase):
  """Covers stripping active cloud base and beta prefixes for $batch calls."""

  def test_strips_explicit_base_url_for_either_cloud(self):
    for cloud_env in CloudEnvironment:
      profile = CLOUD_PROFILES[cloud_env]
      with self.subTest(cloud=cloud_env.value):
        full = f"{profile.graph_base_url}/users/u1/mailFolders?$skip=10"
        self.assertEqual(
            core_utils.get_relative_url(full, profile.graph_base_url),
            "users/u1/mailFolders?$skip=10",
        )

  def test_strips_active_cloud_beta_prefix_fallback(self):
    for cloud_env in CloudEnvironment:
      profile = CLOUD_PROFILES[cloud_env]
      with self.subTest(cloud=cloud_env.value):
        with mock.patch.dict(
            os.environ,
            {CLOUD_ENVIRONMENT_ENV_VAR: cloud_env.value},
            clear=True,
        ):
          beta_next = f"{profile.graph_beta_url}/sites/s1/lists?$skiptoken=abc"
          self.assertEqual(
              core_utils.get_relative_url(beta_next, profile.graph_base_url),
              "sites/s1/lists?$skiptoken=abc",
          )

  def test_does_not_strip_other_cloud_beta_prefix(self):
    with mock.patch.dict(
        os.environ,
        {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
        clear=True,
    ):
      commercial_url = "https://graph.microsoft.com/beta/sites/s1/lists"
      self.assertEqual(
          core_utils.get_relative_url(
              commercial_url,
              CLOUD_PROFILES[CloudEnvironment.GCC_HIGH].graph_base_url,
          ),
          commercial_url,
      )


class ConnectorsCleanupTest(unittest.TestCase):
  """Verifies duplicate commercial URL constants were removed from connectors."""

  def test_no_duplicate_url_constants_on_connectors_module(self):
    for attr in ("TOKEN_URL_TEMPLATE", "GRAPH_BASE_URL", "GRAPH_BETA_URL"):
      self.assertFalse(hasattr(connectors, attr), f"Unexpected {attr}")


if __name__ == "__main__":
  unittest.main()
