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

"""Tests for Microsoft 365 cloud environment configuration.

Run with:
  python3 -m unittest tests.cloud_environment_test -v
"""

from dataclasses import FrozenInstanceError
import os
import unittest
from unittest import mock

from util import cloud_environment as ce


class CloudProfilesTest(unittest.TestCase):
  """Verifies endpoints, labels, and feature flags for each cloud profile."""

  def test_every_enum_member_has_a_profile(self):
    self.assertEqual(set(ce.CLOUD_PROFILES.keys()), set(ce.CloudEnvironment))

  def test_commercial_profile(self):
    profile = ce.CLOUD_PROFILES[ce.CloudEnvironment.COMMERCIAL]
    self.assertEqual(profile.label, "Microsoft 365 Commercial / GCC Moderate")
    self.assertEqual(
        profile.hint,
        "Standard commercial and GCC Moderate cloud"
        " (login.microsoftonline.com)",
    )
    self.assertEqual(profile.login_host, "https://login.microsoftonline.com")
    self.assertEqual(profile.graph_root, "https://graph.microsoft.com")
    self.assertEqual(profile.azure_portal, "Microsoft Azure portal")
    self.assertTrue(profile.supports_in_place_archives)
    self.assertTrue(profile.supports_contacts)
    self.assertTrue(profile.supports_group_mailboxes)
    self.assertFalse(profile.teams_reports_beta_only)
    self.assertEqual(profile.unavailable_data_note, "")
    self.assertEqual(
        profile.token_url_template.format("tenant-123"),
        "https://login.microsoftonline.com/tenant-123/oauth2/v2.0/token",
    )
    self.assertEqual(profile.graph_base_url, "https://graph.microsoft.com/v1.0")
    self.assertEqual(profile.graph_beta_url, "https://graph.microsoft.com/beta")
    self.assertEqual(profile.graph_scope, "https://graph.microsoft.com/.default")
    self.assertEqual(
        profile.teams_reports_base_url, "https://graph.microsoft.com/v1.0"
    )
    self.assertEqual(
        profile.summary_text,
        "Microsoft 365 Commercial / GCC Moderate · Standard commercial and GCC"
        " Moderate cloud (login.microsoftonline.com)",
    )

  def test_gcc_high_profile(self):
    profile = ce.CLOUD_PROFILES[ce.CloudEnvironment.GCC_HIGH]
    self.assertEqual(profile.label, "Microsoft 365 GCC High")
    self.assertEqual(
        profile.hint, "US Government cloud (login.microsoftonline.us)"
    )
    self.assertEqual(profile.login_host, "https://login.microsoftonline.us")
    self.assertEqual(profile.graph_root, "https://graph.microsoft.us")
    self.assertEqual(
        profile.azure_portal, "Azure Government portal (portal.azure.us)"
    )
    self.assertFalse(profile.supports_in_place_archives)
    self.assertFalse(profile.supports_contacts)
    self.assertFalse(profile.supports_group_mailboxes)
    self.assertTrue(profile.teams_reports_beta_only)
    self.assertEqual(
        profile.unavailable_data_note,
        "* In-Place Archives, Contacts, and Group Mailboxes aren't available"
        " for GCC High.",
    )
    self.assertEqual(
        profile.token_url_template.format("tenant-123"),
        "https://login.microsoftonline.us/tenant-123/oauth2/v2.0/token",
    )
    self.assertEqual(profile.graph_base_url, "https://graph.microsoft.us/v1.0")
    self.assertEqual(profile.graph_beta_url, "https://graph.microsoft.us/beta")
    self.assertEqual(profile.graph_scope, "https://graph.microsoft.us/.default")
    self.assertEqual(
        profile.teams_reports_base_url, "https://graph.microsoft.us/beta"
    )
    self.assertEqual(
        profile.summary_text,
        "Microsoft 365 GCC High · US Government cloud"
        " (login.microsoftonline.us)",
    )

  def test_profile_is_immutable(self):
    profile = ce.CLOUD_PROFILES[ce.CloudEnvironment.GCC_HIGH]
    with self.assertRaises(FrozenInstanceError):
      profile.graph_root = "https://graph.microsoft.com"


class ParseCloudEnvironmentTest(unittest.TestCase):
  """Covers parsing raw strings into CloudEnvironment with safe fallback."""

  def test_missing_or_blank_defaults_to_commercial_without_warning(self):
    for raw in (None, "", "   "):
      with self.subTest(raw=raw):
        with self.assertNoLogs(ce.logger, level="WARNING"):
          self.assertEqual(
              ce.parse_cloud_environment(raw), ce.CloudEnvironment.COMMERCIAL
          )

  def test_valid_values_are_normalized(self):
    cases = [
        ("commercial", ce.CloudEnvironment.COMMERCIAL),
        ("COMMERCIAL", ce.CloudEnvironment.COMMERCIAL),
        ("  commercial  ", ce.CloudEnvironment.COMMERCIAL),
        ("gcc_high", ce.CloudEnvironment.GCC_HIGH),
        ("GCC_HIGH", ce.CloudEnvironment.GCC_HIGH),
        ("gcc-high", ce.CloudEnvironment.GCC_HIGH),
        ("  GCC-High ", ce.CloudEnvironment.GCC_HIGH),
    ]
    for raw, expected in cases:
      with self.subTest(raw=raw):
        self.assertEqual(ce.parse_cloud_environment(raw), expected)

  def test_unknown_value_logs_warning_and_falls_back_to_commercial(self):
    with self.assertLogs(ce.logger, level="WARNING") as logs:
      result = ce.parse_cloud_environment("sovereign_invalid")
    self.assertEqual(result, ce.CloudEnvironment.COMMERCIAL)
    self.assertTrue(
        any("sovereign_invalid" in msg for msg in logs.output), logs.output
    )


class GetCloudEnvironmentAndProfileTest(unittest.TestCase):
  """Covers reading the active cloud environment and profile from env vars."""

  def test_get_cloud_environment_from_explicit_mapping(self):
    self.assertEqual(
        ce.get_cloud_environment(env={}), ce.CloudEnvironment.COMMERCIAL
    )
    self.assertEqual(
        ce.get_cloud_environment(
            env={ce.CLOUD_ENVIRONMENT_ENV_VAR: "gcc_high"}
        ),
        ce.CloudEnvironment.GCC_HIGH,
    )

  def test_get_cloud_environment_reads_process_environ(self):
    with mock.patch.dict(os.environ, {}, clear=True):
      self.assertEqual(ce.get_cloud_environment(), ce.CloudEnvironment.COMMERCIAL)

    with mock.patch.dict(
        os.environ,
        {ce.CLOUD_ENVIRONMENT_ENV_VAR: ce.CloudEnvironment.GCC_HIGH.value},
        clear=True,
    ):
      self.assertEqual(ce.get_cloud_environment(), ce.CloudEnvironment.GCC_HIGH)

  def test_get_cloud_profile_from_enum_string_and_env(self):
    self.assertEqual(
        ce.get_cloud_profile(ce.CloudEnvironment.GCC_HIGH),
        ce.CLOUD_PROFILES[ce.CloudEnvironment.GCC_HIGH],
    )
    self.assertEqual(
        ce.get_cloud_profile("gcc-high"),
        ce.CLOUD_PROFILES[ce.CloudEnvironment.GCC_HIGH],
    )
    self.assertEqual(
        ce.get_cloud_profile(env={ce.CLOUD_ENVIRONMENT_ENV_VAR: "gcc_high"}),
        ce.CLOUD_PROFILES[ce.CloudEnvironment.GCC_HIGH],
    )
    self.assertEqual(
        ce.get_cloud_profile(env={}),
        ce.CLOUD_PROFILES[ce.CloudEnvironment.COMMERCIAL],
    )

  def test_get_cloud_profile_unknown_string_falls_back_to_commercial(self):
    with self.assertLogs(ce.logger, level="WARNING"):
      profile = ce.get_cloud_profile("unknown_cloud")
    self.assertEqual(profile, ce.CLOUD_PROFILES[ce.CloudEnvironment.COMMERCIAL])


if __name__ == "__main__":
  unittest.main()
