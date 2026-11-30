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
"""Tests for redaction. These run offline and call nothing."""

import unittest
from unittest import mock

from tests.integration import constants
from tests.integration import redaction


class RedactionTest(unittest.TestCase):

  def setUp(self):
    self.credentials = constants.REDACTION_TEST_CREDENTIALS
    self.user = constants.REDACTION_TEST_USER
    self.site = constants.REDACTION_TEST_SITE
    self.redact = redaction.build(self.credentials, [self.user, self.site], secrets=["wrong-secret"])

  def test_replaces_credentials(self):
    credentials = self.credentials
    text = f"tenant {credentials['TENANT_ID']} client {credentials['CLIENT_ID']} secret {credentials['CLIENT_SECRET']}"
    self.assertEqual(self.redact(text), "tenant <TENANT_ID> client <CLIENT_ID> secret <SECRET>")

  def test_replaces_extra_and_url_encoded_secrets(self):
    self.assertEqual(self.redact("a wrong-secret b s3cr~et.Value%2B1"), "a <SECRET> b <SECRET>")

  def test_replaces_user_in_any_case(self):
    self.assertEqual(self.redact("User 'test.user1@CONTOSO.onmicrosoft.com' was not found"), "User '<USER>' was not found")

  def test_replaces_onedrive_form_of_user(self):
    text = "https://contoso-my.sharepoint.com/personal/test_user1_contoso_onmicrosoft_com/Documents"
    self.assertEqual(self.redact(text), "https://<TENANT>/personal/<USER>/Documents")

  def test_replaces_site_and_its_parts(self):
    self.assertEqual(self.redact(f"Scanning {self.site}/SubsiteA"), "Scanning <SITE>/SubsiteA")
    self.assertEqual(self.redact("GET /sites/IntegrationTestSite/_api/web"), "GET <SITE>/_api/web")

  def test_replaces_tenant_name_in_other_addresses(self):
    self.assertEqual(self.redact("token for contoso.sharepoint.com and other@contoso.onmicrosoft.com"),
                     "token for <TENANT> and other@<TENANT>")

  def test_keeps_text_needed_for_debugging(self):
    text = (
        "[2026-01-01 10:00:00] App abcde...: AADSTS7000215: Invalid client secret provided. "
        "Trace ID: 0b2e18e1-3440-435e-a9e3-850a79787b01 HTTP 401"
    )
    self.assertEqual(self.redact(text), text)

  def test_raw_output_can_be_turned_on(self):
    with mock.patch.dict("os.environ", {constants.RAW_OUTPUT_ENV: "1"}):
      redact = redaction.build(self.credentials, [self.user])
    self.assertEqual(redact(self.user), self.user)


if __name__ == "__main__":
  unittest.main()
