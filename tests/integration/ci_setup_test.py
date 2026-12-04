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
"""Tests for ci_setup. These run offline and call nothing."""

import base64
import json
import os
import shutil
import tempfile
import unittest

from tests.integration import ci_setup

_PFX = bytes(range(256))
_ENVIRONMENT = {
    "MP_IT_EXCHANGE_USER": "mail.user@contoso.onmicrosoft.com",
    "MP_IT_CHAT_USER": "chat.user@contoso.onmicrosoft.com",
    "MP_IT_SHAREPOINT_SITE": "https://contoso.sharepoint.com/sites/TestSite",
    "MP_IT_ONEDRIVE_USER": "drive.user@contoso.onmicrosoft.com",
    "MP_IT_CERTIFICATE_PEM_B64": base64.b64encode(b"-----BEGIN CERTIFICATE-----\n").decode(),
    "MP_IT_PASSKEY_PFX_B64": base64.b64encode(_PFX).decode(),
}


class CiSetupTest(unittest.TestCase):

  def setUp(self):
    self.folder = tempfile.mkdtemp(prefix="mp_it_ci_")
    self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)

  def test_writes_scan_inputs_with_one_entry_per_case(self):
    exports = ci_setup.prepare(_ENVIRONMENT, self.folder)
    with open(exports["MP_IT_SCAN_INPUTS"], encoding="utf-8") as f:
      scan_inputs = json.load(f)
    self.assertEqual(scan_inputs["exchange"]["input"]["rows"], [["mail.user@contoso.onmicrosoft.com"]])
    self.assertEqual(scan_inputs["chat"]["input"]["rows"], [["chat.user@contoso.onmicrosoft.com", "User"]])
    self.assertEqual(scan_inputs["files"]["sharepoint_site"]["input"]["rows"], [["https://contoso.sharepoint.com/sites/TestSite"]])
    self.assertEqual(scan_inputs["files"]["onedrive_user"]["input"]["rows"], [["drive.user@contoso.onmicrosoft.com"]])
    self.assertTrue(scan_inputs["files"]["onedrive_user"]["options"]["include_personal_sites"])

  def test_writes_certificate_files_unchanged(self):
    exports = ci_setup.prepare(_ENVIRONMENT, self.folder)
    with open(os.path.join(exports["MP_IT_CERTIFICATE_DIR"], "passkey.pfx"), "rb") as f:
      self.assertEqual(f.read(), _PFX)
    with open(os.path.join(exports["MP_IT_CERTIFICATE_DIR"], "certificate.pem"), "rb") as f:
      self.assertEqual(f.read(), b"-----BEGIN CERTIFICATE-----\n")

  def test_requires_the_certificate_in_ci(self):
    self.assertEqual(ci_setup.prepare(_ENVIRONMENT, self.folder)["MP_IT_REQUIRE_CERTIFICATE"], "1")

  def test_missing_variable_is_named(self):
    environment = {**_ENVIRONMENT, "MP_IT_ONEDRIVE_USER": " "}
    with self.assertRaisesRegex(ci_setup.SetupError, "MP_IT_ONEDRIVE_USER"):
      ci_setup.prepare(environment, self.folder)

  def test_bad_base64_is_reported_without_its_value(self):
    environment = {**_ENVIRONMENT, "MP_IT_PASSKEY_PFX_B64": "not base64!"}
    with self.assertRaises(ci_setup.SetupError) as raised:
      ci_setup.prepare(environment, self.folder)
    self.assertIn("MP_IT_PASSKEY_PFX_B64", str(raised.exception))
    self.assertNotIn("not base64!", str(raised.exception))

  def test_clean_removes_only_its_own_folder(self):
    exports = ci_setup.prepare(_ENVIRONMENT, self.folder)
    self.assertTrue(ci_setup.clean(exports))
    self.assertFalse(os.path.exists(self.folder))
    other = tempfile.mkdtemp(prefix="something_else_")
    self.addCleanup(shutil.rmtree, other, ignore_errors=True)
    self.assertFalse(ci_setup.clean({"MP_IT_SCAN_INPUTS": os.path.join(other, "scan_inputs.json")}))
    self.assertTrue(os.path.exists(other))


if __name__ == "__main__":
  unittest.main()
