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
import os
import shutil
import tempfile
import unittest

from tests.integration import ci_setup
from tests.integration import harness

# Stands in for the key file: every byte value, to show none is altered.
_PFX = bytes(range(256))
# The variables CI passes to the script, with made-up values.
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
    """Makes the temporary folder the script writes into."""
    self.folder = tempfile.mkdtemp(prefix="mp_it_ci_")
    self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)

  def test_writes_each_input_csv_with_its_one_entry(self):
    input_dir = ci_setup.prepare(_ENVIRONMENT, self.folder)["MP_IT_INPUT_DIR"]

    def rows(file_name):
      return harness.read_csv(os.path.join(input_dir, file_name))

    self.assertEqual(rows(harness.EXCHANGE_INPUT), [{"Email Id": "mail.user@contoso.onmicrosoft.com"}])
    self.assertEqual(
        rows(harness.CHAT_INPUT), [{"Email or Team ID": "chat.user@contoso.onmicrosoft.com", "Type": "User"}]
    )
    self.assertEqual(rows(harness.SHAREPOINT_INPUT), [{"Entity": "https://contoso.sharepoint.com/sites/TestSite"}])
    self.assertEqual(rows(harness.ONEDRIVE_INPUT), [{"Entity": "drive.user@contoso.onmicrosoft.com"}])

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
    self.assertFalse(ci_setup.clean({"MP_IT_INPUT_DIR": os.path.join(other, "inputs")}))
    self.assertTrue(os.path.exists(other))


if __name__ == "__main__":
  unittest.main()
