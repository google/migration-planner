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

import os
import shutil
import tempfile
import unittest

from tests.integration import ci_setup
from tests.integration import constants
from tests.integration import harness


class CiSetupTest(unittest.TestCase):
  """Runs the script's prepare() against a temporary folder, not the repository."""

  def setUp(self):
    """Makes the temporary folder that stands in for the repository."""
    self.root = tempfile.mkdtemp(prefix="mp_it_ci_")
    self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
    self.input_dir = os.path.join(self.root, "inputs")

  def _prepare(self, environment=None):
    """Runs prepare() with the made-up variables, or the ones given."""
    ci_setup.prepare(environment or constants.CI_TEST_ENVIRONMENT, self.input_dir, self.root)

  def test_writes_each_input_csv_with_its_one_entry(self):
    """Each input CSV has the planner's header and one row with the given entry."""
    self._prepare()

    def rows(file_name):
      return harness.read_csv(os.path.join(self.input_dir, file_name))

    self.assertEqual(rows(constants.EXCHANGE_INPUT), [{"Email Id": "mail.user@contoso.onmicrosoft.com"}])
    self.assertEqual(
        rows(constants.CHAT_INPUT), [{"Email or Team ID": "chat.user@contoso.onmicrosoft.com", "Type": "User"}]
    )
    self.assertEqual(rows(constants.SHAREPOINT_INPUT), [{"Entity": "https://contoso.sharepoint.com/sites/TestSite"}])
    self.assertEqual(rows(constants.ONEDRIVE_INPUT), [{"Entity": "drive.user@contoso.onmicrosoft.com"}])

  def test_writes_each_expected_values_file_as_given(self):
    """Each expected values file holds the text of its variable."""
    self._prepare()
    for variable, file_name in constants.CI_EXPECTED_VARIABLES.items():
      with open(os.path.join(self.input_dir, file_name), encoding="utf-8") as f:
        self.assertEqual(f.read(), constants.CI_TEST_ENVIRONMENT[variable], file_name)

  def test_writes_certificate_files_unchanged_into_the_planners_folder(self):
    """Both files land in certificate/<tenant>_<client>/, byte for byte as given."""
    self._prepare()
    folder = os.path.join(self.root, "certificate", f"{constants.CI_TEST_TENANT_ID}_{constants.CI_TEST_CLIENT_ID}")
    with open(os.path.join(folder, "passkey.pfx"), "rb") as f:
      self.assertEqual(f.read(), constants.CI_TEST_KEY_FILE)
    with open(os.path.join(folder, "certificate.pem"), "rb") as f:
      self.assertEqual(f.read(), b"-----BEGIN CERTIFICATE-----\n")

  def test_ids_cannot_move_the_certificate_out_of_its_folder(self):
    """An ID that is a path, such as "../..", is refused and nothing is written outside."""
    environment = {**constants.CI_TEST_ENVIRONMENT, constants.TENANT_ID_ENV: "../../outside"}
    with self.assertRaisesRegex(ci_setup.SetupError, constants.TENANT_ID_ENV):
      self._prepare(environment)
    self.assertFalse(os.path.exists(os.path.join(self.root, "certificate")))
    self.assertEqual(sorted(os.listdir(self.root)), ["inputs"])

  def test_missing_variable_is_named(self):
    """A variable that is blank is reported by name."""
    with self.assertRaisesRegex(ci_setup.SetupError, "MP_IT_ONEDRIVE_USER"):
      self._prepare({**constants.CI_TEST_ENVIRONMENT, "MP_IT_ONEDRIVE_USER": " "})

  def test_bad_base64_is_reported_without_its_value(self):
    """Invalid base64 is reported by the variable's name, never by its value."""
    with self.assertRaises(ci_setup.SetupError) as raised:
      self._prepare({**constants.CI_TEST_ENVIRONMENT, "MP_IT_PASSKEY_PFX_B64": "not base64!"})
    self.assertIn("MP_IT_PASSKEY_PFX_B64", str(raised.exception))
    self.assertNotIn("not base64!", str(raised.exception))


if __name__ == "__main__":
  unittest.main()
