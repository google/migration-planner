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

"""Live integration tests for the Files planner: deep scan and shallow scan.

Run with:
  python3 -m unittest tests.integration.files_test -v
"""

import os
import unittest

from tests.integration import constants
from tests.integration import harness
from tests.integration import planner_runner


class _FilesScanTest:
  """Scans the entries of one input CSV in one scan mode.

  Subclasses set INPUT_FILE to the SharePoint or the OneDrive input. This class
  runs a deep scan; _FilesShallowScanTest below runs a shallow scan.
  """

  INPUT_FILE = ""
  SHALLOW = False

  @classmethod
  def setUpClass(cls):
    """Runs the scan once. Every test below checks its outcome."""
    cls.input_csv_path = harness.input_csv(harness.Workload.FILES, cls.INPUT_FILE)
    options = {**constants.FILES_INPUT_OPTIONS[cls.INPUT_FILE], "shallow_scan": cls.SHALLOW}
    cls.run_ = planner_runner.run_planner(harness.Workload.FILES, cls.input_csv_path, options)

  def setUp(self):
    """Fails each test early, with the reason, when the scan failed.

    A shallow scan first checks its certificate. When Microsoft rejected it,
    the scan did not run, and the message says how to fix that.
    """
    check = self.run_.certificate_check
    if check is not None:
      self.assertTrue(
          check["ok"],
          "Shallow scan needs a certificate that is registered on the app. If this is a new "
          "certificate, upload certificate/<tenant>_<client>/certificate.pem to the app "
          f"registration. Detail: {check['detail']}",
      )
    self.assertEqual(self.run_.errors, [], "The scan reported errors.")
    self.assertIsNotNone(self.run_.result, "The scan did not report completion.")

  def _report_rows(self):
    """Returns the rows of the planner's report."""
    return harness.read_csv(self.run_.find_file(constants.FILES_REPORT_PREFIX))

  def test_run_log_has_no_errors_or_warnings(self):
    """A failure for a single site or library is only logged, so the log must be clean."""
    self.assertEqual(
        harness.log_problems(self.run_), [], "The planner's run log has the error or warning lines listed."
    )

  def test_report_has_the_expected_header_and_entries(self):
    """The report has exactly the expected columns, and one row for each input entry.

    The header is checked first, because the sites are read by column name.
    The rows are counted, not compared by name: the report names a OneDrive by
    its site address, while the input CSV names its user.
    """
    expected = list(constants.FILES_REPORT_HEADER)
    if self.SHALLOW:
      expected.insert(expected.index(constants.FILES_LIBRARY_COUNT_COLUMN) + 1, constants.FILES_FAILED_LIBRARIES_COLUMN)
    header = harness.csv_header(self.run_.find_file(constants.FILES_REPORT_PREFIX))
    self.assertEqual(header, expected, "The report's columns differ from the expected ones.")
    sites = [row[constants.FILES_SITE_COLUMN] for row in self._report_rows()]
    entries = harness.read_csv(self.input_csv_path)
    self.assertEqual(len(sites), len(entries), "Expected one report row per scanned entry.")
    self.assertEqual(len(sites), len(set(sites)), "An entry is listed more than once.")

  def test_batch_files_have_the_right_header(self):
    """At least one batch file is written, and each has the one expected column."""
    problems = harness.batch_file_problems(self.run_, constants.FILES_BATCH_FOLDER, constants.FILES_BATCH_HEADER)
    self.assertEqual(problems, [], "The batch files are missing or have the wrong columns.")

  def test_every_entry_has_a_suggested_batch(self):
    """Every report row names a batch, and the batch files list what was scanned."""
    rows = self._report_rows()
    if self.INPUT_FILE == constants.SHAREPOINT_INPUT:
      problems = harness.suggested_batch_problems(
          self.run_, rows, constants.FILES_SITE_COLUMN, constants.FILES_BATCH_FOLDER, constants.FILES_BATCH_HEADER[0]
      )
    else:
      # The report names a OneDrive by its site address, but the batch files
      # name it by its user, as the input CSV does. So check that every row
      # has a batch, and that the batch files list every input user once.
      for row in rows:
        self.assertTrue(row[constants.SUGGESTED_BATCH_COLUMN], "A report row has no suggested batch.")
      users = [row[constants.FILES_INPUT_COLUMN] for row in harness.read_csv(self.input_csv_path)]
      problems = harness.entry_problems(self.run_, self._batched_entities(), users)
    self.assertEqual(problems, [], "An entry has no suggested batch, or the batch files do not list it.")

  def _batched_entities(self):
    """Returns the entries listed in all the batch files."""
    folder = os.path.join(self.run_.output_dir, constants.FILES_BATCH_FOLDER)
    return [
        row[constants.FILES_BATCH_HEADER[0]]
        for name in sorted(os.listdir(folder)) if name.startswith("Batch")
        for row in harness.read_csv(os.path.join(folder, name))
    ]

  def test_report_has_the_expected_values(self):
    """The report's counts equal the ones in the expected values file for this scan.

    This needs a test site, or OneDrive, whose contents do not change.
    """
    file_name = constants.FILES_EXPECTED[(self.INPUT_FILE, self.SHALLOW)]
    expected_path = harness.expected_csv(harness.Workload.FILES, file_name)
    problems = harness.expected_value_problems(
        self.run_, self._report_rows(), harness.read_csv(expected_path), constants.FILES_SITE_COLUMN
    )
    self.assertEqual(problems, [], "The report's values differ from the expected ones.")


class _FilesShallowScanTest(_FilesScanTest):
  """The same scan and checks in shallow scan mode, plus the check only it has."""

  SHALLOW = True

  def test_no_library_failed(self):
    """A shallow scan reports how many libraries of each site it could not read."""
    for row in self._report_rows():
      site = self.run_.redact(row[constants.FILES_SITE_COLUMN])
      failed_libraries = int(row[constants.FILES_FAILED_LIBRARIES_COLUMN])
      self.assertEqual(failed_libraries, 0, f"The scan could not read some libraries of {site}.")


class SharePointDeepScanTest(_FilesScanTest, unittest.TestCase):
  """Deep scan of the SharePoint site."""

  INPUT_FILE = constants.SHAREPOINT_INPUT


class SharePointShallowScanTest(_FilesShallowScanTest, unittest.TestCase):
  """Shallow scan of the SharePoint site."""

  INPUT_FILE = constants.SHAREPOINT_INPUT


class OneDriveDeepScanTest(_FilesScanTest, unittest.TestCase):
  """Deep scan of the user's OneDrive."""

  INPUT_FILE = constants.ONEDRIVE_INPUT


class OneDriveShallowScanTest(_FilesShallowScanTest, unittest.TestCase):
  """Shallow scan of the user's OneDrive."""

  INPUT_FILE = constants.ONEDRIVE_INPUT


if __name__ == "__main__":
  unittest.main()
