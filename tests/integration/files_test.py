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

from tests.integration import harness
from tests.integration import planner_runner

# The folder of batch files inside the output folder, and their one column.
_BATCH_FOLDER = "suggested_batches"
_BATCH_HEADER = ["Entity"]
# The one column of the input CSV: the site or user to scan.
_INPUT_COLUMN = "Entity"
# The report column that holds the site.
_SITE_COLUMN = "Site URL/Name"
# The report the planner writes for a scan: outputs/<timestamp>/site_report_<timestamp>.csv.
_REPORT_PREFIX = "site_report_"
# The report's columns for a deep scan, with the planner's default settings.
_REPORT_HEADER = [
    _SITE_COLUMN, "Subsite Count", "DL Count", "List Count", "Folder Count", "File Count", "Shortcut Count",
    "Folder Count > Depth Limit 100", "File Count > Depth Limit 100", "Entities with > 500k item count",
    "Corpus Size", harness.SUGGESTED_BATCH_COLUMN,
]
# A shallow scan adds this column after "DL Count".
_FAILED_LIBRARIES_COLUMN = "Failed DL Count"
# The planner tick-boxes that go with each input file: a list of sites is
# scanned as SharePoint sites, a list of users as personal (OneDrive) sites.
_INPUT_OPTIONS = {
    harness.SHAREPOINT_INPUT: {"include_team_sites": True, "include_personal_sites": False},
    harness.ONEDRIVE_INPUT: {"include_team_sites": False, "include_personal_sites": True},
}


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
    options = {**_INPUT_OPTIONS[cls.INPUT_FILE], "shallow_scan": cls.SHALLOW}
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
    return harness.read_csv(self.run_.find_file(_REPORT_PREFIX))

  def test_run_log_has_no_errors_or_warnings(self):
    """A failure for a single site or library is only logged, so the log must be clean."""
    self.assertEqual(
        harness.log_problems(self.run_), [], "The planner's run log has the error or warning lines listed."
    )

  def test_report_has_the_expected_header(self):
    """The report has exactly the expected columns, in order."""
    expected = list(_REPORT_HEADER)
    if self.SHALLOW:
      expected.insert(expected.index("DL Count") + 1, _FAILED_LIBRARIES_COLUMN)
    header = harness.csv_header(self.run_.find_file(_REPORT_PREFIX))
    self.assertEqual(header, expected, "The report's columns differ from the expected ones.")

  def test_report_lists_every_entry_once(self):
    """The report has one row for each entry of the input CSV.

    The rows are counted, not compared by name: the report names a OneDrive by
    its site address, while the input CSV names its user.
    """
    sites = [row[_SITE_COLUMN] for row in self._report_rows()]
    entries = harness.read_csv(self.input_csv_path)
    self.assertEqual(len(sites), len(entries), "Expected one report row per scanned entry.")
    self.assertEqual(len(sites), len(set(sites)), "An entry is listed more than once.")

  def test_batch_files_have_the_right_header(self):
    """At least one batch file is written, and each has the one expected column."""
    problems = harness.batch_file_problems(self.run_, _BATCH_FOLDER, _BATCH_HEADER)
    self.assertEqual(problems, [], "The batch files are missing or have the wrong columns.")

  def test_every_entry_has_a_suggested_batch(self):
    """Every report row names a batch, and the batch files list what was scanned."""
    rows = self._report_rows()
    if self.INPUT_FILE == harness.SHAREPOINT_INPUT:
      problems = harness.suggested_batch_problems(
          self.run_, rows, _SITE_COLUMN, _BATCH_FOLDER, _BATCH_HEADER[0]
      )
    else:
      # The report names a OneDrive by its site address, but the batch files
      # name it by its user, as the input CSV does. So check that every row
      # has a batch, and that the batch files list every input user once.
      for row in rows:
        self.assertTrue(row[harness.SUGGESTED_BATCH_COLUMN], "A report row has no suggested batch.")
      users = [row[_INPUT_COLUMN] for row in harness.read_csv(self.input_csv_path)]
      problems = harness.entry_problems(self.run_, self._batched_entities(), users)
    self.assertEqual(problems, [], "An entry has no suggested batch, or the batch files do not list it.")

  def _batched_entities(self):
    """Returns the entries listed in all the batch files."""
    folder = os.path.join(self.run_.output_dir, _BATCH_FOLDER)
    return [
        row[_BATCH_HEADER[0]]
        for name in sorted(os.listdir(folder)) if name.startswith("Batch")
        for row in harness.read_csv(os.path.join(folder, name))
    ]


class _FilesShallowScanTest(_FilesScanTest):
  """The same scan and checks in shallow scan mode, plus the check only it has."""

  SHALLOW = True

  def test_no_library_failed(self):
    """A shallow scan reports how many libraries of each site it could not read."""
    for row in self._report_rows():
      site = self.run_.redact(row[_SITE_COLUMN])
      self.assertEqual(int(row[_FAILED_LIBRARIES_COLUMN]), 0, f"The scan could not read some libraries of {site}.")


class SharePointDeepScanTest(_FilesScanTest, unittest.TestCase):
  """Deep scan of the SharePoint site."""

  INPUT_FILE = harness.SHAREPOINT_INPUT


class SharePointShallowScanTest(_FilesShallowScanTest, unittest.TestCase):
  """Shallow scan of the SharePoint site."""

  INPUT_FILE = harness.SHAREPOINT_INPUT


class OneDriveDeepScanTest(_FilesScanTest, unittest.TestCase):
  """Deep scan of the user's OneDrive."""

  INPUT_FILE = harness.ONEDRIVE_INPUT


class OneDriveShallowScanTest(_FilesShallowScanTest, unittest.TestCase):
  """Shallow scan of the user's OneDrive."""

  INPUT_FILE = harness.ONEDRIVE_INPUT


if __name__ == "__main__":
  unittest.main()
