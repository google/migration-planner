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
"""Live integration test for the Exchange Online planner.

Run with:
  python3 -m unittest tests.integration.exchange_test -v
"""

import unittest

from tests.integration import harness

# The report the planner writes for a scan: outputs/<timestamp>/user_report_<timestamp>.csv.
_REPORT_PREFIX = "user_report_"
# The report's columns, as the planner writes them with its default sources
# selected. The count columns depend on which sources are ticked.
_REPORT_HEADER = [
    "Email Id", "Other Aliases", "Suggested Batch", "Type", "Email Count", "Contact Count",
    "Calendar Count", "Calendar Event Count", "In Place Archive Count", "Shared Mail Count",
    "Group Post Count", "Group Thread Count",
]
# The report column that holds the mailbox.
_EMAIL_COLUMN = "Email Id"
# The folder of batch files inside the output folder, and their one column.
_BATCH_FOLDER = "suggested batches"
_BATCH_HEADER = ["Source Exchange Email"]


class ExchangeScanTest(unittest.TestCase):
  """Scans the mailbox in exchange_input.csv and checks the scan ran end to end."""

  @classmethod
  def setUpClass(cls):
    """Runs the scan once. Every test below checks its outcome."""
    input_csv = harness.input_csv(harness.Workload.EXCHANGE, harness.EXCHANGE_INPUT)
    cls.run_ = harness.run_planner(harness.Workload.EXCHANGE, input_csv)
    # The mailboxes given to the planner. The input CSV names them in the same
    # column as the report.
    cls.inputs = [row[_EMAIL_COLUMN] for row in harness.read_csv(input_csv)]

  def setUp(self):
    """Fails each test early, with the planner's message, when the scan failed."""
    self.assertEqual(self.run_.errors, [], "The scan reported errors.")
    self.assertIsNotNone(self.run_.result, "The scan did not report completion.")

  def _report_rows(self):
    """Returns the rows of the planner's report."""
    return harness.read_csv(self.run_.find_file(_REPORT_PREFIX))

  def test_run_log_has_no_errors_or_warnings(self):
    """A failure for a single mailbox is only logged, so the log must be clean."""
    self.assertEqual(harness.log_problems(self.run_), [])

  def test_report_has_the_expected_header(self):
    """The report has exactly the expected columns, in order."""
    self.assertEqual(harness.csv_header(self.run_.find_file(_REPORT_PREFIX)), _REPORT_HEADER)

  def test_report_lists_every_input_mailbox_once(self):
    """The report lists each mailbox of the input CSV once, and nothing else."""
    reported = [row[_EMAIL_COLUMN] for row in self._report_rows()]
    self.assertEqual(harness.entry_problems(self.run_, reported, self.inputs), [])

  def test_batch_files_have_the_right_header(self):
    """At least one batch file is written, and each has the one expected column."""
    self.assertEqual(harness.batch_file_problems(self.run_, _BATCH_FOLDER, _BATCH_HEADER), [])

  def test_every_mailbox_has_a_suggested_batch(self):
    """Every report row names a batch, and that batch's file lists the mailbox."""
    problems = harness.suggested_batch_problems(
        self.run_, self._report_rows(), _EMAIL_COLUMN, _BATCH_FOLDER, _BATCH_HEADER[0]
    )
    self.assertEqual(problems, [])


if __name__ == "__main__":
  unittest.main()
