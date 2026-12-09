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

from tests.integration import constants
from tests.integration import harness
from tests.integration import planner_runner


class ExchangeScanTest(unittest.TestCase):
  """Scans the mailbox in exchange_input.csv and checks the scan ran end to end."""

  @classmethod
  def setUpClass(cls):
    """Runs the scan once. Every test below checks its outcome."""
    input_csv_path = harness.input_csv(harness.Workload.EXCHANGE, constants.EXCHANGE_INPUT)
    cls.run_ = planner_runner.run_planner(harness.Workload.EXCHANGE, input_csv_path)
    # The mailboxes given to the planner. The input CSV names them in the same
    # column as the report.
    cls.inputs = [row[constants.EXCHANGE_EMAIL_COLUMN] for row in harness.read_csv(input_csv_path)]

  def setUp(self):
    """Fails each test early, with the planner's message, when the scan failed."""
    self.assertEqual(self.run_.errors, [], "The scan reported errors.")
    self.assertIsNotNone(self.run_.result, "The scan did not report completion.")

  def _report_rows(self):
    """Returns the rows of the planner's report."""
    return harness.read_csv(self.run_.find_file(constants.EXCHANGE_REPORT_PREFIX))

  def test_run_log_has_no_errors_or_warnings(self):
    """A failure for a single mailbox is only logged, so the log must be clean."""
    self.assertEqual(
        harness.log_problems(self.run_), [], "The planner's run log has the error or warning lines listed."
    )

  def test_report_has_the_expected_header_and_mailboxes(self):
    """The report has exactly the expected columns, and lists each input mailbox once.

    The header is checked first, because the mailboxes are read by column name.
    """
    header = harness.csv_header(self.run_.find_file(constants.EXCHANGE_REPORT_PREFIX))
    self.assertEqual(header, constants.EXCHANGE_REPORT_HEADER, "The report's columns differ from the expected ones.")
    reported = [row[constants.EXCHANGE_EMAIL_COLUMN] for row in self._report_rows()]
    problems = harness.entry_problems(self.run_, reported, self.inputs)
    self.assertEqual(problems, [], "The report does not list each mailbox of the input CSV exactly once.")

  def test_batch_files_have_the_right_header(self):
    """At least one batch file is written, and each has the one expected column."""
    problems = harness.batch_file_problems(self.run_, constants.EXCHANGE_BATCH_FOLDER, constants.EXCHANGE_BATCH_HEADER)
    self.assertEqual(problems, [], "The batch files are missing or have the wrong columns.")

  def test_every_mailbox_has_a_suggested_batch(self):
    """Every report row names a batch, and that batch's file lists the mailbox."""
    problems = harness.suggested_batch_problems(
        self.run_,
        self._report_rows(),
        entry_column=constants.EXCHANGE_EMAIL_COLUMN,
        folder=constants.EXCHANGE_BATCH_FOLDER,
        batch_column=constants.EXCHANGE_BATCH_HEADER[0],
    )
    self.assertEqual(
        problems, [], "A mailbox in the report has no suggested batch, or its batch file does not list it."
    )

  def test_report_has_the_expected_values(self):
    """The report's counts equal the ones in exchange_expected.csv.

    This needs a test mailbox whose contents do not change.
    """
    expected_path = harness.expected_csv(harness.Workload.EXCHANGE, constants.EXCHANGE_EXPECTED)
    problems = harness.expected_value_problems(
        self.run_, self._report_rows(), harness.read_csv(expected_path), constants.EXCHANGE_EMAIL_COLUMN
    )
    self.assertEqual(problems, [], "The report's values differ from the expected ones.")


if __name__ == "__main__":
  unittest.main()
