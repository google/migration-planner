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

"""Live integration tests for the Teams and Chat planner.

The planner has two scans: a deep scan, which reads the user's teams, channels
and chats, and a "Last 6 Months" scan, which estimates from Microsoft's usage
reports for the tenant and reads no messages.

Run with:
  python3 -m unittest tests.integration.chat_test -v
"""

import unittest

from tests.integration import constants
from tests.integration import harness
from tests.integration import planner_runner


class _ChatScanTest:
  """Scans the user in chat_input.csv in one scan mode.

  Subclasses set OPTIONS to the planner settings that select the mode.
  """

  OPTIONS = {}

  @classmethod
  def setUpClass(cls):
    """Runs the scan once. Every test below checks its outcome."""
    input_csv_path = harness.input_csv(harness.Workload.CHAT, constants.CHAT_INPUT)
    cls.run_ = planner_runner.run_planner(harness.Workload.CHAT, input_csv_path, cls.OPTIONS)
    # The users given to the planner. A row of the input CSV can also name a team.
    cls.users = [
        row[constants.CHAT_INPUT_ID_COLUMN]
        for row in harness.read_csv(input_csv_path)
        if row[constants.CHAT_INPUT_TYPE_COLUMN].lower() == "user"
    ]

  def setUp(self):
    """Fails each test early, with the planner's message, when the scan failed."""
    self.assertEqual(self.run_.errors, [], "The scan reported errors.")
    self.assertIsNotNone(self.run_.result, "The scan did not report completion.")

  def _report_rows(self):
    """Returns the rows of the planner's report."""
    return harness.read_csv(self.run_.find_file(constants.CHAT_REPORT_PREFIX))

  def test_run_log_has_no_errors_or_warnings(self):
    """A failure for a single user or team is only logged, so the log must be clean."""
    self.assertEqual(
        harness.log_problems(self.run_), [], "The planner's run log has the error or warning lines listed."
    )

  def test_report_has_the_expected_header_and_users(self):
    """The report has exactly the expected columns, and lists each input user once.

    The header is checked first, because the users are read by column name.
    The report also lists the teams the scan found, which the input CSV does
    not name, so for those the check is only that none is listed twice.
    """
    header = harness.csv_header(self.run_.find_file(constants.CHAT_REPORT_PREFIX))
    self.assertEqual(header, constants.CHAT_REPORT_HEADER, "The report's columns differ from the expected ones.")
    rows = self._report_rows()
    reported_users = [
        row[constants.CHAT_ID_COLUMN] for row in rows if row[constants.CHAT_TYPE_COLUMN].lower() == "user"
    ]
    problems = harness.entry_problems(self.run_, reported_users, self.users)
    self.assertEqual(problems, [], "The report does not list each user of the input CSV exactly once.")
    entries = [row[constants.CHAT_ID_COLUMN] for row in rows]
    self.assertEqual(len(entries), len(set(entries)), "An entry is listed more than once.")

  def test_batch_files_have_the_right_header(self):
    """At least one batch file is written, and each has the expected columns."""
    problems = harness.batch_file_problems(self.run_, constants.CHAT_BATCH_FOLDER, constants.CHAT_BATCH_HEADER)
    self.assertEqual(problems, [], "The batch files are missing or have the wrong columns.")

  def test_every_entry_has_a_suggested_batch(self):
    """Every report row names a batch, and that batch's file lists the row's entry."""
    problems = harness.suggested_batch_problems(
        self.run_, self._report_rows(), constants.CHAT_ID_COLUMN, constants.CHAT_BATCH_FOLDER, constants.CHAT_ID_COLUMN
    )
    self.assertEqual(problems, [], "An entry in the report has no suggested batch, or its batch file does not list it.")


class ChatDeepScanTest(_ChatScanTest, unittest.TestCase):
  """The deep scan, which reads the user's teams, channels and chats."""

  OPTIONS = constants.CHAT_DEEP_SCAN_OPTIONS


class ChatLastSixMonthsScanTest(_ChatScanTest, unittest.TestCase):
  """The "Last 6 Months" scan, which estimates from Microsoft's usage reports."""

  OPTIONS = constants.CHAT_LAST_SIX_MONTHS_OPTIONS


if __name__ == "__main__":
  unittest.main()
