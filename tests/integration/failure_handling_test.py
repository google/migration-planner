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

"""Live tests that the planners' failures are noticed.

The planners report failures on a queue instead of raising, so a scan that
failed can look like one that passed. These tests make a scan fail on purpose
and check that the failure is reported and nothing is written.

Run with:
  python3 -m unittest tests.integration.failure_handling_test -v
"""

import os
import shutil
import tempfile
import unittest

from tests.integration import files_test
from tests.integration import harness

# A client secret that Microsoft will reject.
_WRONG_SECRET = "not-the-real-client-secret"


def _files_input():
  """Returns the first Files input CSV there is, and its planner settings, or skips."""
  for file_name, options in files_test.INPUT_OPTIONS.items():
    try:
      return harness.input_csv(harness.Workload.FILES, file_name), options
    except unittest.SkipTest:
      continue
  raise unittest.SkipTest("No Files input CSV in the input folder.")


class WrongClientSecretTest(unittest.TestCase):
  """A scan with a wrong client secret reports an error and writes nothing."""

  def _assert_reported_as_error(self, run):
    """Checks that the scan reported the failure, wrote nothing and did not leak the secret."""
    self.assertNotEqual(run.errors, [], "The scan did not report the failed sign-in.")
    self.assertIsNone(run.result, "The scan reported completion despite the failed sign-in.")
    self.assertIsNone(run.output_dir, "The scan wrote a report despite the failed sign-in.")
    self.assertNotIn(_WRONG_SECRET, " ".join(run.errors), "The error message contains the client secret.")

  def test_exchange(self):
    """The Exchange planner reports a wrong client secret as an error."""
    input_csv = harness.input_csv(harness.Workload.EXCHANGE, harness.EXCHANGE_INPUT)
    run = harness.run_planner(harness.Workload.EXCHANGE, input_csv, client_secret=_WRONG_SECRET)
    self._assert_reported_as_error(run)

  def test_chat(self):
    """The Teams and Chat planner reports a wrong client secret as an error."""
    input_csv = harness.input_csv(harness.Workload.CHAT, harness.CHAT_INPUT)
    run = harness.run_planner(harness.Workload.CHAT, input_csv, client_secret=_WRONG_SECRET)
    self._assert_reported_as_error(run)

  def test_files(self):
    """The Files planner reports a wrong client secret as an error."""
    input_csv, options = _files_input()
    run = harness.run_planner(
        harness.Workload.FILES, input_csv, {**options, "shallow_scan": False}, client_secret=_WRONG_SECRET
    )
    self._assert_reported_as_error(run)


class CertificateTest(unittest.TestCase):
  """A shallow scan without a registered certificate is stopped before it scans.

  Each test gives the planner an empty folder to keep its certificate in, so
  the registered certificate is never touched.
  """

  def setUp(self):
    """Picks the input and settings for a shallow scan, and makes the empty folder."""
    self.input_csv, options = _files_input()
    self.options = {**options, "shallow_scan": True}
    self.certificate_root = tempfile.mkdtemp(prefix="mp_it_certificate_")
    self.addCleanup(shutil.rmtree, self.certificate_root, ignore_errors=True)

  def _assert_stopped(self, run):
    """Checks that the certificate check failed and no scan ran."""
    self.assertIsNotNone(run.certificate_check, "The certificate check did not run.")
    self.assertFalse(run.certificate_check["ok"], "An unregistered certificate was accepted.")
    self.assertIsNone(run.result, "The scan ran without a registered certificate.")
    self.assertIsNone(run.output_dir, "The scan wrote a report without a registered certificate.")

  def test_unregistered_certificate_stops_the_scan(self):
    """A certificate the app registration does not know is rejected, and the scan stops."""
    # With no certificate files the planner creates a new certificate, which
    # the app registration does not know. Microsoft must reject it.
    run = harness.run_planner(
        harness.Workload.FILES, self.input_csv, self.options, certificate_root=self.certificate_root
    )
    self._assert_stopped(run)

  def test_missing_certificate_is_not_replaced_when_one_is_required(self):
    """Where a certificate is required, as in CI, a missing one is reported and none is created."""
    run = harness.run_planner(
        harness.Workload.FILES, self.input_csv, self.options,
        certificate_root=self.certificate_root, require_certificate=True,
    )
    self._assert_stopped(run)
    self.assertIn("missing", run.certificate_check["detail"])
    self.assertEqual(os.listdir(self.certificate_root), [], "A new certificate was created.")


if __name__ == "__main__":
  unittest.main()
