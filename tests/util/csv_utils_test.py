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

"""Unit tests for util.csv_utils."""

import csv
import io
import threading
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd

from util import csv_utils


class CsvFormattingTest(unittest.TestCase):

  def test_prefixes_leading_spreadsheet_operators(self):
    samples = [
        "=SUM(A1:A2)",
        "+1+2",
        "-2*3",
        "@SUM(1,2)",
        "\t=cmd",
        "\r+cmd",
    ]
    for sample in samples:
      with self.subTest(sample=sample):
        self.assertEqual(csv_utils.sanitize_csv_cell(sample), "'" + sample)

  def test_preserves_normal_strings_and_numbers(self):
    self.assertEqual(
        csv_utils.sanitize_csv_cell("alice@example.com"), "alice@example.com"
    )
    self.assertEqual(
        csv_utils.sanitize_csv_cell("https://contoso.sharepoint.com/sites/a"),
        "https://contoso.sharepoint.com/sites/a",
    )
    self.assertEqual(csv_utils.sanitize_csv_cell(""), "")
    self.assertEqual(csv_utils.sanitize_csv_cell(-42), -42)
    self.assertEqual(csv_utils.sanitize_csv_cell(3.14), 3.14)
    self.assertIsNone(csv_utils.sanitize_csv_cell(None))

  def test_safe_to_csv_normalizes_columns_and_string_cells_keeps_numerics(self):
    df = pd.DataFrame({
        "=Header": ["=1+1", "user@example.com"],
        "Count": [-5, 10],
        "Ratio": [1.5, -2.5],
    })
    buf = io.StringIO()
    csv_utils.safe_to_csv(df, buf, index=False)
    rows = list(csv.reader(io.StringIO(buf.getvalue())))
    self.assertEqual(rows[0], ["'=Header", "Count", "Ratio"])
    self.assertEqual(rows[1], ["'=1+1", "-5", "1.5"])
    self.assertEqual(rows[2], ["user@example.com", "10", "-2.5"])

  def test_preserves_numeric_strings_and_dash_placeholder(self):
    samples = ["-5", "-12.5", "+42", "+1.5e-3", ".5", "-.5", "-"]
    for sample in samples:
      with self.subTest(sample=sample):
        self.assertEqual(csv_utils.sanitize_csv_cell(sample), sample)

  def test_safe_to_csv_normalizes_categorical_columns(self):
    df = pd.DataFrame({
        "Batch": pd.Categorical(["=a", "'=a", "ok"]),
    })
    buf = io.StringIO()
    csv_utils.safe_to_csv(df, buf, index=False)
    rows = list(csv.reader(io.StringIO(buf.getvalue())))
    self.assertEqual(rows, [["Batch"], ["'=a"], ["'=a"], ["ok"]])

  def test_safe_csv_writer_normalizes_rows(self):
    buf = io.StringIO()
    writer = csv_utils.SafeCsvWriter(csv.writer(buf))
    writer.writerow(["=bad", "+plus", -7, "ok@example.com"])
    rows = list(csv.reader(io.StringIO(buf.getvalue())))
    self.assertEqual(rows, [["'=bad", "'+plus", "-7", "ok@example.com"]])


class ResolveUsersFromCsvTest(unittest.TestCase):

  def _make_manager(self, responses):
    manager = MagicMock()
    manager.get_valid_token_slot.return_value = {"token": "tok"}
    session = MagicMock()
    session.get.side_effect = responses
    manager.get_session.return_value = session
    return manager, session

  def test_url_encodes_ext_upn_and_escapes_quotes(self):
    ok = MagicMock(status_code=200)
    ok.json.return_value = {"value": [{"id": "u1", "userPrincipalName": "g"}]}
    manager, session = self._make_manager([ok])

    logs = []
    res = csv_utils.resolve_users_from_csv(
        manager,
        ["o'reilly#EXT#@contoso.onmicrosoft.com"],
        stop_event=threading.Event(),
        log_func=logs.append,
    )

    self.assertEqual(len(res), 1)
    called_url = session.get.call_args.args[0]
    self.assertIn(
        "o%27%27reilly%23EXT%23%40contoso.onmicrosoft.com", called_url
    )
    self.assertEqual(
        session.get.call_args.kwargs["timeout"],
        csv_utils.DEFAULT_HTTP_TIMEOUT,
    )
    self.assertEqual(logs, [])

  def test_retries_transient_429_then_succeeds(self):
    throttled = MagicMock(status_code=429, text="rate limit")
    ok = MagicMock(status_code=200)
    ok.json.return_value = {"value": [{"id": "u2"}]}
    manager, session = self._make_manager([throttled, ok])

    with patch("util.csv_utils.time.sleep"):
      res = csv_utils.resolve_users_from_csv(
          manager,
          ["alice@example.com"],
          stop_event=threading.Event(),
      )

    self.assertEqual(res, [{"id": "u2"}])
    self.assertEqual(session.get.call_count, 2)

  def test_logs_missing_and_errored_entries_with_truncated_body(self):
    empty = MagicMock(status_code=200)
    empty.json.return_value = {"value": []}
    fail = MagicMock(status_code=500, text="x" * 600)

    def _get(url, **_):
      return fail if "broken%40" in url else empty

    manager, _ = self._make_manager(_get)

    logs = []
    res = csv_utils.resolve_users_from_csv(
        manager,
        ["missing@example.com", "broken@example.com"],
        stop_event=threading.Event(),
        log_func=logs.append,
    )

    self.assertEqual(res, [])
    self.assertTrue(any("not found in the tenant" in m for m in logs))
    err_logs = [m for m in logs if "[ERROR] Could not resolve user" in m]
    self.assertEqual(len(err_logs), 1)
    self.assertIn("...", err_logs[0])
    self.assertNotIn("x" * 350, err_logs[0])

  def test_releases_token_slot_before_backoff_honors_retry_after_and_skips_final_sleep(self):
    throttled = MagicMock(status_code=429, headers={"Retry-After": "7"}, text="slow down")
    throttled_last = MagicMock(status_code=503, headers={}, text="unavailable")
    events = []

    manager = MagicMock()
    manager.get_valid_token_slot.side_effect = (
        lambda *_: events.append("acquire") or {"token": "tok"}
    )
    manager.return_token_slot.side_effect = lambda *_: events.append("release")
    session = MagicMock()
    session.get.side_effect = [throttled, throttled_last, throttled_last]
    manager.get_session.return_value = session

    sleeps = []

    def _sleep(sec):
      events.append(f"sleep:{sec}")
      sleeps.append(sec)

    with patch("util.csv_utils.time.sleep", side_effect=_sleep):
      res = csv_utils.resolve_users_from_csv(
          manager,
          ["alice@example.com"],
          stop_event=threading.Event(),
          url="{GRAPH_BASE_URL}/users?$filter=mail eq '{cln}'",
      )

    self.assertEqual(res, [])
    self.assertEqual(sleeps, [7.0, 2.0])
    self.assertEqual(events.count("acquire"), 3)
    self.assertEqual(events.count("release"), 3)
    # Every sleep must occur while the token slot is released.
    first_release_idx = events.index("release")
    first_sleep_idx = events.index("sleep:7.0")
    self.assertLess(first_release_idx, first_sleep_idx)


if __name__ == "__main__":
  unittest.main()
