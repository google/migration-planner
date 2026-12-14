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
import json
import threading
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd
import requests

from util import csv_utils
from util import redactor


class CsvFormattingTest(unittest.TestCase):

  def test_prefixes_leading_spreadsheet_operators(self):
    samples = [
        "=SUM(A1:A2)",
        "+1+2",
        "-2*3",
        "@SUM(1,2)",
        "\t=cmd",
        "\r+cmd",
        "-5\n=CMD()",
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

  def test_preserves_plain_addresses_with_leading_sign(self):
    for sample in ["-ops@example.com", "+tag@example.co.uk"]:
      with self.subTest(sample=sample):
        self.assertEqual(csv_utils.sanitize_csv_cell(sample), sample)

  def test_addresses_with_apostrophe_or_guest_marker_round_trip(self):
    samples = [
        "-o'neil@contoso.com",
        "+o'neil@contoso.com",
        "-jane_example.com#EXT#@contoso.onmicrosoft.com",
        "+jane_example.com#EXT#@contoso.onmicrosoft.com",
    ]
    for sample in samples:
      with self.subTest(sample=sample):
        self.assertEqual(csv_utils.sanitize_csv_cell(sample), sample)
    buffer = io.StringIO()
    csv_utils.safe_to_csv(pd.DataFrame({"Entity": samples}), buffer, index=False)
    buffer.seek(0)
    reloaded = pd.read_csv(buffer, keep_default_na=False)
    self.assertEqual(reloaded["Entity"].tolist(), samples)

  def test_prefixes_address_like_cells_with_formula_syntax(self):
    samples = [
        "=ops@example.com",
        "@ops@example.com",
        "-SUM(1)@example.com",
        "+cmd|' /C calc'!A0@example.com",
        "-a b@example.com",
        "-o'neil!A1@example.com",
        "+#REF!@example.com",
        "-'Sheet 1'!A1@example.com",
        "-ops@example.com\n=CMD()",
    ]
    for sample in samples:
      with self.subTest(sample=sample):
        self.assertEqual(csv_utils.sanitize_csv_cell(sample), "'" + sample)

  def test_sanitize_dataframe_handles_repeated_column_names(self):
    df = pd.DataFrame([["=a", 1, "-b"]], columns=["x", "n", "x"])
    sanitized = csv_utils.sanitize_dataframe(df)
    self.assertEqual(sanitized.values.tolist(), [["'=a", 1, "'-b"]])
    self.assertEqual(list(sanitized.columns), ["x", "n", "x"])
    self.assertEqual(df.values.tolist(), [["=a", 1, "-b"]])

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
    throttled = MagicMock(status_code=429, headers={}, text="rate limit")
    ok = MagicMock(status_code=200)
    ok.json.return_value = {"value": [{"id": "u2"}]}
    manager, session = self._make_manager([throttled, ok])
    stop_event = threading.Event()

    with patch.object(stop_event, "wait", return_value=False) as mock_wait:
      res = csv_utils.resolve_users_from_csv(
          manager,
          ["alice@example.com"],
          stop_event=stop_event,
      )

    self.assertEqual(res, [{"id": "u2"}])
    self.assertEqual(session.get.call_count, 2)
    mock_wait.assert_called()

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

  def test_request_exception_summary_is_secret_free(self):
    sample_jwt = "eyJhbGciOiJub25lIn0.eyJzdWIiOiJzYW1wbGUifQ.c2FtcGxlLXNpZw"
    manager, session = self._make_manager(
        requests.exceptions.ConnectionError(
            f"Proxy echoed Authorization: Bearer {sample_jwt}"
        )
    )
    stop_event = threading.Event()
    logs = []

    with patch.object(stop_event, "wait", return_value=False):
      res = csv_utils.resolve_users_from_csv(
          manager,
          ["alice@example.com"],
          stop_event=stop_event,
          log_func=logs.append,
      )

    self.assertEqual(res, [])
    # Request exceptions are retried: 3 lookup URLs x 3 attempts each.
    self.assertEqual(session.get.call_count, 9)
    lookup_logs = [m for m in logs if "[ERROR] Could not resolve user" in m]
    self.assertEqual(len(lookup_logs), 1)
    self.assertIn("ConnectionError", lookup_logs[0])
    self.assertIn(redactor.SECRET, lookup_logs[0])
    self.assertNotIn(sample_jwt, lookup_logs[0])

  def test_unexpected_exception_is_recorded_without_retry(self):
    manager, session = self._make_manager(RuntimeError("unexpected"))
    logs = []

    res = csv_utils.resolve_users_from_csv(
        manager,
        ["alice@example.com"],
        stop_event=threading.Event(),
        log_func=logs.append,
    )

    self.assertEqual(res, [])
    self.assertEqual(session.get.call_count, 1)
    self.assertTrue(any("RuntimeError: unexpected" in m for m in logs))
    manager.return_token_slot.assert_called_once()

  def test_http_status_logs_structured_graph_fields(self):
    body = {
        "error": {
            "code": "Authorization_RequestDenied",
            "message": "Insufficient privileges to complete the operation.",
        }
    }
    status_403 = MagicMock(status_code=403, text=json.dumps(body))
    status_403.json.return_value = body
    manager, _ = self._make_manager(lambda url, **_: status_403)
    logs = []

    res = csv_utils.resolve_users_from_csv(
        manager,
        ["alice@example.com"],
        stop_event=threading.Event(),
        log_func=logs.append,
    )

    self.assertEqual(res, [])
    lookup_logs = [m for m in logs if "[ERROR] Could not resolve user" in m]
    self.assertEqual(len(lookup_logs), 1)
    self.assertIn("HTTP 403: code=Authorization_RequestDenied", lookup_logs[0])
    self.assertNotIn('{"error"', lookup_logs[0])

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

    waits = []
    clock = [100.0]
    stop_event = threading.Event()

    def _wait(sec):
      events.append(f"wait:{round(sec, 1)}")
      waits.append(sec)
      clock[0] += sec
      return False

    with (
        patch.object(stop_event, "wait", side_effect=_wait),
        patch("util.csv_utils.time.monotonic", side_effect=lambda: clock[0]),
    ):
      res = csv_utils.resolve_users_from_csv(
          manager,
          ["alice@example.com"],
          stop_event=stop_event,
          url="{GRAPH_BASE_URL}/users?$filter=mail eq '{cln}'",
      )

    self.assertEqual(res, [])
    self.assertEqual(len(waits), 2)
    self.assertAlmostEqual(waits[0], 7.0)
    self.assertAlmostEqual(waits[1], 2.0)
    self.assertEqual(events.count("acquire"), 3)
    self.assertEqual(events.count("release"), 3)
    # Every wait must occur while the token slot is released.
    first_release_idx = events.index("release")
    first_wait_idx = events.index("wait:7.0")
    self.assertLess(first_release_idx, first_wait_idx)

  def test_stop_event_cancels_during_backoff_and_shares_429_cooldown(self):
    throttled = MagicMock(status_code=429, headers={"Retry-After": "12"}, text="busy")
    ok = MagicMock(status_code=200)
    ok.json.return_value = {"value": [{"id": "u_ok"}]}

    manager = MagicMock()
    manager.get_valid_token_slot.return_value = {"token": "tok"}
    session = MagicMock()
    first_hit = threading.Event()
    waits = []

    def _get(url, **_):
      if "first%40" in url:
        first_hit.set()
        return throttled
      return ok

    session.get.side_effect = _get
    manager.get_session.return_value = session

    stop_event = threading.Event()
    real_wait = stop_event.wait

    def _wait(timeout=None):
      waits.append(timeout)
      stop_event.set()
      return True

    with patch.object(stop_event, "wait", side_effect=_wait):
      res = csv_utils.resolve_users_from_csv(
          manager,
          ["first@example.com"],
          stop_event=stop_event,
          url="{GRAPH_BASE_URL}/users?$filter=mail eq '{cln}'",
      )
    self.assertEqual(res, [])
    self.assertTrue(any(abs(w - 12.0) < 0.1 for w in waits))
    self.assertEqual(session.get.call_count, 1)

    # Second scenario: shared cooldown forces sibling worker to wait before GET.
    stop_event2 = threading.Event()
    cooldown_waits = []
    session2 = MagicMock()
    worker2_can_run = threading.Event()

    def _get2(url, **_):
      if "one%40" in url:
        return throttled
      return ok

    session2.get.side_effect = _get2
    manager2 = MagicMock()
    manager2.get_valid_token_slot.return_value = {"token": "tok"}
    manager2.get_session.return_value = session2

    with (
        patch.object(stop_event2, "wait", side_effect=lambda sec: cooldown_waits.append(sec) or False),
        patch("util.csv_utils.time.monotonic", return_value=200.0),
    ):
      csv_utils.resolve_users_from_csv(
          manager2,
          ["one@example.com", "two@example.com"],
          stop_event=stop_event2,
          url="{GRAPH_BASE_URL}/users?$filter=mail eq '{cln}'",
      )
    self.assertTrue(len(cooldown_waits) >= 2)
    self.assertIsNotNone(real_wait)


if __name__ == "__main__":
  unittest.main()
