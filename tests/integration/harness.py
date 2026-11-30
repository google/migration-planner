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
"""Shared helpers for the live integration tests.

These tests run the real Migration Planner against a real Microsoft 365 tenant.
A test asks run_planner() for a scan. The scan runs in a separate process
(planner_runner), which creates the planner, runs it and writes what happened
to a file. The helpers here start that process, read the file back, and check
the planner's report, batch files and run log.

The tests need credentials in environment variables and a folder of input CSV
files; see tests/integration/README.md.
"""

import atexit
import collections
import csv
import dataclasses
import enum
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from typing import Any, Callable, Dict, Iterable, List, Optional

from tests.integration import redaction

# The folder that holds the planner's code: two levels above this file.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# Environment variable naming the folder that holds the input CSV files below.
INPUT_DIR_ENV = "MP_IT_INPUT_DIR"
# The CSV file each scan is started with. It is the file a person would choose
# with "Upload CSV", and it names one user or one site.
# tests/integration/example_inputs/ has an example of each.
EXCHANGE_INPUT = "exchange_input.csv"
CHAT_INPUT = "chat_input.csv"
SHAREPOINT_INPUT = "files_sharepoint_input.csv"
ONEDRIVE_INPUT = "files_onedrive_input.csv"
# Environment variable naming a folder that holds the certificate files below.
# Shallow scan signs in with them; see _restore_certificate().
CERTIFICATE_DIR_ENV = "MP_IT_CERTIFICATE_DIR"
_CERTIFICATE_FILES = ("certificate.pem", "passkey.pfx")
# Set this environment variable to keep the scans' output folders for debugging.
KEEP_FILES_ENV = "MP_IT_KEEP_FILES"
# The module that runs one planner scan in its own process.
PLANNER_RUNNER = "tests.integration.planner_runner"
# The credentials are read from M365_TENANT_ID, M365_CLIENT_ID and M365_CLIENT_SECRET.
_CREDENTIAL_NAMES = ("TENANT_ID", "CLIENT_ID", "CLIENT_SECRET")
# Time limit for one scan. A scan of one small user or site takes about a
# minute; the limit only stops a scan that hangs.
_SCAN_TIMEOUT_SECONDS = 1200
# The planner logs a failure for one mailbox, site or team with one of these
# prefixes and carries on, so the scan still reports completion.
_LOG_PROBLEM_PATTERN = re.compile(r"\[(ERROR|WARNING)\]")
# The planners name their batch files Batch1.csv, Batch2.csv and so on, and
# name the batch "Batch 1", "Batch 2" in the report's Suggested Batch column.
_BATCH_FILE_PATTERN = re.compile(r"^Batch(\d+)\.csv$")
_BATCH_NAME_PATTERN = re.compile(r"^Batch (\d+)$")
# The report column that names the batch of each row.
SUGGESTED_BATCH_COLUMN = "Suggested Batch"
# "utf-8-sig" also reads plain UTF-8, and drops the marker some Windows tools
# put at the start of a file, which would otherwise end up in the first header.
_CSV_ENCODING = "utf-8-sig"


class Workload(enum.Enum):
  """The planners the tests can run.

  The value is the planner's name in the description of a scan that is passed
  to planner_runner.
  """

  EXCHANGE = "exchange"
  CHAT = "chat"
  FILES = "files"


@dataclasses.dataclass(frozen=True)
class PlannerRun:
  """What one scan produced.

  Attributes:
    errors: The error messages the planner reported. Empty for a healthy scan.
    result: The planner's summary of a completed scan, or None when the scan
      did not complete.
    output_dir: The folder the planner wrote its report and batch files to, or
      None when it wrote nothing.
    certificate_check: For a shallow scan, the outcome of the planner's
      certificate check as {"ok": bool, "detail": str}. None for other scans.
    log_file: The planner's run log.
    redact: Replaces the tenant, user and site in a text with placeholders. The
      errors and the certificate detail above have been through it; use it for
      anything else a test prints.
  """

  errors: List[str]
  result: Optional[Dict[str, Any]]
  output_dir: Optional[str]
  certificate_check: Optional[Dict[str, Any]]
  log_file: Optional[str] = None
  redact: Callable[[str], str] = dataclasses.field(default=str, compare=False)

  def find_file(self, prefix: str) -> str:
    """Returns the one file in the output folder whose name starts with prefix.

    The planner puts a timestamp in its file names, for example
    user_report_20260101_120000.csv, so the full name is not known in advance.
    """
    matches = [name for name in os.listdir(self.output_dir) if name.startswith(prefix)]
    if len(matches) != 1:
      raise AssertionError(f"Expected one '{prefix}*' file in the output folder, found {len(matches)}.")
    return os.path.join(self.output_dir, matches[0])


def read_csv(path: str) -> List[Dict[str, str]]:
  """Returns the rows of a CSV file, each as a dictionary keyed by column name."""
  with open(path, newline="", encoding=_CSV_ENCODING) as f:
    return list(csv.DictReader(f))


def csv_header(path: str) -> List[str]:
  """Returns the column names of a CSV file, in order."""
  with open(path, newline="", encoding=_CSV_ENCODING) as f:
    return next(csv.reader(f))


def _first_column(path: str) -> List[str]:
  """Returns the first value of every row below the header of a CSV file.

  In an input CSV that is the user or site to scan.
  """
  with open(path, newline="", encoding=_CSV_ENCODING) as f:
    return [row[0] for row in list(csv.reader(f))[1:] if row]


def credentials() -> Optional[Dict[str, str]]:
  """Returns the TENANT_ID, CLIENT_ID and CLIENT_SECRET to use, or None.

  They are read from M365_TENANT_ID, M365_CLIENT_ID and M365_CLIENT_SECRET.
  None means at least one of the three is not set.
  """
  values = {name: os.environ.get("M365_" + name, "") for name in _CREDENTIAL_NAMES}
  return values if all(values.values()) else None


def input_csv(workload: Workload, file_name: str) -> str:
  """Returns the path of the CSV file a test starts its scan with.

  The file is looked up in the folder named by MP_IT_INPUT_DIR.

  Args:
    workload: The planner under test. Only used to name it in the message
      when the credentials are not set.
    file_name: One of the *_INPUT file names above.

  Raises:
    AssertionError: the credentials or MP_IT_INPUT_DIR are not set. The tests
      cannot run without them, so this fails the test.
    unittest.SkipTest: the folder has no such file. A tenant can lack a
      workload, for example have no SharePoint licence. Leaving that file out
      lets the tests for the other workloads still run.
  """
  if credentials() is None:
    raise AssertionError(
        f"Set M365_TENANT_ID, M365_CLIENT_ID and M365_CLIENT_SECRET to run the {workload.value} tests."
    )
  folder = os.environ.get(INPUT_DIR_ENV)
  if not folder or not os.path.isdir(folder):
    raise AssertionError(f"Set {INPUT_DIR_ENV} to the folder that holds the input CSV files.")
  path = os.path.join(os.path.abspath(folder), file_name)
  if not os.path.exists(path):
    raise unittest.SkipTest(f"No {file_name} in the {INPUT_DIR_ENV} folder.")
  return path


def _display_command() -> List[str]:
  """Returns the command prefix that gives the planner a display.

  The planner creates a window object, which needs a display. On Linux,
  xvfb-run provides a virtual one, so no window appears on screen. Windows and
  macOS use the desktop and need no prefix.
  """
  xvfb = shutil.which("xvfb-run")
  if xvfb:
    return [xvfb, "-a"]
  if os.environ.get("DISPLAY") or sys.platform in ("win32", "darwin"):
    return []
  raise AssertionError("The planner tests need a display: install xvfb or set DISPLAY.")


def run_planner(
    workload: Workload,
    input_csv_path: str,
    options: Optional[Dict[str, Any]] = None,
    client_secret: Optional[str] = None,
    certificate_root: Optional[str] = None,
    require_certificate: bool = False,
) -> PlannerRun:
  """Runs one scan in a separate process and returns what it produced.

  Args:
    workload: The planner to run.
    input_csv_path: The CSV to start the scan with, from input_csv(). The
      planner is given it unchanged, as if a person had uploaded it.
    options: Planner settings to change, by variable name, for example
      {"shallow_scan": True}.
    client_secret: Used in place of the real client secret, to test how a wrong
      one is handled.
    certificate_root: Folder the planner keeps its certificate folder in, in
      place of the repository root. Lets a test check certificate handling
      without touching the registered certificate.
    require_certificate: Stop a shallow scan when the certificate files are
      missing, instead of letting the planner create new ones.
  """
  spec = {
      "workload": workload.value,
      "options": options or {},
      "certificate_root": certificate_root,
      "require_certificate": require_certificate,
  }
  if spec["options"].get("shallow_scan") and not certificate_root:
    _restore_certificate()
  return _run_child(PLANNER_RUNNER, workload, spec, input_csv_path, client_secret)


def _restore_certificate() -> None:
  """Copies the registered certificate into the place the planner reads it from.

  Shallow scan signs in with a certificate that was uploaded to the app
  registration once. The planner keeps it under certificate/<tenant>_<client>/,
  which is not checked in, so a clean checkout has none. When
  MP_IT_CERTIFICATE_DIR names a folder holding certificate.pem and passkey.pfx,
  they are copied there before the scan.
  """
  source = os.environ.get(CERTIFICATE_DIR_ENV)
  if not source:
    return
  creds = credentials()
  target = os.path.join(REPO_ROOT, "certificate", f"{creds['TENANT_ID']}_{creds['CLIENT_ID']}")
  os.makedirs(target, exist_ok=True)
  for name in _CERTIFICATE_FILES:
    path = os.path.join(target, name)
    if not os.path.exists(path):
      _restored_files.append(path)  # Only files the tests put there are removed afterwards.
    shutil.copyfile(os.path.join(source, name), path)


# What the tests wrote during this session, for _clean_up(): the folder each
# scan ran in, and the certificate files copied by _restore_certificate().
_work_dirs: List[str] = []
_restored_files: List[str] = []


def _clean_up() -> None:
  """Removes what the tests wrote: scan outputs and logs, and restored certificate files.

  They name the tenant, user and site, and the certificate files hold a private
  key, so they are not left behind. Set MP_IT_KEEP_FILES=1 to keep them when
  debugging locally.
  """
  if os.environ.get(KEEP_FILES_ENV):
    return
  for work_dir in _work_dirs:
    shutil.rmtree(work_dir, ignore_errors=True)
  for path in _restored_files:
    try:
      os.remove(path)
      os.rmdir(os.path.dirname(path))  # Fails, as intended, unless the folder is now empty.
    except OSError:
      pass


# Runs once, when the test session ends.
atexit.register(_clean_up)


def _run_child(
    runner_module: str,
    workload: Workload,
    spec: Dict[str, Any],
    input_csv_path: str,
    client_secret: Optional[str] = None,
) -> PlannerRun:
  """Runs a runner module in its own process and folder and returns its outcome.

  The runner is started as `python -m <runner_module>` in a new temporary
  folder. It reads the credentials from the same M365_* environment variables
  as the tests. In that folder it finds the description of the scan in
  spec.json and a copy of the input CSV as input.csv, and it writes a JSON
  object to result.json; see planner_runner for the keys. The planner also
  writes its outputs/ and logs/ folders there.

  Raises:
    AssertionError: the scan ran over its time limit, wrote no result, or
      crashed.
  """
  work_dir = tempfile.mkdtemp(prefix=f"mp_it_{workload.value}_")
  _work_dirs.append(work_dir)
  with open(os.path.join(work_dir, "spec.json"), "w", encoding="utf-8") as f:
    json.dump(spec, f)
  shutil.copyfile(input_csv_path, os.path.join(work_dir, "input.csv"))
  result_path = os.path.join(work_dir, "result.json")

  creds = credentials()
  # The runner gets a copy of this process's environment, which holds the
  # credentials, with the client secret swapped when a test supplies one.
  env = dict(os.environ)
  if client_secret:
    env["M365_CLIENT_SECRET"] = client_secret
  # Lets the runner import the planner's packages from the repository.
  env["PYTHONPATH"] = REPO_ROOT + os.pathsep + env.get("PYTHONPATH", "")
  # The planners print characters that the default Windows encoding lacks.
  env["PYTHONIOENCODING"] = "utf-8"
  # CI logs are public, so nothing the planner wrote is printed as it is.
  redact = redaction.build(creds, _first_column(input_csv_path), secrets=[client_secret])

  command = _display_command() + [sys.executable, "-m", runner_module]
  try:
    completed = subprocess.run(
        command, cwd=work_dir, env=env, timeout=_SCAN_TIMEOUT_SECONDS,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False,
        encoding="utf-8", errors="replace",
    )
  except subprocess.TimeoutExpired as e:
    raise AssertionError(f"The {workload.value} scan did not finish within {_SCAN_TIMEOUT_SECONDS}s.") from e
  if not os.path.exists(result_path):
    tail = redact((completed.stdout or "")[-2000:])
    raise AssertionError(f"The {workload.value} scan wrote no result (exit {completed.returncode}).\n{tail}")
  with open(result_path, encoding="utf-8") as f:
    outcome = json.load(f)
  if "crash" in outcome:
    raise AssertionError(f"The {workload.value} scan crashed:\n{redact(outcome['crash'])}")

  # For a shallow scan the runner recorded the outcome of the planner's
  # certificate check, which it ran before the scan. The check's message can
  # name the tenant, so it gets placeholders like everything else.
  certificate_check = outcome.get("certificate_check")
  if certificate_check:
    certificate_check = {**certificate_check, "detail": redact(certificate_check.get("detail", ""))}
  return PlannerRun(
      errors=[redact(error) for error in outcome.get("errors", [])],
      result=outcome.get("result"),
      output_dir=outcome.get("output_dir"),
      certificate_check=certificate_check,
      log_file=outcome.get("log_file"),
      redact=redact,
  )


def log_problems(run: PlannerRun) -> List[str]:
  """Returns the error and warning lines from the planner's run log, redacted.

  A failure for a single entry (a mailbox that was not found, a library that
  could not be read, a licence count that could not be fetched) does not stop
  the scan or reach its error queue. It is only written to the log.
  """
  if not run.log_file or not os.path.exists(run.log_file):
    raise AssertionError("The planner wrote no run log.")
  with open(run.log_file, encoding="utf-8", errors="replace") as f:
    return [run.redact(line.strip()) for line in f if _LOG_PROBLEM_PATTERN.search(line)]


def _safe_name(run: PlannerRun, entry: str) -> str:
  """Returns a name for an entry that is safe to print: a placeholder."""
  shown = run.redact(entry)
  return shown if shown != entry else redaction.OTHER


def entry_problems(run: PlannerRun, found: Iterable[str], expected: Iterable[str]) -> List[str]:
  """Describes how the entries a planner wrote differ from the ones it was given.

  Each expected entry must be found exactly once, and nothing else. Entries are
  compared without regard to case, and are named by placeholder only, so the
  result is safe to print.
  """
  # How many times each entry occurs. A Counter gives 0 for an entry it lacks.
  found_counts = collections.Counter(str(value).lower() for value in found)
  expected_counts = collections.Counter(str(value).lower() for value in expected)
  problems = []
  for value in sorted(set(found_counts) | set(expected_counts)):
    if found_counts[value] != expected_counts[value]:
      problems.append(
          f"{_safe_name(run, value)}: expected {expected_counts[value]} time(s), found {found_counts[value]}"
      )
  return problems


def batch_file_problems(run: PlannerRun, folder: str, header: List[str]) -> List[str]:
  """Describes what is wrong with the batch CSVs: none written, or a wrong header.

  Args:
    run: The scan.
    folder: The folder inside the output folder that holds the batch files.
    header: The column names every batch file must have.
  """
  folder_path = os.path.join(run.output_dir, folder)
  if not os.path.isdir(folder_path):
    return [f"The '{folder}' folder was not written."]
  names = sorted(name for name in os.listdir(folder_path) if _BATCH_FILE_PATTERN.match(name))
  if not names:
    return [f"No batch file was written to '{folder}'."]
  problems = []
  for name in names:
    found = csv_header(os.path.join(folder_path, name))
    if found != header:
      problems.append(f"{name}: expected header {header}, found {found}")
  return problems


def suggested_batch_problems(
    run: PlannerRun, report_rows: List[Dict[str, str]], entry_column: str, folder: str, batch_column: str
) -> List[str]:
  """Describes report rows whose suggested batch is missing or does not hold them.

  Every row of the report must name a batch in its Suggested Batch column, and
  the file of that batch ("Batch 1" is Batch1.csv) must list the row's entry.

  Args:
    run: The scan.
    report_rows: The rows of the planner's report.
    entry_column: The report column that identifies a row, for example "Email Id".
    folder: The folder inside the output folder that holds the batch files.
    batch_column: The batch file column that lists the entries.
  """
  problems = []
  for row in report_rows:
    entry = row[entry_column]
    match = _BATCH_NAME_PATTERN.match(row.get(SUGGESTED_BATCH_COLUMN) or "")
    if not match:
      problems.append(f"{_safe_name(run, entry)}: the report suggests no batch.")
      continue
    file_name = f"Batch{match.group(1)}.csv"
    path = os.path.join(run.output_dir, folder, file_name)
    if not os.path.exists(path):
      problems.append(f"{_safe_name(run, entry)}: {file_name} was not written.")
    elif entry.lower() not in [member[batch_column].lower() for member in read_csv(path)]:
      problems.append(f"{_safe_name(run, entry)}: not listed in {file_name}.")
  return problems
