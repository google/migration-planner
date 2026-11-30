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

The tests need credentials in environment variables and a scan inputs file;
see tests/integration/README.md.
"""

import atexit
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
# Environment variable naming the scan inputs file, and the file used without it.
SCAN_INPUTS_ENV = "MP_IT_SCAN_INPUTS"
DEFAULT_SCAN_INPUTS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "scan_inputs.json")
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
# Time limit for a scan whose case does not set "timeout_seconds".
_DEFAULT_TIMEOUT_SECONDS = 600
# The planner logs a failure for one mailbox, site or team with one of these
# prefixes and carries on, so the scan still reports completion.
_LOG_PROBLEM_PATTERN = re.compile(r"\[(ERROR|WARNING)\]")
# The planners name their batch files Batch1.csv, Batch2.csv and so on, and
# name the batch "Batch 1", "Batch 2" in the report's Suggested Batch column.
_BATCH_FILE_PATTERN = re.compile(r"^Batch(\d+)\.csv$")
_BATCH_NAME_PATTERN = re.compile(r"^Batch (\d+)$")
SUGGESTED_BATCH_COLUMN = "Suggested Batch"
# "utf-8-sig" also reads plain UTF-8, and drops the marker some Windows tools
# put at the start of a file, which would otherwise end up in the first header.
_CSV_ENCODING = "utf-8-sig"


class Workload(enum.Enum):
  """The planners the tests can run.

  The value is the planner's name in the scan inputs file and in the
  description of a scan that is passed to planner_runner.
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


def load_scan_inputs() -> Dict[str, Any]:
  """Returns the contents of the scan inputs file, or {} when there is none.

  The file says what each planner should scan. Its location comes from
  MP_IT_SCAN_INPUTS; see scan_inputs.example.json for the layout.
  """
  path = os.environ.get(SCAN_INPUTS_ENV) or DEFAULT_SCAN_INPUTS
  if not os.path.exists(path):
    return {}
  with open(path, encoding="utf-8") as f:
    return json.load(f)


def credentials(workload: Workload) -> Optional[Dict[str, str]]:
  """Returns the TENANT_ID, CLIENT_ID and CLIENT_SECRET to use, or None.

  They are read from M365_TENANT_ID, M365_CLIENT_ID and M365_CLIENT_SECRET.
  A planner can be given its own, for when one tenant cannot serve all three:
  M365_EXCHANGE_TENANT_ID and so on take precedence for that planner.
  """
  for prefix in (f"M365_{workload.name}_", "M365_"):
    values = {name: os.environ.get(prefix + name, "") for name in _CREDENTIAL_NAMES}
    if all(values.values()):
      return values
  return None


def scan_case(workload: Workload, sub_case: Optional[str] = None) -> Dict[str, Any]:
  """Returns what a test should scan, from the scan inputs file.

  Args:
    workload: The planner under test. Selects the section of the file.
    sub_case: The section inside that one, for a planner that has more than
      one. Only Files has: "sharepoint_site" or "onedrive_user". Leave it out
      for Exchange and Chat.

  Returns:
    The case: its "input" (the header and rows of the CSV given to the
    planner), and optionally "options" and "timeout_seconds".

  Raises:
    AssertionError: the credentials are not set. The tests cannot run without
      them, so this fails the test.
    unittest.SkipTest: the file has no such section. A tenant can lack a
      workload, for example have no SharePoint licence, and the tests for the
      other workloads should still run.
  """
  if credentials(workload) is None:
    raise AssertionError(
        f"Set M365_TENANT_ID, M365_CLIENT_ID and M365_CLIENT_SECRET to run the {workload.value} tests."
    )
  case = load_scan_inputs().get(workload.value)
  if sub_case:
    case = (case or {}).get(sub_case)
  if not case:
    where = " > ".join(filter(None, (workload.value, sub_case)))
    raise unittest.SkipTest(f"No '{where}' section in the scan inputs file.")
  return case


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
    case: Dict[str, Any],
    options: Optional[Dict[str, Any]] = None,
    client_secret: Optional[str] = None,
    certificate_root: Optional[str] = None,
    require_certificate: bool = False,
) -> PlannerRun:
  """Runs one scan in a separate process and returns what it produced.

  Args:
    workload: The planner to run.
    case: A case from scan_case(). Its "input", "options" and
      "timeout_seconds" are used.
    options: Planner settings by variable name, for example
      {"shallow_scan": True}. They are applied on top of the case's options.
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
      "input": case["input"],
      "options": {**case.get("options", {}), **(options or {})},
      "certificate_root": certificate_root,
      "require_certificate": require_certificate,
  }
  if spec["options"].get("shallow_scan") and not certificate_root:
    _restore_certificate(workload)
  timeout_seconds = case.get("timeout_seconds", _DEFAULT_TIMEOUT_SECONDS)
  return _run_child(PLANNER_RUNNER, workload, spec, timeout_seconds, client_secret)


def _restore_certificate(workload: Workload) -> None:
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
  creds = credentials(workload)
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
    timeout_seconds: int,
    client_secret: Optional[str] = None,
) -> PlannerRun:
  """Runs a runner module in its own process and folder and returns its outcome.

  The runner is started as `python -m <runner_module>` in a new temporary
  folder, with the credentials in M365_* environment variables. It reads the
  description of the scan from spec.json in that folder and writes a JSON
  object to result.json there; see planner_runner for the keys. The planner
  also writes its outputs/ and logs/ folders into that folder.

  Raises:
    AssertionError: the scan ran over its time limit, wrote no result, or
      crashed.
  """
  work_dir = tempfile.mkdtemp(prefix=f"mp_it_{workload.value}_")
  _work_dirs.append(work_dir)
  with open(os.path.join(work_dir, "spec.json"), "w", encoding="utf-8") as f:
    json.dump(spec, f)
  result_path = os.path.join(work_dir, "result.json")

  creds = credentials(workload)
  env = dict(os.environ)
  for name, value in creds.items():
    env["M365_" + name] = value
  if client_secret:
    env["M365_CLIENT_SECRET"] = client_secret
  # Lets the runner import the planner's packages from the repository.
  env["PYTHONPATH"] = REPO_ROOT + os.pathsep + env.get("PYTHONPATH", "")
  # The planners print characters that the default Windows encoding lacks.
  env["PYTHONIOENCODING"] = "utf-8"
  # CI logs are public, so nothing the planner wrote is printed as it is.
  redact = redaction.build(creds, [row[0] for row in spec["input"]["rows"]], secrets=[client_secret])

  command = _display_command() + [sys.executable, "-m", runner_module]
  try:
    completed = subprocess.run(
        command, cwd=work_dir, env=env, timeout=timeout_seconds,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False,
        encoding="utf-8", errors="replace",
    )
  except subprocess.TimeoutExpired as e:
    raise AssertionError(f"The {workload.value} scan did not finish within {timeout_seconds}s.") from e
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
  def counts(values):
    result = {}
    for value in values:
      result[str(value).lower()] = result.get(str(value).lower(), 0) + 1
    return result

  found_counts, expected_counts = counts(found), counts(expected)
  problems = []
  for value in sorted(set(found_counts) | set(expected_counts)):
    if found_counts.get(value, 0) != expected_counts.get(value, 0):
      problems.append(
          f"{_safe_name(run, value)}: expected {expected_counts.get(value, 0)} time(s),"
          f" found {found_counts.get(value, 0)}"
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
