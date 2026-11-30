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
A test asks planner_runner.run_planner() for a scan, and gets back a PlannerRun
that says what the scan produced. The helpers here find the credentials and the
input CSV, give each scan its own folder, and check the planner's report, batch
files and run log.

Nothing here depends on the planner itself; planner_runner does.

The tests need credentials in environment variables and input CSV files in
tests/integration/inputs/; see tests/integration/README.md.
"""

import atexit
import collections
import contextlib
import csv
import dataclasses
import enum
import os
import re
import shutil
import tempfile
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional

from tests.integration import redaction

# The folder that holds the planner's code: two levels above this file.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# The folder the tests read the input CSV files below from. It is listed in
# .gitignore, because the files name the test tenant.
INPUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "inputs")
# The CSV file each scan is started with. It is the file a person would choose
# with "Upload CSV", and it names one user or one site.
# tests/integration/example_inputs/ has an example of each.
EXCHANGE_INPUT = "exchange_input.csv"
CHAT_INPUT = "chat_input.csv"
SHAREPOINT_INPUT = "files_sharepoint_input.csv"
ONEDRIVE_INPUT = "files_onedrive_input.csv"
# Set this environment variable to keep the scans' output folders for debugging.
KEEP_FILES_ENV = "MP_IT_KEEP_FILES"
# The environment variables that hold the test app's credentials.
TENANT_ID_ENV = "M365_TENANT_ID"
CLIENT_ID_ENV = "M365_CLIENT_ID"
CLIENT_SECRET_ENV = "M365_CLIENT_SECRET"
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

  The value is the planner's name in the tests' messages and in the name of
  its run log.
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
  values = {
      "TENANT_ID": os.environ.get(TENANT_ID_ENV, ""),
      "CLIENT_ID": os.environ.get(CLIENT_ID_ENV, ""),
      "CLIENT_SECRET": os.environ.get(CLIENT_SECRET_ENV, ""),
  }
  return values if all(values.values()) else None


def input_csv(workload: Workload, file_name: str) -> str:
  """Returns the path of the CSV file a test starts its scan with.

  The file is looked up in tests/integration/inputs/ (INPUT_DIR).

  Args:
    workload: The planner under test. Only used to name it in the messages.
    file_name: One of the *_INPUT file names above.

  Raises:
    AssertionError: the credentials are not set, or the folder does not hold
      the file. The tests cannot run without them, so this fails the test. To
      run the tests of one planner only, run its test module by name.
  """
  if credentials() is None:
    raise AssertionError(
        f"The {workload.value} tests need the test app's credentials. Set the environment variables "
        f"{TENANT_ID_ENV}, {CLIENT_ID_ENV} and {CLIENT_SECRET_ENV}."
    )
  path = os.path.join(INPUT_DIR, file_name)
  if not os.path.exists(path):
    raise AssertionError(
        f"The {workload.value} tests need tests/integration/inputs/{file_name}. Copy "
        f"tests/integration/example_inputs/{file_name} there and replace its entry."
    )
  return path


# The temporary folder of each scan run in this session, for _clean_up().
_work_dirs: List[str] = []


def _clean_up() -> None:
  """Removes the scans' temporary folders, with the planner's outputs and logs.

  They name the tenant, user and site, so they are not left behind. Set
  MP_IT_KEEP_FILES=1 to keep them when debugging locally.
  """
  if os.environ.get(KEEP_FILES_ENV):
    return
  for work_dir in _work_dirs:
    shutil.rmtree(work_dir, ignore_errors=True)


# Runs once, when the test session ends.
atexit.register(_clean_up)


@contextlib.contextmanager
def work_folder(workload: Workload) -> Iterator[str]:
  """Makes a new temporary folder the current folder while a scan runs.

  The planner writes its outputs/, logs/ and data/ folders into the current
  folder. Giving each scan its own keeps them out of the repository and apart
  from the other scans. The folder is removed when the test session ends.

  Yields:
    The path of the temporary folder.
  """
  work_dir = tempfile.mkdtemp(prefix=f"mp_it_{workload.value}_")
  _work_dirs.append(work_dir)
  previous_dir = os.getcwd()
  os.chdir(work_dir)
  try:
    yield work_dir
  finally:
    os.chdir(previous_dir)


def redactor(input_csv_path: str) -> Callable[[str], str]:
  """Returns the function that replaces tenant details in a text with placeholders.

  CI logs are public, so nothing the planner wrote is printed as it is. The
  function hides the credentials, and the users or sites named in the input CSV.
  """
  return redaction.build(credentials(), _first_column(input_csv_path))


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
