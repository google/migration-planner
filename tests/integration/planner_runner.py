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
"""Runs one Migration Planner scan without any clicks.

Not a test module. The test modules call run_planner().

The planners keep their scan flow in the UI classes, so this creates the
planner's window object (a display is required), sets its variables in code and
calls execute_migration_scan() directly. The dialogs in start_scan() are
skipped; the two things start_scan() does that the scan depends on are repeated
here (starting the run log, and copying widget values into the val_* settings).

Each scan runs in its own temporary folder, because the planner writes its
outputs/ and logs/ folders into the current folder.

Credentials are read from the environment (M365_TENANT_ID, M365_CLIENT_ID,
M365_CLIENT_SECRET).
"""

import contextlib
import glob
import io
import os
import queue
import sys
import time
import tkinter
import traceback
from typing import Any, Dict, List, Optional, Tuple

from tests.integration import harness
from tests.integration.harness import Workload

# The planner's packages (ui, util, core) are imported from the repository root.
if harness.REPO_ROOT not in sys.path:
  sys.path.insert(0, harness.REPO_ROOT)

# The value types of the planner's summary that the tests keep. The summary
# also holds large tables, which no test reads.
_SCALARS = (bool, int, float, str)
# How often and how long to wait when Microsoft throttles the certificate check.
_THROTTLE_ATTEMPTS = 4
_THROTTLE_WAIT_SECONDS = 60
# How much of what the planner printed is shown when a scan crashes.
_PRINTED_TAIL_CHARS = 2000


def _create_planner(workload: Workload):
  """Creates the planner's window object. This is what needs a display."""
  try:
    if workload is Workload.EXCHANGE:
      from ui.exchange_online_ui import MigrationEstimatorTool
      return MigrationEstimatorTool()
    if workload is Workload.CHAT:
      from ui.chats_ui import ChatMigrationEstimatorTool
      return ChatMigrationEstimatorTool()
    from ui.files_ui import FileMigrationEstimatorTool
    return FileMigrationEstimatorTool()
  except tkinter.TclError as e:
    raise AssertionError(
        "The planner could not create its window, which needs a display. On Linux without a desktop, "
        "run the tests under xvfb-run, for example: xvfb-run -a python3 -m unittest <test module>"
    ) from e


def _drain(log_queue: "queue.Queue") -> Tuple[List[str], Optional[Dict[str, Any]]]:
  """Reads what the scan reported.

  The planners do not raise when a scan fails. They put messages on a queue
  that the window normally reads: "error" messages, and one "complete" message
  with a summary when the scan finishes.

  Returns:
    The error messages, and the summary of a completed scan or None.
  """
  errors, result = [], None
  while True:
    try:
      message = log_queue.get_nowait()
    except queue.Empty:
      break
    if message.get("type") == "error":
      errors.append(str(message.get("message")))
    elif message.get("type") == "complete":
      summary = message.get("data") or {}
      result = {key: value for key, value in summary.items() if isinstance(value, _SCALARS)}
  return errors, result


def _check_certificate(shallow_ui_helpers, config, log) -> Tuple[bool, str]:
  """Runs the planner's certificate check, waiting out Microsoft throttling.

  The check raises instead of waiting when throttled, because in the UI a person
  retries. Here nobody is watching, so wait and try again a few times.

  Returns:
    Whether Microsoft accepted the certificate, and the planner's message.
  """
  for attempt in range(_THROTTLE_ATTEMPTS):
    try:
      return shallow_ui_helpers.validate_certificate_auth(config, log)
    except shallow_ui_helpers.ThrottledError as e:
      if attempt == _THROTTLE_ATTEMPTS - 1:
        return False, f"Still throttled after {_THROTTLE_ATTEMPTS} attempts: {e}"
      time.sleep(_THROTTLE_WAIT_SECONDS)


def _shallow_scan_certificate_check(config, log) -> Optional[Dict[str, Any]]:
  """Checks the certificate a Files shallow scan signs in with, before the scan.

  The planner's start_scan() does this check before it scans, so the runner
  does the same.

  Args:
    config: The Files planner's scan configuration.
    log: The function that writes a line to the planner's run log.

  Returns:
    None when this is not a shallow scan, which needs no certificate.
    Otherwise {"ok": bool, "detail": str}: whether the scan may go ahead, and
    the message that says why not.
  """
  if not getattr(config, "shallow_scan", False):
    return None
  from core import cert_auth
  from ui.files_shallow import shallow_ui_helpers
  # Without its files the planner would create a new certificate, which the
  # app registration does not know and Microsoft would reject. Say that the
  # files are missing instead.
  if not cert_auth.check_certificate_exists(tenant_id=config.tenant_id, client_id=config.client_ids[0]):
    detail = (
        "The certificate files are missing from certificate/<tenant>_<client>/. Put the registered "
        "certificate.pem and passkey.pfx there; see tests/integration/README.md."
    )
    return {"ok": False, "detail": detail}
  ok, detail = _check_certificate(shallow_ui_helpers, config, log)
  return {"ok": ok, "detail": str(detail)}


def _scan(workload: Workload, input_csv_path: str, options: Dict[str, Any]) -> Dict[str, Any]:
  """Creates the planner, fills it in, runs the scan and collects what happened.

  Must be called inside harness.work_folder(): the planner writes its files
  into the current folder.

  Returns:
    The fields of harness.PlannerRun, before placeholders are applied.
  """
  from util import run_logger

  app = _create_planner(workload)
  try:
    # Fill in the screen the way a user would: credentials, and "Upload CSV".
    app.tenant_id.set(os.environ[harness.TENANT_ID_ENV])
    app.client_ids.set(os.environ[harness.CLIENT_ID_ENV])
    app.client_secrets.set(os.environ[harness.CLIENT_SECRET_ENV])
    app.user_source.set("csv")
    app.user_csv_path.set(input_csv_path)
    for name, value in options.items():
      variable = getattr(app, name, None)
      if not isinstance(variable, tkinter.Variable):
        raise ValueError(f"'{name}' is not a setting of the {workload.value} planner.")
      variable.set(value)

    # start_scan() copies each widget value into a val_<name> attribute before
    # the scan thread starts. Only the Files planner reads them.
    for name, variable in list(vars(app).items()):
      if isinstance(variable, tkinter.Variable):
        setattr(app, "val_" + name, variable.get())

    run_logger.start_run(workload.value)
    certificate_check = None
    if workload is Workload.FILES:
      config = app._get_scan_configuration()
      certificate_check = _shallow_scan_certificate_check(config, run_logger.log)
      # Do not scan with a certificate that failed its check.
      if certificate_check is None or certificate_check["ok"]:
        app.execute_migration_scan(config)
    else:
      app.execute_migration_scan()

    errors, result = _drain(app.log_queue)
    # The planner writes each scan's files to outputs/<timestamp>/.
    run_dirs = sorted(d for d in glob.glob(os.path.join("outputs", "*")) if os.path.isdir(d))
    log_file = run_logger.current_log_path()
    return {
        "errors": errors,
        "result": result,
        "output_dir": os.path.abspath(run_dirs[-1]) if run_dirs else None,
        "certificate_check": certificate_check,
        "log_file": os.path.abspath(log_file) if log_file else None,
    }
  finally:
    run_logger.end_run()  # Closes this scan's run log, so the next scan starts its own.
    app.destroy()


def run_planner(
    workload: Workload, input_csv_path: str, options: Optional[Dict[str, Any]] = None
) -> harness.PlannerRun:
  """Runs one scan and returns what it produced.

  Args:
    workload: The planner to run.
    input_csv_path: The CSV to start the scan with, from harness.input_csv().
      The planner is given it unchanged, as if a person had uploaded it.
    options: Planner settings to change, by variable name, for example
      {"shallow_scan": True}.

  Raises:
    AssertionError: the planner's window could not be created, or the scan
      crashed.
  """
  redact = harness.redactor(input_csv_path)
  # The planner prints some of its failures to the terminal. CI logs are
  # public, so what it prints is held back, and is shown only with
  # placeholders, when the scan crashes.
  printed = io.StringIO()
  try:
    with harness.work_folder(workload), contextlib.redirect_stdout(printed), contextlib.redirect_stderr(printed):
      outcome = _scan(workload, os.path.abspath(input_csv_path), options or {})
  except AssertionError:
    raise
  except Exception:  # pylint: disable=broad-except
    report = traceback.format_exc() + printed.getvalue()[-_PRINTED_TAIL_CHARS:]
    # "from None" keeps the original error, which has no placeholders, out of the output.
    raise AssertionError(f"The {workload.value} scan crashed:\n{redact(report)}") from None

  certificate_check = outcome["certificate_check"]
  if certificate_check:
    # The check's message can name the tenant, so it gets placeholders too.
    certificate_check = {**certificate_check, "detail": redact(certificate_check["detail"])}
  return harness.PlannerRun(
      errors=[redact(error) for error in outcome["errors"]],
      result=outcome["result"],
      output_dir=outcome["output_dir"],
      certificate_check=certificate_check,
      log_file=outcome["log_file"],
      redact=redact,
  )
