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
"""Runs one Migration Planner scan without any clicks, in its own process.

Started by tests.integration.harness. Not a test module.

The planners keep their scan flow in the UI classes, so this creates the
planner's window object (a display is required), sets its variables in code and
calls execute_migration_scan() directly. The dialogs in start_scan() are
skipped; the two things start_scan() does that the scan depends on are repeated
here (starting the run log, and copying widget values into the val_* settings).

Usage, from the folder that holds spec.json:
  python -m tests.integration.planner_runner

The scan is described by spec.json in the current folder, and the outcome is
written to result.json next to it. The names are fixed, so no file path is
taken from the command line.

spec.json holds:
  workload: "exchange", "chat" or "files".
  input: the "header" and "rows" of the CSV to give the planner.
  options: planner settings to change, by variable name.
  certificate_root, require_certificate: see harness.run_planner().

result.json holds:
  errors: the error messages the planner reported.
  result: the planner's summary of a completed scan, or null.
  output_dir: the folder the planner wrote its files to, or null.
  log_file: the planner's run log.
  certificate_check: for a shallow scan, {"ok": bool, "detail": str}.
or, when the runner itself failed:
  crash: the traceback.

Credentials are read from the environment (M365_TENANT_ID, M365_CLIENT_ID,
M365_CLIENT_SECRET) and are never written to the result file.
"""

import csv
import glob
import json
import os
import queue
import sys
import time
import tkinter
import traceback
from typing import Any, Dict, Tuple

from tests.integration.harness import Workload

# The files this runner reads and writes, in the current folder.
SPEC_FILE = "spec.json"
RESULT_FILE = "result.json"
# Set in CI: a shallow scan stops when the certificate files are missing,
# instead of letting the planner create a new, unregistered certificate.
REQUIRE_CERTIFICATE_ENV = "MP_IT_REQUIRE_CERTIFICATE"
# The value types of the planner's summary that can be written to JSON.
_SCALARS = (bool, int, float, str)
# How often and how long to wait when Microsoft throttles the certificate check.
_THROTTLE_ATTEMPTS = 4
_THROTTLE_WAIT_SECONDS = 60


def _known_workload(name: Any) -> Workload:
  """Returns the planner named in the spec, or raises for an unknown name.

  The planner's name becomes part of its log file name, so the text from the
  spec file is never used as it is: the result is one of the fixed Workload
  members.
  """
  for workload in Workload:
    if name == workload.value:
      return workload
  raise ValueError(f"Unknown workload: {name!r}")


def _create_planner(workload: Workload):
  """Creates the planner's window object. This is what needs a display."""
  if workload is Workload.EXCHANGE:
    from ui.exchange_online_ui import MigrationEstimatorTool
    return MigrationEstimatorTool()
  if workload is Workload.CHAT:
    from ui.chats_ui import ChatMigrationEstimatorTool
    return ChatMigrationEstimatorTool()
  from ui.files_ui import FileMigrationEstimatorTool
  return FileMigrationEstimatorTool()


def _write_input_csv(spec: Dict[str, Any]) -> str:
  """Writes the CSV the planner is given, as if a user had uploaded it."""
  path = os.path.abspath("input.csv")
  with open(path, "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(spec["input"]["header"])
    writer.writerows(spec["input"]["rows"])
  return path


def _drain(log_queue: "queue.Queue") -> Dict[str, Any]:
  """Reads what the scan reported.

  The planners do not raise when a scan fails. They put messages on a queue
  that the window normally reads: "error" messages, and one "complete" message
  with a summary when the scan finishes.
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
  return {"errors": errors, "result": result}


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


def run(spec: Dict[str, Any]) -> Dict[str, Any]:
  """Runs the scan described by spec and returns the contents of result.json."""
  from util import run_logger

  secret = os.environ["M365_CLIENT_SECRET"]
  workload = _known_workload(spec.get("workload"))
  app = _create_planner(workload)

  # Fill in the screen the way a user would: credentials, and "Upload CSV".
  app.tenant_id.set(os.environ["M365_TENANT_ID"])
  app.client_ids.set(os.environ["M365_CLIENT_ID"])
  app.client_secrets.set(secret)
  app.user_source.set("csv")
  app.user_csv_path.set(_write_input_csv(spec))
  for name, value in spec.get("options", {}).items():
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
  outcome: Dict[str, Any] = {"certificate_check": None, "errors": [], "result": None}

  if workload is Workload.FILES:
    config = app._get_scan_configuration()
    if getattr(config, "shallow_scan", False):
      # Shallow scan signs in with a certificate. start_scan() checks it before
      # the scan, so do the same, and do not scan if the check fails.
      from core import cert_auth
      from ui.files_shallow import shallow_ui_helpers
      if spec.get("certificate_root"):
        cert_auth.get_project_root = lambda: spec["certificate_root"]
      # Without its files the planner would create a new certificate, which the
      # app registration does not know. Where one is required, say so instead.
      required = spec.get("require_certificate") or os.environ.get(REQUIRE_CERTIFICATE_ENV)
      if required and not cert_auth.check_certificate_exists(
          tenant_id=config.tenant_id, client_id=config.client_ids[0]
      ):
        detail = (
            "The certificate files are missing from certificate/<tenant>_<client>/. Set "
            "MP_IT_CERTIFICATE_DIR to the folder that holds the registered certificate.pem and passkey.pfx."
        )
        outcome["certificate_check"] = {"ok": False, "detail": detail}
        return outcome
      ok, detail = _check_certificate(shallow_ui_helpers, config, run_logger.log)
      outcome["certificate_check"] = {"ok": ok, "detail": str(detail).replace(secret, "<secret>")}
      if not ok:
        return outcome
    app.execute_migration_scan(config)
  else:
    app.execute_migration_scan()

  outcome.update(_drain(app.log_queue))
  outcome["errors"] = [error.replace(secret, "<secret>") for error in outcome["errors"]]
  # The planner writes each scan's files to outputs/<timestamp>/.
  run_dirs = sorted(d for d in glob.glob(os.path.join("outputs", "*")) if os.path.isdir(d))
  outcome["output_dir"] = os.path.abspath(run_dirs[-1]) if run_dirs else None
  log_file = run_logger.current_log_path()
  outcome["log_file"] = os.path.abspath(log_file) if log_file else None
  return outcome


def main() -> int:
  """Reads spec.json, runs the scan and writes result.json.

  Always exits 0: the harness judges the scan by result.json, which holds the
  traceback when the runner itself failed.
  """
  with open(SPEC_FILE, encoding="utf-8") as f:
    spec = json.load(f)
  try:
    outcome = run(spec)
  except Exception:  # pylint: disable=broad-except
    crash = traceback.format_exc().replace(os.environ.get("M365_CLIENT_SECRET") or "\0", "<secret>")
    outcome = {"crash": crash}
  with open(RESULT_FILE, "w", encoding="utf-8") as f:
    json.dump(outcome, f)
  return 0


if __name__ == "__main__":
  sys.exit(main())
