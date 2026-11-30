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
"""Prepares a CI machine for the integration tests.

The input CSV files and the shallow scan certificate are not checked in: they
name the test tenant, and the certificate holds a private key. CI keeps the
user and site to scan and the certificate as secrets, and passes them to this
script in environment variables. The script writes the files to a temporary
folder and tells the later steps where they are.

Usage, from the repository root:
  python -m tests.integration.ci_setup          # before the tests
  python -m tests.integration.ci_setup --clean  # after the tests

Nothing read from the environment is printed.
"""

import base64
import binascii
import csv
import os
import shutil
import sys
import tempfile
from typing import Dict, Mapping

from tests.integration import harness

# The checked-in example of each input CSV. It has the header the planner expects.
_EXAMPLES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "example_inputs")
# Start of the name of the temporary folder this script creates. clean() only
# removes a folder whose name starts with it.
_FOLDER_PREFIX = "mp_it_ci_"
# The variable that holds the user or site to scan, and the input CSV it goes into.
ENTRY_VARIABLES = {
    "MP_IT_EXCHANGE_USER": harness.EXCHANGE_INPUT,
    "MP_IT_CHAT_USER": harness.CHAT_INPUT,
    "MP_IT_SHAREPOINT_SITE": harness.SHAREPOINT_INPUT,
    "MP_IT_ONEDRIVE_USER": harness.ONEDRIVE_INPUT,
}
# The certificate files, base64-encoded because a CI secret can only hold text.
CERTIFICATE_VARIABLES = {
    "MP_IT_CERTIFICATE_PEM_B64": "certificate.pem",
    "MP_IT_PASSKEY_PFX_B64": "passkey.pfx",
}


class SetupError(Exception):
  """The environment does not hold what the tests need."""


def prepare(environ: Mapping[str, str], folder: str) -> Dict[str, str]:
  """Writes the input CSV files and certificate files into folder.

  Returns:
    The environment variables the tests need to find them.

  Raises:
    SetupError: a variable is missing or is not valid base64. The message names
      the variable and never its value.
  """
  missing = sorted(name for name in (*ENTRY_VARIABLES, *CERTIFICATE_VARIABLES) if not environ.get(name, "").strip())
  if missing:
    raise SetupError("These variables are not set: " + ", ".join(missing))

  input_dir = os.path.join(folder, "inputs")
  os.makedirs(input_dir, exist_ok=True)
  for variable, file_name in ENTRY_VARIABLES.items():
    # Each input CSV is its example with the entry replaced. The other columns
    # of the example row, such as the Chat "Type", are kept.
    with open(os.path.join(_EXAMPLES, file_name), newline="", encoding="utf-8") as f:
      header, example_row = list(csv.reader(f))[:2]
    with open(os.path.join(input_dir, file_name), "w", newline="", encoding="utf-8") as f:
      csv.writer(f).writerows([header, [environ[variable].strip()] + example_row[1:]])

  certificate_dir = os.path.join(folder, "certificate")
  os.makedirs(certificate_dir, exist_ok=True)
  for variable, file_name in CERTIFICATE_VARIABLES.items():
    try:
      content = base64.b64decode(environ[variable].strip(), validate=True)
    except (binascii.Error, ValueError):
      raise SetupError(f"{variable} is not valid base64.") from None
    path = os.path.join(certificate_dir, file_name)
    # Without O_BINARY, Windows would rewrite line-feed bytes in the key file.
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_BINARY", 0)
    with open(os.open(path, flags, 0o600), "wb") as f:
      f.write(content)

  return {
      harness.INPUT_DIR_ENV: input_dir,
      "MP_IT_CERTIFICATE_DIR": certificate_dir,
      "MP_IT_REQUIRE_CERTIFICATE": "1",
  }


def clean(environ: Mapping[str, str]) -> bool:
  """Removes the folder prepare() wrote, if this script created it."""
  folder = os.path.dirname(environ.get(harness.INPUT_DIR_ENV, ""))
  if not os.path.basename(folder).startswith(_FOLDER_PREFIX):
    return False
  shutil.rmtree(folder, ignore_errors=True)
  return True


def main() -> int:
  """Writes the files and reports where they are, or removes them with --clean.

  Returns:
    The exit code: 0, or 1 when a variable is missing or invalid.
  """
  if "--clean" in sys.argv[1:]:
    print("Removed the test files." if clean(os.environ) else "No test files to remove.")
    return 0
  folder = tempfile.mkdtemp(prefix=_FOLDER_PREFIX, dir=os.environ.get("RUNNER_TEMP") or None)
  try:
    exports = prepare(os.environ, folder)
  except SetupError as e:
    shutil.rmtree(folder, ignore_errors=True)
    print(f"Integration test setup failed: {e}", file=sys.stderr)
    return 1
  # GitHub Actions reads this file and sets the variables for the later steps.
  github_env = os.environ.get("GITHUB_ENV")
  if github_env:
    with open(github_env, "a", encoding="utf-8") as f:
      for name, value in exports.items():
        f.write(f"{name}={value}\n")
  else:
    for name, value in exports.items():
      print(f"{name}={value}")
  print("Wrote the input CSV files and the certificate files.")
  return 0


if __name__ == "__main__":
  sys.exit(main())
