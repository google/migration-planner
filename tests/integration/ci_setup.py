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
script in environment variables. The script writes the files where the tests
and the planner read them:
  - the input CSVs and the expected values files into tests/integration/inputs/;
  - the certificate into certificate/<tenant>_<client>/, the planner's folder.
Neither folder is checked in.

Usage, from the repository root, before the tests:
  python -m tests.integration.ci_setup

Nothing read from the environment is printed.
"""

import base64
import binascii
import csv
import os
import sys
from typing import Mapping

from tests.integration import constants


class SetupError(Exception):
  """The environment does not hold what the tests need."""


def prepare(environ: Mapping[str, str], input_dir: str, certificate_root: str) -> None:
  """Writes the input CSV files and the certificate files.

  Args:
    environ: The environment variables.
    input_dir: The folder to write the input CSVs into: the one the tests read.
    certificate_root: The folder that holds the planner's certificate/ folder:
      the repository root.

  Raises:
    SetupError: a variable is missing, is not valid base64, or would put the
      certificate outside the certificate/ folder. The message names the
      variable and never its value.
  """
  needed = (
      *constants.CI_ENTRY_VARIABLES,
      *constants.CI_EXPECTED_VARIABLES,
      *constants.CI_CERTIFICATE_VARIABLES,
      *constants.CI_ID_VARIABLES,
  )
  missing = sorted(name for name in needed if not environ.get(name, "").strip())
  if missing:
    raise SetupError("These variables are not set: " + ", ".join(missing))

  os.makedirs(input_dir, exist_ok=True)
  for variable, file_name in constants.CI_ENTRY_VARIABLES.items():
    # Each input CSV is its example with the entry replaced. The other columns
    # of the example row, such as the Chat "Type", are kept.
    with open(os.path.join(constants.EXAMPLE_INPUT_DIR, file_name), newline="", encoding="utf-8") as f:
      header, example_row = list(csv.reader(f))[:2]
    with open(os.path.join(input_dir, file_name), "w", newline="", encoding="utf-8") as f:
      csv.writer(f).writerows([header, [environ[variable].strip()] + example_row[1:]])
  for variable, file_name in constants.CI_EXPECTED_VARIABLES.items():
    # Each expected values file is written as the variable holds it.
    with open(os.path.join(input_dir, file_name), "w", newline="", encoding="utf-8") as f:
      f.write(environ[variable].strip() + "\n")

  # The planner reads its certificate from certificate/<tenant>_<client>/.
  tenant_id, client_id = (environ[name].strip() for name in constants.CI_ID_VARIABLES)
  certificate_base = os.path.normpath(os.path.join(certificate_root, "certificate"))
  certificate_dir = os.path.normpath(os.path.join(certificate_base, f"{tenant_id}_{client_id}"))
  # The folder name is built from two variables. A value such as "../x" must
  # not move the certificate out of the certificate/ folder.
  if not certificate_dir.startswith(certificate_base + os.sep):
    raise SetupError(" and ".join(constants.CI_ID_VARIABLES) + " do not make a valid folder name.")
  os.makedirs(certificate_dir, exist_ok=True)
  for variable, file_name in constants.CI_CERTIFICATE_VARIABLES.items():
    try:
      content = base64.b64decode(environ[variable].strip(), validate=True)
    except (binascii.Error, ValueError):
      raise SetupError(f"{variable} is not valid base64.") from None
    path = os.path.join(certificate_dir, file_name)
    # Without O_BINARY, Windows would rewrite line-feed bytes in the key file.
    # 0o600 lets only the owner read the file, which holds a private key.
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_BINARY", 0)
    with open(os.open(path, flags, 0o600), "wb") as f:
      f.write(content)


def main() -> int:
  """Writes the files where the tests and the planner read them.

  Returns:
    The exit code: 0, or 1 when a variable is missing or invalid.
  """
  try:
    prepare(os.environ, constants.INPUT_DIR, constants.REPO_ROOT)
  except SetupError as e:
    print(f"Integration test setup failed: {e}", file=sys.stderr)
    return 1
  except OSError as e:
    # The full error names the file, whose path holds the tenant and client
    # IDs, so only the reason is printed.
    print(f"Integration test setup failed: could not write a file ({e.strerror}).", file=sys.stderr)
    return 1
  print("Wrote the input CSV files and the certificate files.")
  return 0


if __name__ == "__main__":
  sys.exit(main())
