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

"""Per-user local application data paths and owner-only file permissions.

The owner-only helpers live in util.file_security and are re-exported here so
existing callers keep using local_storage.ensure_private_dir() and
local_storage.restrict_file_permissions().
"""

import logging
import os
import re
import sys
from typing import Optional

from util.file_security import ensure_private_dir
from util.file_security import restrict_file_permissions

logger = logging.getLogger(__name__)

__all__ = [
    "APP_DATA_DIR_NAME",
    "CERTIFICATES_DIR_NAME",
    "ensure_private_dir",
    "get_app_data_dir",
    "get_certificates_dir",
    "get_outputs_dir",
    "restrict_file_permissions",
]

APP_DATA_DIR_NAME = "MigrationPlanner"
CERTIFICATES_DIR_NAME = "certificates"
_SAFE_SUBDIR_RE = re.compile(r"^[A-Za-z0-9._-]+$")


def _resolve_env_base_dir(env_var: str, home_dir: str, fallback: str) -> str:
  """Resolves an OS base-directory environment variable within home_dir."""
  env_val = os.environ.get(env_var)
  if not env_val:
    return fallback
  candidate = os.path.normpath(os.path.realpath(env_val))
  if candidate == home_dir:
    return home_dir
  if not candidate.startswith(home_dir + os.sep):
    logger.warning(
        "%s points outside the user home directory; using default %s.",
        env_var,
        fallback,
    )
    return fallback
  return candidate


def get_app_data_dir() -> str:
  """Returns the OS-specific per-user application data directory."""
  home_dir = os.path.normpath(os.path.realpath(os.path.expanduser("~")))
  if os.name == "nt" or sys.platform == "win32":
    fallback = os.path.join(home_dir, "AppData", "Local")
    base_dir = _resolve_env_base_dir("LOCALAPPDATA", home_dir, fallback)
  elif sys.platform == "darwin":
    base_dir = os.path.join(home_dir, "Library", "Application Support")
  else:
    fallback = os.path.join(home_dir, ".local", "share")
    base_dir = _resolve_env_base_dir("XDG_DATA_HOME", home_dir, fallback)
  return ensure_private_dir(os.path.join(base_dir, APP_DATA_DIR_NAME))


def get_certificates_dir() -> str:
  """Returns the owner-only directory that holds Shallow Scan certificates."""
  return ensure_private_dir(
      os.path.join(get_app_data_dir(), CERTIFICATES_DIR_NAME)
  )


def get_outputs_dir(run_subdir: Optional[str] = None) -> str:
  """Returns the owner-only outputs directory, optionally with a run subfolder."""
  outputs_root = ensure_private_dir(os.path.join(get_app_data_dir(), "outputs"))
  if run_subdir is None:
    return outputs_root
  if (
      not run_subdir
      or run_subdir in (".", "..")
      or not _SAFE_SUBDIR_RE.match(run_subdir)
  ):
    raise ValueError(f"Invalid output subdirectory name: {run_subdir!r}")
  target = os.path.normpath(os.path.join(outputs_root, run_subdir))
  root_real = os.path.normpath(os.path.realpath(outputs_root))
  target_real = os.path.normpath(os.path.realpath(target))
  if not target_real.startswith(root_real + os.sep):
    raise ValueError(
        f"Output subdirectory escapes outputs root: {run_subdir!r}"
    )
  return ensure_private_dir(target_real)
