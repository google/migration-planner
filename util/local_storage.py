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

"""Per-user local application data paths and owner-only file permissions."""

import logging
import os
import re
import subprocess
import sys
from typing import Optional

logger = logging.getLogger(__name__)

APP_DATA_DIR_NAME = "MigrationPlanner"
_SAFE_SUBDIR_RE = re.compile(r"^[A-Za-z0-9._-]+$")


def _apply_windows_owner_only_acl(path: str, is_dir: bool) -> None:
  """Restricts a Windows file or directory ACL to the current user."""
  username = os.environ.get("USERNAME")
  if not username:
    logger.warning(
        "Skipping Windows ACL restriction for %s: USERNAME unset.", path
    )
    return
  permission = f"{username}:(OI)(CI)F" if is_dir else f"{username}:F"
  try:
    result = subprocess.run(
        ["icacls", path, "/inheritance:r", "/grant:r", permission],
        capture_output=True,
        text=True,
        check=False,
        timeout=10,
    )
    if result.returncode != 0:
      logger.warning(
          "icacls returned exit code %d for %s: %s",
          result.returncode,
          path,
          (result.stderr or result.stdout).strip(),
      )
  except (OSError, subprocess.SubprocessError) as err:
    logger.warning("Failed to restrict Windows ACL on %s: %s", path, err)


def ensure_private_dir(path: str) -> str:
  """Creates a directory if needed and restricts permissions to the current user."""
  if os.path.islink(path):
    raise ValueError(f"Refusing to use symlinked directory: {path}")
  os.makedirs(path, mode=0o700, exist_ok=True)
  if os.path.islink(path):
    raise ValueError(f"Refusing to use symlinked directory: {path}")
  if os.name == "posix":
    try:
      os.chmod(path, 0o700)
    except OSError as err:
      logger.warning("Failed to set 0700 permissions on %s: %s", path, err)
  elif os.name == "nt" or sys.platform == "win32":
    _apply_windows_owner_only_acl(path, is_dir=True)
  return path


def restrict_file_permissions(path: str) -> str:
  """Restricts an existing regular file's permissions to the current user."""
  if os.path.islink(path):
    raise ValueError(f"Refusing to modify permissions on symlink: {path}")
  if os.name == "posix":
    try:
      os.chmod(path, 0o600)
    except OSError as err:
      logger.warning("Failed to set 0600 permissions on %s: %s", path, err)
  elif os.name == "nt" or sys.platform == "win32":
    _apply_windows_owner_only_acl(path, is_dir=False)
  return path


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
