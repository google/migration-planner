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

"""Owner-only file and directory helpers for per-user application data.

On POSIX systems directories are created with mode 0700 and files with mode
0600. On Windows an explicit ACL granting access to the current user only is
applied on top of the access inherited from the user profile.
"""

import contextlib
import functools
import logging
import ntpath
import os
from pathlib import Path
import re
import secrets
import stat
import subprocess
import sys
from typing import Optional, Union

logger = logging.getLogger(__name__)

PathLike = Union[str, "os.PathLike[str]"]

# A single path component: letters, digits, '.', '_' and '-' only.
_SAFE_COMPONENT_RE = re.compile(r"^[A-Za-z0-9._-]{1,255}$")
_SID_RE = re.compile(r"\bS-1-\d+(?:-\d+)+\b")
_SUBPROCESS_TIMEOUT_SECONDS = 10


def _is_windows() -> bool:
  return os.name == "nt" or sys.platform == "win32"


def _system32_dir() -> str:
  """Returns the Windows system directory, for example C:\\Windows\\System32."""
  try:
    import ctypes  # pylint: disable=g-import-not-at-top

    buffer = ctypes.create_unicode_buffer(260)
    length = ctypes.windll.kernel32.GetSystemDirectoryW(buffer, len(buffer))
    if 0 < length < len(buffer):
      return buffer.value
  except (AttributeError, ImportError, OSError):
    pass
  system_root = (
      os.environ.get("SystemRoot") or os.environ.get("WINDIR") or "C:\\Windows"
  )
  return ntpath.join(system_root, "System32")


def _system_tool(name: str) -> str:
  """Returns the absolute path of a tool in the Windows system directory."""
  return ntpath.join(_system32_dir(), name)


@functools.lru_cache(maxsize=1)
def _current_user_sid() -> Optional[str]:
  """Returns the SID of the user running this process, or None if unknown."""
  try:
    result = subprocess.run(
        [_system_tool("whoami.exe"), "/user", "/fo", "csv", "/nh"],
        capture_output=True,
        text=True,
        check=False,
        timeout=_SUBPROCESS_TIMEOUT_SECONDS,
    )
  except (OSError, subprocess.SubprocessError) as err:
    logger.debug("Unable to read the current user SID: %s", err)
    return None
  if result.returncode != 0:
    return None
  match = _SID_RE.search(result.stdout or "")
  return match.group(0) if match else None


def _windows_principal() -> Optional[str]:
  """Returns the icacls principal for the current user, preferring the SID."""
  sid = _current_user_sid()
  if sid:
    return f"*{sid}"
  username = os.environ.get("USERNAME")
  if not username:
    return None
  domain = os.environ.get("USERDOMAIN")
  return f"{domain}\\{username}" if domain else username


def _apply_windows_owner_only_acl(path: str, is_dir: bool) -> None:
  """Grants full control to the current user only, without inherited entries."""
  principal = _windows_principal()
  if not principal:
    logger.warning(
        "Skipping Windows ACL update for %s: current user is unknown.", path
    )
    return
  permission = f"{principal}:(OI)(CI)F" if is_dir else f"{principal}:F"
  try:
    result = subprocess.run(
        [
            _system_tool("icacls.exe"),
            path,
            "/inheritance:r",
            "/grant:r",
            permission,
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=_SUBPROCESS_TIMEOUT_SECONDS,
    )
    if result.returncode != 0:
      logger.warning(
          "icacls returned exit code %d for %s: %s",
          result.returncode,
          path,
          (result.stderr or result.stdout or "").strip(),
      )
  except (OSError, subprocess.SubprocessError) as err:
    logger.warning("Failed to update Windows ACL on %s: %s", path, err)


def _check_posix_owner(path: str) -> None:
  """Raises PermissionError when a directory belongs to a different user."""
  geteuid = getattr(os, "geteuid", None)
  if geteuid is None:
    return
  euid = geteuid()
  if euid == 0:
    return
  if os.stat(path).st_uid != euid:
    raise PermissionError(f"Directory is owned by another user: {path}")


def is_link_or_junction(path: PathLike) -> bool:
  """Returns True if path is a symbolic link or a Windows directory junction."""
  isjunction = getattr(os.path, "isjunction", None)
  return os.path.islink(path) or bool(isjunction and isjunction(path))


def ensure_private_dir(path: str) -> str:
  """Creates a directory if needed and restricts permissions to the current user."""
  if is_link_or_junction(path):
    raise ValueError(f"Refusing to use symlinked directory: {path}")
  os.makedirs(path, mode=0o700, exist_ok=True)
  if is_link_or_junction(path):
    raise ValueError(f"Refusing to use symlinked directory: {path}")
  if os.name == "posix":
    _check_posix_owner(path)
    try:
      os.chmod(path, 0o700)
    except OSError as err:
      logger.warning("Failed to set 0700 permissions on %s: %s", path, err)
  elif _is_windows():
    _apply_windows_owner_only_acl(path, is_dir=True)
  return path


def restrict_file_permissions(path: str) -> str:
  """Restricts an existing regular file's permissions to the current user."""
  if is_link_or_junction(path):
    raise ValueError(f"Refusing to modify permissions on symlink: {path}")
  if os.name == "posix":
    try:
      os.chmod(path, 0o600)
    except OSError as err:
      logger.warning("Failed to set 0600 permissions on %s: %s", path, err)
  elif _is_windows():
    _apply_windows_owner_only_acl(path, is_dir=False)
  return path


def write_private_bytes(path: PathLike, data: bytes) -> str:
  """Atomically writes data to an owner-only file, replacing any existing file.

  The content goes to a new temporary file created exclusively (O_EXCL, mode
  0600) in the same directory, is flushed to disk, and is then moved into
  place. Readers therefore see either the previous file or the complete new
  one, and an existing entry at the target path is replaced, never followed.

  Args:
    path: Destination file path. Its directory must already exist.
    data: Bytes to write.

  Returns:
    The destination path as a string.
  """
  target = os.fspath(path)
  directory = os.path.dirname(os.path.abspath(target))
  if is_link_or_junction(directory):
    raise ValueError(f"Refusing to write into symlinked directory: {directory}")
  tmp_path = os.path.join(
      directory, f".{os.path.basename(target)}.{secrets.token_hex(8)}.tmp"
  )
  flags = (
      os.O_WRONLY
      | os.O_CREAT
      | os.O_EXCL
      | getattr(os, "O_NOFOLLOW", 0)
      | getattr(os, "O_CLOEXEC", 0)
      | getattr(os, "O_BINARY", 0)
  )
  fd = os.open(tmp_path, flags, 0o600)
  moved = False
  try:
    try:
      handle = os.fdopen(fd, "wb")
    except BaseException:
      os.close(fd)
      raise
    with handle:
      handle.write(data)
      handle.flush()
      os.fsync(handle.fileno())
    if os.name != "posix" and _is_windows():
      _apply_windows_owner_only_acl(tmp_path, is_dir=False)
    os.replace(tmp_path, target)
    moved = True
  finally:
    if not moved:
      with contextlib.suppress(OSError):
        os.unlink(tmp_path)
  return target


def read_regular_file(path: PathLike, max_bytes: int) -> bytes:
  """Reads a regular file without following a symlink at the final component.

  Args:
    path: File to read.
    max_bytes: Largest accepted file size.

  Returns:
    The file content.

  Raises:
    ValueError: The path is a symlink or not a regular file, or the file is
      larger than max_bytes.
    OSError: The file cannot be opened or read.
  """
  target = os.fspath(path)
  if is_link_or_junction(target):
    raise ValueError(f"Refusing to read symlink: {target}")
  flags = (
      os.O_RDONLY
      | getattr(os, "O_NOFOLLOW", 0)
      | getattr(os, "O_CLOEXEC", 0)
      | getattr(os, "O_BINARY", 0)
  )
  fd = os.open(target, flags)
  try:
    handle = os.fdopen(fd, "rb")
  except BaseException:
    os.close(fd)
    raise
  with handle:
    if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
      raise ValueError(f"Not a regular file: {target}")
    data = handle.read(max_bytes + 1)
  if len(data) > max_bytes:
    raise ValueError(f"File is larger than expected: {target}")
  return data


def ensure_within(base_dir: PathLike, target: PathLike) -> Path:
  """Resolves target and confirms that it is base_dir or a path inside it.

  Args:
    base_dir: Directory that must contain the target.
    target: Path to check. Symlinks are resolved before the check.

  Returns:
    The resolved target path.

  Raises:
    ValueError: The resolved target lies outside base_dir.
  """
  base = Path(base_dir).resolve()
  resolved = Path(target).resolve()
  if resolved != base and base not in resolved.parents:
    raise ValueError(f"Path is outside {base}: {target}")
  if os.path.commonpath([str(base), str(resolved)]) != str(base):
    raise ValueError(f"Path is outside {base}: {target}")
  # Same realpath prefix check as local_storage.get_outputs_dir().
  base_real = os.path.normpath(os.path.realpath(base_dir))
  target_real = os.path.normpath(os.path.realpath(target))
  if target_real != base_real and not target_real.startswith(
      base_real.rstrip(os.sep) + os.sep
  ):
    raise ValueError(f"Path is outside {base}: {target}")
  return resolved


def safe_child(base_dir: PathLike, name: str) -> Path:
  """Returns the resolved path of base_dir/name for a single validated component.

  Args:
    base_dir: Parent directory.
    name: Child name made of letters, digits, '.', '_' and '-' only.

  Returns:
    The resolved child path, guaranteed to be inside base_dir.

  Raises:
    ValueError: The name is not a valid single component or resolves outside
      base_dir.
  """
  if (
      not isinstance(name, str)
      or not _SAFE_COMPONENT_RE.fullmatch(name)
      or not name.strip(".")
      or name.endswith(".")
  ):
    raise ValueError(f"Invalid path component: {name!r}")
  child = ensure_within(base_dir, Path(base_dir) / name)
  if child == Path(base_dir).resolve():
    raise ValueError(f"Invalid path component: {name!r}")
  return child


def remove_private_file(path: PathLike, base_dir: PathLike) -> bool:
  """Removes a regular file inside base_dir without following symlinks.

  Returns:
    True if a file was removed, False if there was nothing to remove.

  Raises:
    ValueError: The file's directory lies outside base_dir.
  """
  candidate = Path(path)
  try:
    mode = os.lstat(candidate).st_mode
  except FileNotFoundError:
    return False
  if stat.S_ISLNK(mode) or not stat.S_ISREG(mode):
    logger.warning("Skipping removal of non-regular file: %s", candidate)
    return False
  parent = ensure_within(base_dir, candidate.parent)
  os.remove(parent / candidate.name)
  return True


def remove_dir_if_empty(path: PathLike, base_dir: PathLike) -> bool:
  """Removes an empty directory inside base_dir; base_dir itself is kept.

  Returns:
    True if the directory was removed.
  """
  candidate = Path(path)
  if is_link_or_junction(candidate) or not candidate.is_dir():
    return False
  resolved = ensure_within(base_dir, candidate)
  if resolved == Path(base_dir).resolve():
    return False
  try:
    resolved.rmdir()
  except OSError:
    return False
  return True
