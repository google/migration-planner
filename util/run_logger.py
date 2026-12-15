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

"""Crash-resistant, per-run file logger shared across all migration planners.

Every record is written and flushed to an owner-restricted log file inside the
current user's local application data directory as soon as it is logged, so the
log survives application crashes and force-quits.

If the log directory cannot be written, the run falls back to stderr, so
records are only dropped when stderr is unavailable too (e.g. `pythonw`).

Typical usage from a planner UI:

  run_logger.capture_startup_logs()         # once, first thing at start-up
  run_logger.install_exception_hooks()      # once, at app start-up
  run_logger.start_run("files")             # on "Start scan"
  run_logger.log("Scanning sites...")       # from log_msg
  run_logger.export_to(dest_path)           # from "Export logs"
"""

from datetime import datetime
import atexit
import codecs
import collections
import errno
import logging
import os
import re
import shutil
import sys
import threading
import types
from typing import Any

from util import file_security
from util import redactor

LOGGER_NAME = "migration_planner.run"
COMPONENT_LOGGER_NAMES = (
    "util.auth_manager",
    "chat.scanner",
    "util.batch_client",
    "core.cert_auth",
    "util.credential_store",
    "util.file_security",
    "util.files_shallow.cert_token_manager",
    "util.legacy_cleanup",
    "util.local_storage",
    "util.state_registry",
    "util.tls",
    "ui.files_shallow.shallow_ui_helpers",
)
_TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"
_FILE_TIMESTAMP_FORMAT = "%Y%m%d_%H%M%S"
_EXPORT_CHUNK_BYTES = 1024 * 1024
_MAX_LOG_PATH_ATTEMPTS = 10000
_MAX_STARTUP_RECORDS = 100
# Planner types become part of a file path, so restrict them to a safe charset.
_PLANNER_TYPE_PATTERN = re.compile(r"^[a-z0-9_]+$")
_PLANNER_LOG_FILENAME_RE = re.compile(
    r"^(?:files|chat|exchange)_\d{8}_\d{6}(?:_\d+)?\.log$"
)

ExcInfo = tuple[type[BaseException], BaseException, types.TracebackType | None]


def get_default_logs_dir() -> str:
  """Returns an OS-specific per-user directory for storing run log files."""
  if os.name == "nt" or sys.platform == "win32":
    base_dir = os.environ.get("LOCALAPPDATA") or os.path.expanduser("~")
  elif sys.platform == "darwin":
    base_dir = os.path.join(
        os.path.expanduser("~"), "Library", "Application Support"
    )
  else:
    base_dir = os.environ.get("XDG_DATA_HOME") or os.path.join(
        os.path.expanduser("~"), ".local", "share"
    )
  return os.path.join(base_dir, "MigrationPlanner", "logs")


LOGS_DIR = get_default_logs_dir()


class RunFormatter(logging.Formatter):
  """Formats records as '[YYYY-MM-DD HH:MM:SS] message' with secret redaction.

  Leading newlines in the message are hoisted before the timestamp so that
  separator blocks (e.g. "\\n" + "=" * 40) render as blank lines followed by
  the stamped separator, as they did with the legacy in-memory buffer.
  """

  def format(self, record: logging.LogRecord) -> str:
    message = redactor.sanitize_secrets(record.getMessage())
    stripped = message.lstrip("\n")
    prefix = "\n" * (len(message) - len(stripped))
    ts = datetime.fromtimestamp(record.created).strftime(_TIMESTAMP_FORMAT)
    line = f"{prefix}[{ts}] {stripped}"
    if record.exc_info:
      exc_text = redactor.sanitize_secrets(self.formatException(record.exc_info))
      line += "\n" + exc_text
    return line


class _RunFileHandler(logging.StreamHandler):
  """Exclusive-create UTF-8 file handler that flushes after every record.

  Unlike logging.FileHandler, a closed handler never re-opens its file, so a
  record racing with end_run() is dropped instead of leaking a file handle.
  """

  def __init__(self, path: str) -> None:
    flags = (
        os.O_WRONLY
        | os.O_CREAT
        | os.O_EXCL
        | getattr(os, "O_NOFOLLOW", 0)
    )
    fd = os.open(path, flags, 0o600)
    try:
      if os.name == "posix":
        try:
          os.fchmod(fd, 0o600)
        except OSError:
          pass
      stream = os.fdopen(fd, "w", encoding="utf-8")
    except Exception:
      os.close(fd)
      raise
    super().__init__(stream)
    self.path = path

  def emit(self, record: logging.LogRecord) -> None:
    # Handler.handle() holds self.lock here, so this check cannot race close().
    if self.stream is None:
      return
    super().emit(record)  # StreamHandler.emit writes and then flushes.

  def snapshot_size(self) -> int:
    """Returns the file size at a record boundary.

    The handler lock is held only long enough to read the size, so no record
    can be half-written at that offset and logging threads are not blocked
    for the duration of a copy.
    """
    self.acquire()
    try:
      if self.stream is None:
        return os.path.getsize(self.path)
      self.stream.flush()
      return os.fstat(self.stream.fileno()).st_size
    finally:
      self.release()

  def close(self) -> None:
    self.acquire()
    try:
      if self.stream is not None:
        try:
          self.stream.flush()
        finally:
          self.stream.close()
          self.stream = None
    finally:
      self.release()
      super().close()


class _RunForwardingHandler(logging.Handler):
  """Forwards component module logs into the active run logger."""

  def emit(self, record: logging.LogRecord) -> None:
    if record.name == LOGGER_NAME or record.name.startswith(f"{LOGGER_NAME}."):
      return
    _logger.handle(record)


_logger = logging.getLogger(LOGGER_NAME)
_logger.setLevel(logging.INFO)
_logger.propagate = False
# With no handlers attached, logging falls back to `logging.lastResort`, which
# prints WARNING+ records to stderr. The NullHandler makes "no active run"
# explicitly mean "discard", so e.g. uncaught exceptions are not printed twice
# (once by lastResort and once by the chained default excepthook).
_null_handler = logging.NullHandler()
_logger.addHandler(_null_handler)
_forwarding_handler = _RunForwardingHandler()


class _StartupRecorder(logging.Filter):
  """Keeps component warnings that are logged before the first run starts.

  Some components log at application start-up (for example the trust store
  setup and the legacy file clean-up), before any run file exists. The kept
  records are written at the top of each run file by start_run().

  This is a logger filter rather than a handler on purpose: a handler would
  stop logging from falling back to `logging.lastResort`, and these warnings
  would no longer be printed to the terminal at start-up.
  """

  def filter(self, record: logging.LogRecord) -> bool:
    if _startup_capture_active and record.levelno >= logging.WARNING:
      _startup_records.append(record)
    return True


_startup_recorder = _StartupRecorder()
_startup_records: collections.deque[logging.LogRecord] = collections.deque(
    maxlen=_MAX_STARTUP_RECORDS
)
_startup_capture_active = False
_startup_capture_finished = False

_state_lock = threading.Lock()
_active_handler: logging.Handler | None = None
_hooks_installed = False
_saved_component_levels: dict[str, int] = {}


def capture_startup_logs() -> None:
  """Starts keeping component warnings until the first run starts.

  Call once at application start-up, before the components do any work. The
  kept warnings (at most the latest _MAX_STARTUP_RECORDS) are written into
  every run file of this process. Safe to call multiple times; calls after the
  first run has started do nothing.
  """
  global _startup_capture_active
  with _state_lock:
    if _startup_capture_active or _startup_capture_finished:
      return
    _startup_capture_active = True
    for logger_name in COMPONENT_LOGGER_NAMES:
      logging.getLogger(logger_name).addFilter(_startup_recorder)


def _finish_startup_capture() -> None:
  """Stops keeping start-up warnings; from here the run handler records them."""
  global _startup_capture_active, _startup_capture_finished
  with _state_lock:
    _startup_capture_finished = True
    if not _startup_capture_active:
      return
    _startup_capture_active = False
    for logger_name in COMPONENT_LOGGER_NAMES:
      logging.getLogger(logger_name).removeFilter(_startup_recorder)


def attach_component_loggers() -> None:
  """Routes module loggers into the active run logger while preserving propagation."""
  with _state_lock:
    for logger_name in COMPONENT_LOGGER_NAMES:
      comp_logger = logging.getLogger(logger_name)
      if logger_name not in _saved_component_levels:
        _saved_component_levels[logger_name] = comp_logger.level
      if comp_logger.getEffectiveLevel() > logging.INFO:
        comp_logger.setLevel(logging.INFO)
      if _forwarding_handler not in comp_logger.handlers:
        comp_logger.addHandler(_forwarding_handler)


def detach_component_loggers() -> None:
  """Detaches the run forwarding handler and restores original logger levels."""
  with _state_lock:
    for logger_name in COMPONENT_LOGGER_NAMES:
      comp_logger = logging.getLogger(logger_name)
      if _forwarding_handler in comp_logger.handlers:
        comp_logger.removeHandler(_forwarding_handler)
      if logger_name in _saved_component_levels:
        comp_logger.setLevel(_saved_component_levels.pop(logger_name))


def _open_file_handler(logs_dir: str, planner_type: str) -> _RunFileHandler:
  if file_security.is_link_or_junction(logs_dir):
    raise OSError(
        f"Refusing to create log files in symbolic link directory: {logs_dir}"
    )
  os.makedirs(logs_dir, mode=0o700, exist_ok=True)
  if file_security.is_link_or_junction(logs_dir):
    raise OSError(
        f"Refusing to create log files in symbolic link directory: {logs_dir}"
    )
  if os.name == "posix":
    try:
      os.chmod(logs_dir, 0o700)
    except OSError:
      pass
  ts = datetime.now().strftime(_FILE_TIMESTAMP_FORMAT)
  base = os.path.join(logs_dir, f"{planner_type}_{ts}")
  for attempt in range(_MAX_LOG_PATH_ATTEMPTS):
    candidate = f"{base}.log" if attempt == 0 else f"{base}_{attempt}.log"
    try:
      handler = _RunFileHandler(candidate)
      handler.setFormatter(RunFormatter())
      return handler
    except FileExistsError:
      continue
    except OSError as err:
      if err.errno == errno.ELOOP:
        continue
      raise
  raise FileExistsError(
      f"Could not allocate a unique log file in '{logs_dir}' after "
      f"{_MAX_LOG_PATH_ATTEMPTS} attempts."
  )


def _create_run_handler(
    planner_type: str,
) -> tuple[logging.Handler | None, list[str]]:
  """Creates the run handler: a file in LOGS_DIR, else stderr (the terminal).

  Returns:
    The handler (None only if the file fails and stderr is unavailable) and a
    list of warnings describing any fallback taken.
  """
  try:
    return _open_file_handler(LOGS_DIR, planner_type), []
  except OSError as e:
    warnings = [
        f"Could not create log file in '{os.path.abspath(LOGS_DIR)}': {e}"
    ]

  if sys.stderr is not None:
    stderr_handler = logging.StreamHandler(sys.stderr)
    stderr_handler.setFormatter(RunFormatter())
    warnings.append("Logging to the terminal (stderr) instead of a file.")
    return stderr_handler, warnings

  warnings.append("No terminal available either; logs are discarded.")
  return None, warnings


def start_run(planner_type: str) -> str | None:
  """Closes any active run handler and opens a new one for this run.

  Args:
    planner_type: Short planner identifier, e.g. "files", "exchange", "chat".

  Returns:
    Path of the new log file, or None if it could not be created (in which
    case records go to stderr, or are discarded if stderr is unavailable).
  """
  global _active_handler
  if not _PLANNER_TYPE_PATTERN.match(planner_type or ""):
    raise ValueError(f"Invalid planner type for log file name: {planner_type!r}")

  attach_component_loggers()

  with _state_lock:
    old_handler = _active_handler
    new_handler, warnings = _create_run_handler(planner_type)

    # Attach the new handler before detaching the old one so no record is
    # dropped during the swap.
    if new_handler is not None:
      _logger.addHandler(new_handler)
      _logger.removeHandler(_null_handler)
    else:
      _logger.addHandler(_null_handler)
    if old_handler is not None:
      _logger.removeHandler(old_handler)
      old_handler.close()  # Never closes sys.stderr: StreamHandler leaves it open.
    _active_handler = new_handler

  # On fallback the active handler is stderr, so these reach the terminal.
  for warning in warnings:
    _logger.warning(warning)

  _finish_startup_capture()
  # Start-up warnings were already printed to the terminal when they were
  # logged, so they are only replayed into a run file. Each record keeps its
  # original timestamp.
  if isinstance(new_handler, _RunFileHandler):
    for record in list(_startup_records):
      _logger.handle(record)
  return getattr(new_handler, "path", None)


def end_run() -> None:
  """Closes the active run handler (if any). Subsequent records are discarded."""
  global _active_handler
  detach_component_loggers()
  with _state_lock:
    if _active_handler is None:
      return
    # Re-attach the NullHandler first so logging never falls back to lastResort.
    _logger.addHandler(_null_handler)
    _logger.removeHandler(_active_handler)
    _active_handler.close()
    _active_handler = None


def current_log_path() -> str | None:
  """Returns the path of the active run file, or None if not logging to a file."""
  return getattr(_active_handler, "path", None)


def log(text: Any) -> None:
  """Logs a line at INFO to the active run. None is ignored; other values are str()-ed."""
  if text is None:
    return
  _logger.info(str(text))


def log_exception(message: str, exc_info: ExcInfo) -> None:
  """Logs a message at CRITICAL followed by the full traceback of the exception."""
  _logger.critical(message, exc_info=exc_info)


def _open_export_file(dest_path: str):
  """Opens dest_path for writing while rejecting symlinks and enforcing 0600 on POSIX."""
  if file_security.is_link_or_junction(dest_path):
    raise OSError(
        f"Refusing to write exported log to symbolic link: {dest_path}"
    )
  if os.name == "posix":
    flags = (
        os.O_WRONLY
        | os.O_CREAT
        | os.O_TRUNC
        | getattr(os, "O_NOFOLLOW", 0)
    )
    fd = os.open(dest_path, flags, 0o600)
    try:
      try:
        os.fchmod(fd, 0o600)
      except OSError:
        pass
      return os.fdopen(fd, "w", encoding="utf-8", newline="")
    except Exception:
      os.close(fd)
      raise
  return open(dest_path, "w", encoding="utf-8", newline="")


def export_to_stream(dest_stream: Any, redact_pii: bool = True) -> None:
  """Streams the active run log to a text stream, sanitizing secrets and optionally PII.

  The copy is bounded by a size snapshot taken at a record boundary, so the
  export never ends in a half-written line even while other threads keep
  logging.

  Args:
    dest_stream: Writable text stream (e.g. an open file or TextIOWrapper).
    redact_pii: When True (default), masks emails, tenant domains, SharePoint
      URLs, and local paths alongside secrets. When False, masks secrets only.

  Raises:
    FileNotFoundError: If there is no active run file.
  """
  handler = _active_handler
  if not isinstance(handler, _RunFileHandler):
    raise FileNotFoundError("No active log file to export.")

  remaining = handler.snapshot_size()
  sanitizer = redactor.sanitize_pii if redact_pii else redactor.sanitize_secrets

  with open(handler.path, "rb") as src:
    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
    pending = ""
    while remaining > 0:
      chunk = src.read(min(_EXPORT_CHUNK_BYTES, remaining))
      if not chunk:
        break
      remaining -= len(chunk)
      text = pending + decoder.decode(chunk, final=(remaining == 0))
      lines = text.splitlines(keepends=True)
      if lines and (
          not lines[-1].endswith(("\n", "\r"))
          or (remaining > 0 and lines[-1].endswith("\r"))
      ):
        pending = lines.pop()
      else:
        pending = ""
      for line in lines:
        dest_stream.write(sanitizer(line))
    tail = pending + decoder.decode(b"", final=True)
    if tail:
      dest_stream.write(sanitizer(tail))


def export_to(dest_path: str, redact_pii: bool = True) -> None:
  """Copies the active run file to dest_path, sanitizing secrets and optionally PII.

  No module-level lock is needed: the handler reference is read once
  (atomic), and the copy is bounded by a size snapshot taken at a record
  boundary, so the export never ends in a half-written line even while other
  threads keep logging. If a new run starts mid-export, the previous run's
  (complete, closed) file is copied, which is still a valid log.
  This performs disk I/O; call it off the UI thread.

  Args:
    dest_path: Destination file path for the exported log.
    redact_pii: When True (default), masks emails, tenant domains, SharePoint
      URLs, and local paths alongside secrets. When False, masks secrets only.

  Raises:
    FileNotFoundError: If there is no active run file.
    OSError: If dest_path is a symbolic link or cannot be opened safely.
  """
  if not isinstance(_active_handler, _RunFileHandler):
    raise FileNotFoundError("No active log file to export.")
  with _open_export_file(dest_path) as dest:
    export_to_stream(dest, redact_pii=redact_pii)


def cleanup_local_data(
    logs_dir: str | None = None,
    *,
    include_legacy_logs: bool = True,
    cache_dirs: tuple[str, ...] = (),
    extra_files: tuple[str, ...] = (),
) -> dict[str, int]:
  """Closes the active run and deletes planner log files, extra files, and caches.

  Args:
    logs_dir: Directory containing run log files (defaults to LOGS_DIR).
    include_legacy_logs: Whether to also clean a legacy `./logs` directory.
    cache_dirs: Additional local cache directories to remove.
    extra_files: Specific file paths (e.g., temporary audit logs) to remove.

  Returns:
    Dict summarizing removed `log_files` and `cache_dirs` counts.
  """
  end_run()
  redactor.clear_registered()
  target_logs_dir = logs_dir or LOGS_DIR
  log_dirs = [target_logs_dir]
  if include_legacy_logs:
    legacy_dir = os.path.abspath("logs")
    if os.path.abspath(target_logs_dir) != legacy_dir:
      log_dirs.append(legacy_dir)

  removed_logs = 0
  for d in log_dirs:
    if not os.path.isdir(d) or file_security.is_link_or_junction(d):
      continue
    for entry in os.listdir(d):
      if not _PLANNER_LOG_FILENAME_RE.match(entry):
        continue
      entry_path = os.path.join(d, entry)
      if os.path.isfile(entry_path) and not file_security.is_link_or_junction(
          entry_path
      ):
        os.remove(entry_path)
        removed_logs += 1

  for extra_path in extra_files:
    if os.path.isfile(extra_path) and not file_security.is_link_or_junction(
        extra_path
    ):
      os.remove(extra_path)
      removed_logs += 1

  removed_caches = 0
  for cache_dir in cache_dirs:
    if os.path.isdir(cache_dir) and not file_security.is_link_or_junction(
        cache_dir
    ):
      shutil.rmtree(cache_dir, ignore_errors=False)
      removed_caches += 1

  return {"log_files": removed_logs, "cache_dirs": removed_caches}


def get_logger(feature: str | None = None) -> logging.Logger:
  """Returns the run logger, or a child of it for the given feature.

  Child loggers propagate into the run logger, so their records land in the
  active run file with the same format.
  """
  return _logger.getChild(feature) if feature else _logger


def install_exception_hooks() -> None:
  """Routes uncaught exceptions (main and worker threads) into the run file.

  Previously installed hooks (by default Python's own, which print the
  traceback to stderr) are still invoked afterwards, so crashes keep appearing
  in the terminal as before. Safe to call multiple times.
  """
  global _hooks_installed
  with _state_lock:
    if _hooks_installed:
      return
    _hooks_installed = True

  previous_sys_hook = sys.excepthook
  previous_thread_hook = threading.excepthook

  def _sys_hook(exc_type, exc_value, exc_traceback):
    if not issubclass(exc_type, KeyboardInterrupt):
      log_exception("Unhandled exception", (exc_type, exc_value, exc_traceback))
    # Hooks default to sys.__excepthook__, but third-party code may set None.
    if previous_sys_hook is not None:
      previous_sys_hook(exc_type, exc_value, exc_traceback)

  def _thread_hook(args):
    if args.exc_type is not SystemExit and args.exc_value is not None:
      thread_name = args.thread.name if args.thread else "unknown"
      log_exception(
          f"Unhandled exception in thread '{thread_name}'",
          (args.exc_type, args.exc_value, args.exc_traceback),
      )
    if previous_thread_hook is not None:
      previous_thread_hook(args)

  sys.excepthook = _sys_hook
  threading.excepthook = _thread_hook


atexit.register(end_run)
