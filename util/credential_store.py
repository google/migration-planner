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

"""OS credential store access with an in-memory session fallback.

Values are kept in the operating system's credential store when one is
available: Windows Credential Manager, the macOS Keychain, or a Linux Secret
Service provider such as GNOME Keyring or KWallet. The backend is chosen from
that fixed list for the current platform. When none is available (for example
on headless Linux or WSL without a Secret Service daemon), values are kept in
process memory for the current session only and are never written to disk.
"""

import atexit
import enum
import importlib
import logging
import os
import sys
import threading
from typing import Any, Iterator, Optional, Union

from util import redactor

logger = logging.getLogger(__name__)

SERVICE_NAME = "MigrationPlanner"
CREDENTIAL_STORE_ENV_VAR = "MIGRATION_PLANNER_CREDENTIAL_STORE"

# (module, class) pairs of OS-native keyring backends, in preference order.
_NATIVE_BACKENDS = {
    "win32": (("keyring.backends.Windows", "WinVaultKeyring"),),
    "darwin": (("keyring.backends.macOS", "Keyring"),),
    "linux": (
        ("keyring.backends.SecretService", "Keyring"),
        ("keyring.backends.libsecret", "Keyring"),
        ("keyring.backends.kwallet", "DBusKeyring"),
    ),
}


class StoreMode(str, enum.Enum):
  """Where a credential store keeps its values."""

  KEYRING = "keyring"
  SESSION = "session"


class CredentialStoreError(Exception):
  """Raised when the OS credential store cannot complete a request."""


def _describe_error(err: BaseException) -> str:
  detail = redactor.truncate(redactor.sanitize_secrets(str(err)), 200)
  return f"{type(err).__name__}: {detail}" if detail else type(err).__name__


class SessionCredentialStore:
  """Keeps values in process memory for the current session."""

  mode = StoreMode.SESSION
  description = "in-memory session storage"

  def __init__(self) -> None:
    self._values: dict[str, str] = {}
    self._lock = threading.Lock()

  def get(self, key: str) -> Optional[str]:
    """Returns the value stored in memory for ``key``.

    Args:
      key: Identifier of the credential entry to look up.

    Returns:
      The stored secret string, or ``None`` if ``key`` is not present in this
      session store.
    """
    with self._lock:
      return self._values.get(key)

  def set(self, key: str, value: str) -> None:
    redactor.register_secret(value)
    with self._lock:
      self._values[key] = value

  def delete(self, key: str) -> None:
    with self._lock:
      self._values.pop(key, None)

  def clear(self) -> None:
    with self._lock:
      self._values.clear()


class KeyringCredentialStore:
  """Keeps values in the operating system's credential store."""

  mode = StoreMode.KEYRING

  def __init__(self, backend: Any, service_name: str = SERVICE_NAME) -> None:
    self._backend = backend
    self._service = service_name
    backend_cls = type(backend)
    self.description = f"{backend_cls.__module__}.{backend_cls.__name__}"

  def get(self, key: str) -> Optional[str]:
    """Reads a stored secret from the OS keyring backend.

    Args:
      key: Identifier of the credential entry to look up.

    Returns:
      The stored non-empty secret string, or ``None`` if no entry or only an
      empty value exists for ``key``.
    """
    try:
      value = self._backend.get_password(self._service, key)
    # Backends raise platform-specific non-KeyringError exceptions (e.g.
    # OSError, RuntimeError, D-Bus errors) that must become CredentialStoreError.
    except Exception as err:  # pylint: disable=broad-except
      raise CredentialStoreError(
          "Unable to read from the OS credential store"
          f" ({_describe_error(err)})."
      ) from err
    if value:
      redactor.register_secret(value)
    return value or None

  def set(self, key: str, value: str) -> None:
    redactor.register_secret(value)
    try:
      self._backend.set_password(self._service, key, value)
    # Backends raise platform-specific non-KeyringError exceptions (e.g.
    # OSError, RuntimeError, D-Bus errors) that must become CredentialStoreError.
    except Exception as err:  # pylint: disable=broad-except
      raise CredentialStoreError(
          f"Unable to save to the OS credential store ({_describe_error(err)})."
      ) from err

  def delete(self, key: str) -> None:
    try:
      self._backend.delete_password(self._service, key)
    # Backends raise platform-specific non-KeyringError exceptions (e.g.
    # OSError, RuntimeError, D-Bus errors) that must be checked or sanitized.
    except Exception as err:  # pylint: disable=broad-except
      if _is_missing_entry_error(err):
        return
      raise CredentialStoreError(
          "Unable to remove from the OS credential store"
          f" ({_describe_error(err)})."
      ) from err


CredentialStore = Union[SessionCredentialStore, KeyringCredentialStore]


def _is_missing_entry_error(err: BaseException) -> bool:
  """Returns True when keyring reports that no entry exists for the key."""
  try:
    keyring_errors = importlib.import_module("keyring.errors")
  except ImportError:
    return False
  return isinstance(err, keyring_errors.PasswordDeleteError)


def _platform_key() -> str:
  if sys.platform.startswith("linux"):
    return "linux"
  return sys.platform


def _native_backend_classes() -> Iterator[type]:
  """Yields the OS-native keyring backend classes for this platform."""
  for module_name, class_name in _NATIVE_BACKENDS.get(_platform_key(), ()):
    try:
      module = importlib.import_module(module_name)
      yield getattr(module, class_name)
    except (ImportError, AttributeError) as err:
      logger.debug("Keyring backend %s is unavailable: %s", module_name, err)


def _select_native_backend() -> Optional[Any]:
  """Selects and instantiates an OS-native keyring backend.

  Returns:
    An instance of the first viable OS-native keyring backend for this
    platform, or ``None`` if no supported platform backend is installed and
    usable.
  """
  for backend_cls in _native_backend_classes():
    try:
      if not backend_cls.viable:
        continue
      backend = backend_cls()
    # Backend probing can raise platform daemon or initialization errors on
    # headless/locked systems; skip unusable backends and try the next one.
    except Exception as err:  # pylint: disable=broad-except
      logger.debug("Keyring backend %s is not usable: %s", backend_cls, err)
      continue
    if _platform_key() == "win32":
      try:
        # Keep entries on this computer instead of roaming with the profile.
        backend.persist = "local machine"
      # Local-machine persistence is best-effort; do not discard a working
      # backend if setting the optional attribute fails.
      except Exception as err:  # pylint: disable=broad-except
        logger.debug("Unable to set Credential Manager persistence: %s", err)
    return backend
  return None


def _create_store() -> CredentialStore:
  forced = os.environ.get(CREDENTIAL_STORE_ENV_VAR, "").strip().lower()
  if forced == StoreMode.SESSION.value:
    logger.info(
        "Using in-memory credential storage (%s=session).",
        CREDENTIAL_STORE_ENV_VAR,
    )
    return SessionCredentialStore()
  backend = _select_native_backend()
  if backend is None:
    logger.info(
        "No OS credential store is available; credentials are kept in memory"
        " for this session."
    )
    return SessionCredentialStore()
  store = KeyringCredentialStore(backend)
  logger.info("Using the OS credential store (%s).", store.description)
  return store


_store_lock = threading.Lock()
_store: Optional[CredentialStore] = None


def get_credential_store() -> CredentialStore:
  """Returns the process-wide credential store, detecting it on first use."""
  global _store
  with _store_lock:
    if _store is None:
      _store = _create_store()
    return _store


def use_session_store() -> SessionCredentialStore:
  """Switches to in-memory session storage for the rest of this process."""
  global _store
  with _store_lock:
    if not isinstance(_store, SessionCredentialStore):
      logger.info("Using in-memory credential storage for this session.")
      _store = SessionCredentialStore()
    return _store


def reset_credential_store() -> None:
  """Clears session values and forgets the detected store (used by tests)."""
  global _store
  with _store_lock:
    if isinstance(_store, SessionCredentialStore):
      _store.clear()
    _store = None


def _clear_session_values() -> None:
  store = _store
  if isinstance(store, SessionCredentialStore):
    store.clear()


atexit.register(_clear_session_values)
