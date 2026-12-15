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

"""TLS configuration helpers backed by the OS certificate trust store."""

import importlib
import logging
import re
import ssl
import types

import certifi

logger = logging.getLogger(__name__)

# Oldest truststore release used at runtime. 0.10.5 makes concurrent TLS
# handshakes thread-safe on macOS/Windows and validates server_hostname and
# check_hostname like ssl.SSLContext. Keep in sync with the truststore lower
# bound in requirements.in (enforced by tests/tls_and_compat_test.py).
MIN_TRUSTSTORE_VERSION = "0.10.5"

_INSTALL_HINT = (
    "Install the locked dependencies with: "
    "pip install --require-hashes -r requirements.lock"
)

_truststore_injected = False


def _parse_release(version: str) -> tuple[int, ...] | None:
  """Returns the numeric release segment of a version, e.g. (0, 10, 5).

  Pre/post/dev suffixes are ignored ("1.0.0rc1" -> (1, 0, 0)). Returns None
  when the string does not start with a numeric release segment.
  """
  match = re.match(r"\d+(?:\.\d+)*", version.strip())
  if match is None:
    return None
  return tuple(int(part) for part in match.group(0).split("."))


_MIN_TRUSTSTORE_RELEASE = _parse_release(MIN_TRUSTSTORE_VERSION)


def _import_supported_truststore(required_api: str) -> types.ModuleType | None:
  """Returns the truststore module if it is installed and supported.

  Supported means truststore reports a version of at least
  MIN_TRUSTSTORE_VERSION and exposes `required_api`. Otherwise logs why the OS
  trust store cannot be used, so the fallback is never silent, and returns None.

  Args:
    required_api: Name of the truststore callable the caller needs.
  """
  try:
    truststore = importlib.import_module("truststore")
  except ImportError:
    logger.warning(
        "truststore package not installed; using default verified CA bundle. "
        "%s",
        _INSTALL_HINT,
    )
    return None

  version = getattr(truststore, "__version__", None)
  release = _parse_release(version) if isinstance(version, str) else None
  if release is None:
    logger.warning(
        "Could not determine the installed truststore version (minimum "
        "supported: %s); using default verified CA bundle. %s",
        MIN_TRUSTSTORE_VERSION,
        _INSTALL_HINT,
    )
    return None
  if release < _MIN_TRUSTSTORE_RELEASE:
    logger.warning(
        "truststore %s is older than the minimum supported version %s; "
        "using default verified CA bundle. %s",
        version,
        MIN_TRUSTSTORE_VERSION,
        _INSTALL_HINT,
    )
    return None
  if not callable(getattr(truststore, required_api, None)):
    logger.warning(
        "truststore %s does not provide truststore.%s; using default verified "
        "CA bundle. %s",
        version,
        required_api,
        _INSTALL_HINT,
    )
    return None
  return truststore


def configure_os_truststore() -> bool:
  """Configures Python SSL/urllib3/requests to use the OS trust store.

  Idempotent. Returns True when a supported truststore release (at least
  MIN_TRUSTSTORE_VERSION) was injected, False when falling back to the default
  verified trust store. Never disables certificate verification.
  """
  global _truststore_injected
  if _truststore_injected:
    return True
  truststore = _import_supported_truststore("inject_into_ssl")
  if truststore is None:
    return False
  truststore.inject_into_ssl()
  _truststore_injected = True
  logger.info(
      "Using the OS certificate trust store via truststore %s.",
      truststore.__version__,
  )
  return True


def create_ssl_context() -> ssl.SSLContext:
  """Returns a strict TLS SSLContext for aiohttp and other TLS clients.

  Uses truststore.SSLContext from a supported truststore release (at least
  MIN_TRUSTSTORE_VERSION) so enterprise proxy root CAs installed in the OS
  trust store are honored, falling back strictly to certifi's CA bundle.
  Certificate verification is never disabled.
  """
  truststore = _import_supported_truststore("SSLContext")
  if truststore is not None:
    ctx = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
  else:
    ctx = ssl.create_default_context(cafile=certifi.where())
  ctx.check_hostname = True
  ctx.verify_mode = ssl.CERT_REQUIRED
  return ctx
