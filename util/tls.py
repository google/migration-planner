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

import logging
import ssl

import certifi

logger = logging.getLogger(__name__)

_truststore_injected = False


def configure_os_truststore() -> bool:
  """Configures Python SSL/urllib3/requests to use the OS trust store.

  Idempotent. Returns True when truststore injection succeeded, False when
  falling back to the default verified trust store. Never disables certificate
  verification.
  """
  global _truststore_injected
  if _truststore_injected:
    return True
  try:
    import truststore  # pylint: disable=g-import-not-at-top

    truststore.inject_into_ssl()
    _truststore_injected = True
    return True
  except ImportError:
    logger.warning(
        "truststore package not installed; using default verified CA bundle."
    )
    return False


def create_ssl_context() -> ssl.SSLContext:
  """Returns a strict TLS SSLContext for aiohttp and other TLS clients.

  Uses truststore.SSLContext when available so enterprise proxy root CAs
  installed in the OS trust store are honored, falling back strictly to
  certifi's CA bundle. Certificate verification is never disabled.
  """
  try:
    import truststore  # pylint: disable=g-import-not-at-top

    ctx = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
  except ImportError:
    ctx = ssl.create_default_context(cafile=certifi.where())
  ctx.check_hostname = True
  ctx.verify_mode = ssl.CERT_REQUIRED
  return ctx
