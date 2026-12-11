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

"""Validation and normalization of Microsoft Entra tenant and client IDs."""

import hashlib
import re
from typing import Iterable, Optional

TENANT_ID_HINT = (
    "Tenant ID must be the Directory (tenant) ID GUID, for example"
    " 00000000-0000-0000-0000-000000000000, or a verified domain such as"
    " contoso.onmicrosoft.com."
)
CLIENT_ID_HINT = (
    "Each Client ID must be the Application (client) ID GUID from the app"
    " registration's Overview page."
)

_GUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
_DNS_LABEL_RE = re.compile(r"^(?!-)[a-z0-9-]{1,63}(?<!-)$")
_TLD_RE = re.compile(r"^(?:[a-z]{2,63}|xn--[a-z0-9-]{1,59})$")
_MAX_DOMAIN_LENGTH = 253
# Multi-tenant aliases are not valid for app-only (client credentials) sign-in.
_RESERVED_TENANTS = frozenset({"common", "organizations", "consumers"})


def is_guid(value: object) -> bool:
  """Returns True for a canonical, hyphenated GUID string."""
  return isinstance(value, str) and bool(_GUID_RE.fullmatch(value))


def normalize_client_id(value: object) -> str:
  """Returns the lowercase client ID GUID.

  Raises:
    ValueError: The value is not a canonical GUID.
  """
  candidate = value.strip() if isinstance(value, str) else ""
  if not is_guid(candidate):
    raise ValueError(CLIENT_ID_HINT)
  return candidate.lower()


def normalize_tenant_id(value: object) -> str:
  """Returns the lowercase tenant GUID or the ASCII (IDNA) tenant domain.

  Raises:
    ValueError: The value is neither a canonical GUID nor a valid DNS domain.
  """
  candidate = value.strip() if isinstance(value, str) else ""
  if is_guid(candidate):
    return candidate.lower()
  if not candidate:
    raise ValueError(TENANT_ID_HINT)
  try:
    domain = candidate.encode("idna").decode("ascii").lower()
  except UnicodeError as err:
    raise ValueError(TENANT_ID_HINT) from err
  labels = domain.split(".")
  if (
      len(domain) > _MAX_DOMAIN_LENGTH
      or domain in _RESERVED_TENANTS
      or len(labels) < 2
      or not all(_DNS_LABEL_RE.fullmatch(label) for label in labels)
      or not _TLD_RE.fullmatch(labels[-1])
  ):
    raise ValueError(TENANT_ID_HINT)
  return domain


def find_identifier_error(
    tenant_id: object, client_ids: Iterable[object]
) -> Optional[str]:
  """Returns a user-facing message for the first invalid ID, or None."""
  try:
    normalize_tenant_id(tenant_id)
  except ValueError:
    return TENANT_ID_HINT
  for client_id in client_ids:
    try:
      normalize_client_id(client_id)
    except ValueError:
      return CLIENT_ID_HINT
  return None


def certificate_storage_key(tenant_id: object, client_id: object) -> str:
  """Returns the directory and credential-store key for an app's certificate.

  The key is "<tenant-guid>_<client-guid>" when the tenant is given as its GUID
  (the tid). For a domain, the tenant part is the first 32 hex characters of
  the domain's SHA-256 digest. Both forms contain only [0-9a-f_-].

  Raises:
    ValueError: Either ID is invalid.
  """
  tenant = normalize_tenant_id(tenant_id)
  client = normalize_client_id(client_id)
  if not is_guid(tenant):
    tenant = hashlib.sha256(tenant.encode("ascii")).hexdigest()[:32]
  return f"{tenant}_{client}"
