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

"""JWT role inspection and per-mode permission validation helpers."""

import base64
from dataclasses import dataclass, field
import json
from typing import Any, Iterable, Sequence, Union

from util import identifiers


TEARDOWN_REMINDER = (
    "[REMINDER] Scan complete. When your assessment is finished, revoke admin "
    "consent, delete client secrets/certificates, and remove any temporary "
    "Microsoft Entra ID App Registrations used for this scan."
)

# Notable over-privileged roles across Microsoft Graph and SharePoint REST.
HIGH_PRIVILEGE_ROLES: frozenset[str] = frozenset({
    "Application.ReadWrite.All",
    "Calendars.ReadWrite",
    "Contacts.ReadWrite",
    "Directory.Read.All",
    "Directory.ReadWrite.All",
    "Files.ReadWrite.All",
    "Group.ReadWrite.All",
    "Mail.ReadWrite",
    "Mail.Send",
    "MailboxItem.Read.All",
    "RoleManagement.ReadWrite.Directory",
    "Sites.FullControl.All",
    "Sites.Manage.All",
    "Sites.ReadWrite.All",
    "User.ReadWrite.All",
})

SHAREPOINT_ALLOWED_ROLES: frozenset[str] = frozenset({
    "Sites.Read.All",
    "Sites.Selected",
})

SHAREPOINT_OVERPRIVILEGED_ROLES: frozenset[str] = frozenset({
    "Sites.FullControl.All",
    "Sites.Manage.All",
    "Sites.ReadWrite.All",
})


class PermissionsNotConfirmedError(ValueError):
  """The user chose not to continue with an app's extra permissions."""

  def __init__(self, client_id: str, roles: Iterable[str]) -> None:
    self.client_id = client_id
    self.roles = frozenset(roles)
    super().__init__(
        f"Scan cancelled: App {str(client_id)[:5]}... has extra permissions "
        f"({', '.join(sorted(self.roles))})"
    )


@dataclass(frozen=True)
class ScopeRequirement:
  """Represents a required API role with optional higher-privilege alternatives."""

  preferred: str
  alternatives: tuple[str, ...] = ()
  rbac_fallback_allowed: bool = False


ScopeSpec = Union[str, ScopeRequirement]


@dataclass
class ScopeValidationResult:
  """Structured outcome of validating a JWT's granted roles."""

  granted_roles: set[str] = field(default_factory=set)
  missing_requirements: list[str] = field(default_factory=list)
  higher_than_needed_warnings: list[str] = field(default_factory=list)
  unexpected_roles: set[str] = field(default_factory=set)
  high_privilege_roles: set[str] = field(default_factory=set)
  rbac_fallback_roles: list[str] = field(default_factory=list)


def decode_jwt_claims(token: str) -> dict[str, Any]:
  """Decodes and returns the JSON payload claims of a JWT access token."""
  parts = token.split(".")
  if len(parts) < 2:
    raise ValueError("Access token is not a valid JWT.")
  payload_part = parts[1]
  payload_part += "=" * (-len(payload_part) % 4)
  decoded_bytes = base64.urlsafe_b64decode(payload_part)
  payload = json.loads(decoded_bytes)
  if not isinstance(payload, dict):
    raise ValueError("JWT payload is not a JSON object.")
  return payload


def decode_jwt_roles(token: str) -> set[str]:
  """Extracts the 'roles' claim from a JWT access token payload."""
  payload = decode_jwt_claims(token)
  roles = payload.get("roles", [])
  if not isinstance(roles, list):
    return set()
  return {str(role) for role in roles}


def decode_jwt_tenant_id(token: str) -> str | None:
  """Extracts the canonical lowercase tenant GUID from a JWT's 'tid' claim."""
  payload = decode_jwt_claims(token)
  raw_tid = payload.get("tid")
  if not isinstance(raw_tid, str):
    return None
  candidate = raw_tid.strip()
  if not identifiers.is_guid(candidate):
    return None
  return candidate.lower()


def validate_token_roles(
    granted_roles: Iterable[str],
    required_scopes: Sequence[ScopeSpec] | None = None,
    allowed_roles: Iterable[str] | None = None,
) -> ScopeValidationResult:
  """Validates granted JWT roles against required scopes and per-mode allowlist."""
  granted = set(granted_roles)
  result = ScopeValidationResult(granted_roles=granted)

  for spec in required_scopes or ():
    if isinstance(spec, str):
      if spec not in granted:
        result.missing_requirements.append(spec)
    else:
      if spec.preferred in granted:
        continue
      matched_alt = next(
          (alt for alt in spec.alternatives if alt in granted), None
      )
      if matched_alt is not None:
        result.higher_than_needed_warnings.append(
            f"Token grants '{matched_alt}' where '{spec.preferred}' is "
            "sufficient; consider downgrading to the narrower permission."
        )
      elif spec.rbac_fallback_allowed:
        result.rbac_fallback_roles.append(spec.preferred)
      else:
        accepted = ", ".join((spec.preferred, *spec.alternatives))
        result.missing_requirements.append(accepted)

  if allowed_roles is not None:
    allowed = set(allowed_roles)
    result.unexpected_roles = granted - allowed
    result.high_privilege_roles = result.unexpected_roles & HIGH_PRIVILEGE_ROLES
  else:
    result.high_privilege_roles = granted & HIGH_PRIVILEGE_ROLES

  return result


def validate_sharepoint_token_roles(
    token: str,
    allowed_roles: Iterable[str] | None = None,
) -> ScopeValidationResult:
  """Decodes and validates roles on a SharePoint REST JWT access token."""
  granted = decode_jwt_roles(token)
  effective_allowed = (
      set(allowed_roles)
      if allowed_roles is not None
      else set(SHAREPOINT_ALLOWED_ROLES)
  )
  result = validate_token_roles(
      granted_roles=granted,
      required_scopes=None,
      allowed_roles=effective_allowed,
  )
  result.high_privilege_roles |= granted & SHAREPOINT_OVERPRIVILEGED_ROLES
  return result
