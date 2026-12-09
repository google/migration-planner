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

"""Redaction utilities for runtime logs, HTTP error formatting, and exports."""

import json
import os
import re
import threading
import urllib.parse
from typing import Any, Callable, Dict, Iterable, List

RAW_OUTPUT_ENV = "MP_IT_RAW_OUTPUT"
SECRET, TENANT_ID, CLIENT_ID = "<SECRET>", "<TENANT_ID>", "<CLIENT_ID>"
TENANT, USER, SITE, OTHER = "<TENANT>", "<USER>", "<SITE>", "<OTHER>"
DEFAULT_HTTP_ERROR_MAX_LEN = 300
_MIN_LENGTH = 4

_BEARER_RE = re.compile(r"(Bearer\s+)[A-Za-z0-9\-._~+/]+=*", re.IGNORECASE)
_JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b")
_SECRET_KV_RE = re.compile(
    r"((?:client_secret|client_assertion|access_token|refresh_token|id_token)"
    r"\s*(?:=|:)\s*['\"]?)([^&'\"\s,;}{]+)",
    re.IGNORECASE,
)
_EMAIL_RE = re.compile(
    r"(?<![A-Za-z0-9._%+#-])"
    r"[A-Za-z0-9._%+#-]+(?:@|%40)[A-Za-z0-9.-]+\.[A-Za-z]{2,}"
    r"(?![A-Za-z0-9-])",
    re.IGNORECASE,
)
_ONEDRIVE_PATH_RE = re.compile(
    r"(/personal/)[^/\s'\"<>]+",
    re.IGNORECASE,
)
_SITE_PATH_RE = re.compile(
    r"(/sites/)[^/\s'\"<>]+",
    re.IGNORECASE,
)
_M365_HOST_RE = re.compile(
    r"\b[A-Za-z0-9-]+(?:-(?:my|admin))?\.(?:sharepoint|onmicrosoft)\.com\b",
    re.IGNORECASE,
)
_UUID_RE = re.compile(
    r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b",
    re.IGNORECASE,
)


def _url_encoded(value: str) -> str:
  return urllib.parse.quote(value, safe="")


def _user_forms(email: str) -> List[str]:
  """The ways a user's email address can appear in tool output."""
  forms = [
      email,
      _url_encoded(email),
      re.sub(r"[^A-Za-z0-9]", "_", email),
  ]
  local_part = email.split("@")[0]
  if local_part:
    forms.append(local_part)
  return forms


def _site_forms(url: str) -> List[str]:
  """The ways a site's address can appear in tool output."""
  url = url.rstrip("/")
  path = urllib.parse.urlparse(url).path.rstrip("/")
  forms = [url, _url_encoded(url)]
  if path:
    forms += [path, path.rsplit("/", 1)[-1]]
  return forms


def _tenant_forms(name: str) -> List[str]:
  """The ways a tenant's domain name can appear."""
  return [
      f"{name}.onmicrosoft.com",
      f"{name}-my.sharepoint.com",
      f"{name}-admin.sharepoint.com",
      f"{name}.sharepoint.com",
      f"{name}_onmicrosoft_com",
      name,
  ]


def _tenant_name(entry: str) -> str:
  """Returns the tenant's name from a user's email or a site URL."""
  if _is_site(entry):
    host = urllib.parse.urlparse(entry).netloc
    return re.sub(r"-(my|admin)$", "", host.split(".")[0])
  return entry.split("@")[1].split(".")[0]


def _is_site(entry: str) -> bool:
  return entry.lower().startswith("http")


class RuntimeRedactor:
  """Thread-safe registry holding active runtime secrets and tenant context."""

  def __init__(self) -> None:
    self._lock = threading.Lock()
    self._secrets: set[str] = set()
    self._tenant_id: str | None = None
    self._client_id: str | None = None
    self._entries: set[str] = set()

  def clear(self) -> None:
    """Clears all registered secrets and tenant context (primarily for tests)."""
    with self._lock:
      self._secrets.clear()
      self._tenant_id = None
      self._client_id = None
      self._entries.clear()

  def register_secret(self, value: str | None) -> None:
    """Registers a runtime secret value and its URL-encoded form."""
    if not value or not isinstance(value, str):
      return
    cleaned = value.strip()
    if len(cleaned) < _MIN_LENGTH:
      return
    with self._lock:
      self._secrets.add(cleaned)
      encoded = _url_encoded(cleaned)
      if len(encoded) >= _MIN_LENGTH:
        self._secrets.add(encoded)

  def register_context(
      self,
      *,
      tenant_id: str | None = None,
      client_id: str | None = None,
      users: Iterable[str] = (),
      sites: Iterable[str] = (),
  ) -> None:
    """Registers known tenant identifiers, users, and site URLs."""
    with self._lock:
      if tenant_id and len(tenant_id.strip()) >= _MIN_LENGTH:
        self._tenant_id = tenant_id.strip()
      if client_id and len(client_id.strip()) >= _MIN_LENGTH:
        self._client_id = client_id.strip()
      for item in (*users, *sites):
        if item and isinstance(item, str):
          s = item.strip()
          if _is_site(s) or "@" in s:
            self._entries.add(s)

  def sanitize_secrets(self, text: Any) -> str:
    """Strips secrets, bearer tokens, JWTs, and local home directory paths."""
    if text is None:
      return ""
    result = str(text)

    with self._lock:
      secrets_snapshot = sorted(self._secrets, key=len, reverse=True)

    for secret_val in secrets_snapshot:
      if secret_val in result:
        result = result.replace(secret_val, SECRET)

    result = _BEARER_RE.sub(rf"\1{SECRET}", result)
    result = _JWT_RE.sub(SECRET, result)
    result = _SECRET_KV_RE.sub(rf"\1{SECRET}", result)

    home = os.path.expanduser("~")
    if len(home) > 1 and home in result:
      result = result.replace(home, "<HOME>")

    return result

  def sanitize_pii(self, text: Any) -> str:
    """Sanitizes secrets plus tenant identifiers, emails, UPNs, and SharePoint URLs."""
    result = self.sanitize_secrets(text)

    with self._lock:
      tenant_id = self._tenant_id
      client_id = self._client_id
      entries = list(self._entries)
      secrets = list(self._secrets)

    if tenant_id or client_id or entries:
      context_redact = build(
          {
              "TENANT_ID": tenant_id or "",
              "CLIENT_ID": client_id or "",
              "CLIENT_SECRET": "",
          },
          entries,
          secrets=secrets,
          honor_raw_env=False,
      )
      result = context_redact(result)

    result = _ONEDRIVE_PATH_RE.sub(rf"\1{USER}", result)
    result = _SITE_PATH_RE.sub(rf"\1{SITE}", result)
    result = _EMAIL_RE.sub(USER, result)
    result = _M365_HOST_RE.sub(TENANT, result)
    return result


_DEFAULT_REDACTOR = RuntimeRedactor()


def register_secret(value: str | None) -> None:
  _DEFAULT_REDACTOR.register_secret(value)


def register_context(
    *,
    tenant_id: str | None = None,
    client_id: str | None = None,
    users: Iterable[str] = (),
    sites: Iterable[str] = (),
) -> None:
  _DEFAULT_REDACTOR.register_context(
      tenant_id=tenant_id, client_id=client_id, users=users, sites=sites
  )


def sanitize_secrets(text: Any) -> str:
  return _DEFAULT_REDACTOR.sanitize_secrets(text)


def sanitize_pii(text: Any) -> str:
  return _DEFAULT_REDACTOR.sanitize_pii(text)


def clear_registered() -> None:
  _DEFAULT_REDACTOR.clear()


def _truncate(text: str, max_len: int) -> str:
  if max_len <= 0 or len(text) <= max_len:
    return text
  if max_len <= 3:
    return text[:max_len]
  return text[: max_len - 3].rstrip() + "..."


def format_http_error(
    response: Any, max_len: int = DEFAULT_HTTP_ERROR_MAX_LEN
) -> str:
  """Extracts safe structured summary fields from an HTTP error response."""
  if response is None:
    return ""

  raw_text = getattr(response, "text", None)
  if raw_text is None:
    return ""
  raw_str = str(raw_text).strip()
  if not raw_str:
    return ""

  summary_parts: list[str] = []
  parsed: Any = None
  try:
    json_fn = getattr(response, "json", None)
    if callable(json_fn):
      parsed = json_fn()
  except Exception:
    parsed = None

  if parsed is None and raw_str.startswith(("{", "[")):
    try:
      parsed = json.loads(raw_str)
    except Exception:
      parsed = None

  if isinstance(parsed, dict):
    if "odata.error" in parsed and isinstance(parsed["odata.error"], dict):
      parsed = {"error": parsed["odata.error"]}

    err_val = parsed.get("error")
    if isinstance(err_val, str) and err_val:
      summary_parts.append(f"error={err_val}")
    elif isinstance(err_val, dict):
      code = err_val.get("code")
      msg = err_val.get("message")
      if isinstance(msg, dict):
        msg = msg.get("value")
      if code:
        summary_parts.append(f"code={code}")
      if msg:
        summary_parts.append(f"message={msg}")

    desc = parsed.get("error_description")
    if isinstance(desc, str) and desc:
      # Entra error_description can end with verbose Trace ID / Timestamp prose.
      summary_parts.append(f"description={desc}")

    corr_id = parsed.get("correlation_id") or parsed.get("trace_id")
    if isinstance(corr_id, str) and corr_id:
      summary_parts.append(f"correlation_id={corr_id}")

    inner = err_val.get("innerError") if isinstance(err_val, dict) else None
    if isinstance(inner, dict):
      req_id = inner.get("request-id") or inner.get("client-request-id")
      if isinstance(req_id, str) and req_id:
        summary_parts.append(f"request_id={req_id}")

  combined = "; ".join(summary_parts) if summary_parts else raw_str
  cleaned = " ".join(sanitize_secrets(combined).split())
  return _truncate(cleaned, max_len)


def build(
    credentials: Dict[str, str],
    entries: Iterable[str],
    secrets: Iterable[str] = (),
    *,
    honor_raw_env: bool = True,
) -> Callable[[str], str]:
  """Returns a function that replaces tenant details in text with placeholders."""
  if honor_raw_env and os.environ.get(RAW_OUTPUT_ENV):
    return str

  placeholders: Dict[str, str] = {}

  def add(forms: Iterable[str], placeholder: str) -> None:
    for form in forms:
      if form and len(form) >= _MIN_LENGTH:
        placeholders.setdefault(form.lower(), placeholder)

  secret_values = []
  if credentials.get("CLIENT_SECRET"):
    secret_values.append(credentials["CLIENT_SECRET"])
  secret_values.extend(s for s in secrets if s)
  for secret in secret_values:
    add([secret, _url_encoded(secret)], SECRET)

  if credentials.get("TENANT_ID"):
    add([credentials["TENANT_ID"]], TENANT_ID)
  if credentials.get("CLIENT_ID"):
    add([credentials["CLIENT_ID"]], CLIENT_ID)

  cleaned_entries = [str(entry).strip() for entry in entries]
  cleaned_entries = [
      entry for entry in cleaned_entries if _is_site(entry) or "@" in entry
  ]
  for entry in cleaned_entries:
    if _is_site(entry):
      add(_site_forms(entry), SITE)
    else:
      add(_user_forms(entry), USER)
  for entry in cleaned_entries:
    add(_tenant_forms(_tenant_name(entry)), TENANT)

  if placeholders:
    longest_first = sorted(placeholders, key=len, reverse=True)
    pattern = re.compile(
        "|".join(re.escape(text) for text in longest_first), re.IGNORECASE
    )
  else:
    pattern = None

  home = os.path.expanduser("~")

  def redact(text: str) -> str:
    value = str(text)
    if pattern is not None:
      value = pattern.sub(
          lambda match: placeholders[match.group(0).lower()], value
      )
    return value.replace(home, "<HOME>") if len(home) > 1 else value

  return redact
