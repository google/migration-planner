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
from typing import Any, Callable, Dict, Iterable, List
import urllib.parse

RAW_OUTPUT_ENV = "MP_IT_RAW_OUTPUT"
SECRET, TENANT_ID, CLIENT_ID = "<SECRET>", "<TENANT_ID>", "<CLIENT_ID>"
TENANT, USER, SITE, OTHER = "<TENANT>", "<USER>", "<SITE>", "<OTHER>"
DEFAULT_HTTP_ERROR_MAX_LEN = 300
_MIN_LENGTH = 4

_BEARER_RE = re.compile(r"(Bearer\s+)[A-Za-z0-9\-._~+/]+=*", re.IGNORECASE)
# The trailing lookahead (instead of \b) keeps a token that ends in '-' fully
# covered, so tokens of this shape never need to be registered individually.
_JWT_RE = re.compile(
    r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+(?![A-Za-z0-9_-])"
)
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
# The lookbehind lets a match start only at the beginning of a host label, so
# long hyphenated runs are scanned once instead of once per hyphen.
_M365_HOST_RE = re.compile(
    r"(?<![A-Za-z0-9-])[A-Za-z0-9-]+(?:-(?:my|admin))?"
    r"\.(?:sharepoint|onmicrosoft)\.com\b",
    re.IGNORECASE,
)


def _url_encoded(value: str) -> str:
  return urllib.parse.quote(value, safe="")


def _mask_home(
    text: str, home: str | None = None, ignore_case: bool | None = None
) -> str:
  r"""Replaces the user's home directory with <HOME>.

  Windows paths are case-insensitive, so there the same folder can be logged
  as 'C:\Users\name' or 'c:\users\name'; both are replaced.

  Args:
    text: Log or error string to scrub.
    home: Optional home directory override for testing.
    ignore_case: Whether to match the home prefix case-insensitively.

  Returns:
    The input text with occurrences of the home path replaced by <HOME>.
  """
  if home is None:
    home = os.path.expanduser("~")
  if len(home) <= 1:
    return text
  if ignore_case is None:
    ignore_case = os.name == "nt"
  if ignore_case:
    return re.sub(
        re.escape(home), lambda _: "<HOME>", text, flags=re.IGNORECASE
    )
  return text.replace(home, "<HOME>")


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
    self._tenant_ids: set[str] = set()
    self._client_ids: set[str] = set()
    self._entries: set[str] = set()
    self._secrets_pattern: re.Pattern[str] | None = None
    self._secrets_dirty: bool = False
    self._pii_context_fn: Callable[[str], str] | None = None
    self._pii_dirty: bool = False

  def clear(self) -> None:
    """Clears all registered secrets and tenant context (primarily for tests)."""
    with self._lock:
      self._secrets.clear()
      self._tenant_ids.clear()
      self._client_ids.clear()
      self._entries.clear()
      self._secrets_pattern = None
      self._secrets_dirty = False
      self._pii_context_fn = None
      self._pii_dirty = False

  def register_secret(self, value: str | None) -> None:
    """Registers a runtime secret value and its URL-encoded form.

    Values shaped like a JWT are skipped; the built-in token pattern covers
    them without registration.
    """
    if not value or not isinstance(value, str):
      return
    cleaned = value.strip()
    if len(cleaned) < _MIN_LENGTH:
      return
    # Access tokens are replaced by _JWT_RE on every line already. Registering
    # each refreshed token would grow the value pattern for the whole run and
    # force a rebuild of it on every refresh.
    if _JWT_RE.fullmatch(cleaned):
      return
    with self._lock:
      changed = False
      if cleaned not in self._secrets:
        self._secrets.add(cleaned)
        changed = True
      encoded = _url_encoded(cleaned)
      if len(encoded) >= _MIN_LENGTH and encoded not in self._secrets:
        self._secrets.add(encoded)
        changed = True
      if changed:
        self._secrets_dirty = True
        self._pii_dirty = True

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
      changed = False
      if tenant_id and len(tenant_id.strip()) >= _MIN_LENGTH:
        tid = tenant_id.strip()
        if tid not in self._tenant_ids:
          self._tenant_ids.add(tid)
          changed = True
      if client_id and len(client_id.strip()) >= _MIN_LENGTH:
        cid = client_id.strip()
        if cid not in self._client_ids:
          self._client_ids.add(cid)
          changed = True
      for item in (*users, *sites):
        if item and isinstance(item, str):
          s = item.strip()
          if (_is_site(s) or "@" in s) and s not in self._entries:
            self._entries.add(s)
            changed = True
      if changed:
        self._pii_dirty = True

  def _get_secrets_pattern(self) -> re.Pattern[str] | None:
    with self._lock:
      if self._secrets_dirty:
        if self._secrets:
          longest_first = sorted(self._secrets, key=len, reverse=True)
          self._secrets_pattern = re.compile(
              "|".join(re.escape(val) for val in longest_first)
          )
        else:
          self._secrets_pattern = None
        self._secrets_dirty = False
      return self._secrets_pattern

  def _get_pii_context_fn(self) -> Callable[[str], str] | None:
    with self._lock:
      if self._pii_dirty or (
          self._pii_context_fn is None
          and (self._tenant_ids or self._client_ids or self._entries)
      ):
        if self._tenant_ids or self._client_ids or self._entries:
          tenant_ids = sorted(self._tenant_ids)
          client_ids = sorted(self._client_ids)
          self._pii_context_fn = build(
              {
                  "TENANT_ID": tenant_ids[0] if tenant_ids else "",
                  "CLIENT_ID": client_ids[0] if client_ids else "",
                  "CLIENT_SECRET": "",
              },
              list(self._entries),
              secrets=list(self._secrets),
              honor_raw_env=False,
              extra_tenant_ids=tenant_ids[1:],
              extra_client_ids=client_ids[1:],
          )
        else:
          self._pii_context_fn = None
        self._pii_dirty = False
      return self._pii_context_fn

  def sanitize_secrets(self, text: Any) -> str:
    """Strips secrets, bearer tokens, JWTs, and credential key-value pairs."""
    if text is None:
      return ""
    result = str(text)

    pattern = self._get_secrets_pattern()
    if pattern is not None:
      result = pattern.sub(SECRET, result)

    result = _BEARER_RE.sub(rf"\1{SECRET}", result)
    result = _JWT_RE.sub(SECRET, result)
    result = _SECRET_KV_RE.sub(rf"\1{SECRET}", result)
    return result

  def sanitize_pii(self, text: Any) -> str:
    """Sanitizes secrets plus tenant identifiers, emails, UPNs, URLs, and home paths."""
    result = self.sanitize_secrets(text)

    # Mask whole addresses first. Replacing the tenant domain beforehand would
    # leave 'name@<TENANT>', which no longer looks like an address.
    result = _EMAIL_RE.sub(USER, result)

    context_redact = self._get_pii_context_fn()
    if context_redact is not None:
      result = context_redact(result)

    result = _ONEDRIVE_PATH_RE.sub(rf"\1{USER}", result)
    result = _SITE_PATH_RE.sub(rf"\1{SITE}", result)
    result = _M365_HOST_RE.sub(TENANT, result)

    return _mask_home(result)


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


def truncate(text: str, max_len: int = DEFAULT_HTTP_ERROR_MAX_LEN) -> str:
  """Truncates text to at most max_len characters with a trailing ellipsis."""
  if max_len <= 0 or len(text) <= max_len:
    return text
  if max_len <= 3:
    return text[:max_len]
  return text[: max_len - 3].rstrip() + "..."


def _summary_parts_from_payload(
    parsed: Dict[str, Any],
) -> tuple[list[str], list[str]]:
  """Extracts code, message and identifier fields from a parsed JSON payload.

  Args:
    parsed: Decoded JSON error response dictionary.

  Returns:
    Identifier fields first, then verbose text fields, so identifiers stay
    intact when the combined summary is truncated.
  """
  head_parts: list[str] = []
  tail_parts: list[str] = []

  if "odata.error" in parsed and isinstance(parsed["odata.error"], dict):
    parsed = {"error": parsed["odata.error"]}

  err_val = parsed.get("error")
  if isinstance(err_val, str) and err_val:
    head_parts.append(f"error={err_val}")
  elif isinstance(err_val, dict):
    code = err_val.get("code")
    msg = err_val.get("message")
    if isinstance(msg, dict):
      msg = msg.get("value")
    if code:
      head_parts.append(f"code={code}")
    if msg:
      tail_parts.append(f"message={msg}")

  corr_id = parsed.get("correlation_id") or parsed.get("trace_id")
  if isinstance(corr_id, str) and corr_id:
    head_parts.append(f"correlation_id={corr_id}")

  inner = err_val.get("innerError") if isinstance(err_val, dict) else None
  if isinstance(inner, dict):
    req_id = inner.get("request-id") or inner.get("client-request-id")
    if isinstance(req_id, str) and req_id:
      head_parts.append(f"request_id={req_id}")

  desc = parsed.get("error_description")
  if isinstance(desc, str) and desc:
    # Place verbose Entra prose after identifiers so correlation IDs stay intact.
    tail_parts.append(f"description={desc}")

  return head_parts, tail_parts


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

  head_parts: list[str] = []
  tail_parts: list[str] = []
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
    head_parts, tail_parts = _summary_parts_from_payload(parsed)

  summary_parts = head_parts + tail_parts
  combined = "; ".join(summary_parts) if summary_parts else raw_str
  cleaned = " ".join(sanitize_secrets(combined).split())
  return truncate(cleaned, max_len)


def format_batch_item_summary(
    item: Any, max_len: int = DEFAULT_HTTP_ERROR_MAX_LEN
) -> str:
  """Summarizes one Graph batch sub-response for logs.

  The summary holds the item id and status. When the body is a JSON object,
  its code, request id and message fields are added. A body of any other
  shape contributes no content, so payload data stays out of logs.
  """
  if not isinstance(item, dict):
    return ""

  parts = [f"id={item.get('id')}", f"status={item.get('status')}"]
  body = item.get("body")
  if isinstance(body, dict):
    head_parts, tail_parts = _summary_parts_from_payload(body)
    parts += head_parts + tail_parts

  cleaned = " ".join(sanitize_secrets("; ".join(parts)).split())
  return truncate(cleaned, max_len)


def build(
    credentials: Dict[str, str],
    entries: Iterable[str],
    secrets: Iterable[str] = (),
    *,
    honor_raw_env: bool = True,
    extra_tenant_ids: Iterable[str] = (),
    extra_client_ids: Iterable[str] = (),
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
  add(extra_tenant_ids, TENANT_ID)
  if credentials.get("CLIENT_ID"):
    add([credentials["CLIENT_ID"]], CLIENT_ID)
  add(extra_client_ids, CLIENT_ID)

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
    return _mask_home(value, home)

  return redact
