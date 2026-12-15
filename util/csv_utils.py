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

"""CSV export formatting helpers and shared CSV-to-Graph entity resolution."""

from concurrent.futures import ThreadPoolExecutor, as_completed
import re
import threading
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple
import urllib.parse

from util import redactor
from util import security_validators
from util.constants import GRAPH_BASE_URL
import pandas as pd
import requests

_FORMULA_PREFIXES = ("=", "+", "-", "@", "\t", "\r")
_NUMERIC_RE = re.compile(r"^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$")
# A plain address such as '-ops@example.com' has to stay intact in batch files
# that other tools read. The character set leaves out everything a spreadsheet
# formula needs to call a function or reference another document. Apostrophes
# and '#' are allowed in the local part so names such as "-o'neil@example.com"
# and guest '#EXT#' addresses also stay intact.
_PLAIN_EMAIL_RE = re.compile(
    r"^[+-][A-Za-z0-9._%+'#-]*@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+$"
)
DEFAULT_HTTP_TIMEOUT: Tuple[int, int] = security_validators.DEFAULT_HTTP_TIMEOUT
_MAX_ERROR_TEXT_LEN = 300


def sanitize_csv_cell(value: Any) -> Any:
  """Prefixes string cells starting with spreadsheet formula characters."""
  if (
      isinstance(value, str)
      and value
      and value[0] in _FORMULA_PREFIXES
      and value != "-"
      and not _NUMERIC_RE.fullmatch(value)
      and not _PLAIN_EMAIL_RE.fullmatch(value)
  ):
    return "'" + value
  return value


def sanitize_dataframe(df: pd.DataFrame) -> pd.DataFrame:
  """Returns a copy of df with string cells normalized for CSV export."""
  sanitized = df.copy()
  sanitized.columns = [
      sanitize_csv_cell(col) if isinstance(col, str) else col
      for col in sanitized.columns
  ]
  # Columns are addressed by position so repeated column names are handled.
  for idx in range(sanitized.shape[1]):
    series = sanitized.iloc[:, idx]
    dtype = series.dtype
    if isinstance(dtype, pd.CategoricalDtype):
      sanitized.isetitem(idx, series.astype(object).map(sanitize_csv_cell))
    elif pd.api.types.is_object_dtype(dtype) or pd.api.types.is_string_dtype(
        dtype
    ):
      sanitized.isetitem(idx, series.map(sanitize_csv_cell))
  return sanitized


def safe_to_csv(df: pd.DataFrame, path_or_buf: Any, **kwargs: Any) -> Any:
  """Normalizes string cells in df before writing CSV output."""
  return sanitize_dataframe(df).to_csv(path_or_buf, **kwargs)


def safe_writerow(writer: Any, row: Iterable[Any]) -> Any:
  """Writes a single CSV row after normalizing any string cells."""
  return writer.writerow([sanitize_csv_cell(cell) for cell in row])


class SafeCsvWriter:
  """Wraps a stdlib csv.writer so every row is normalized before writing."""

  def __init__(self, writer: Any) -> None:
    self._writer = writer

  def writerow(self, row: Iterable[Any]) -> Any:
    return safe_writerow(self._writer, row)

  def writerows(self, rows: Iterable[Iterable[Any]]) -> None:
    for row in rows:
      self.writerow(row)


def _summarize_exception(exc: Exception) -> str:
  """Returns a single-line, secret-free summary of an exception."""
  summary = redactor.sanitize_secrets(f"{type(exc).__name__}: {exc}")
  return redactor.truncate(" ".join(summary.split()), _MAX_ERROR_TEXT_LEN)


def _summarize_http_status(response: Any) -> str:
  """Returns the HTTP status plus structured, secret-free Graph response fields."""
  detail = redactor.format_http_error(response, _MAX_ERROR_TEXT_LEN)
  if detail:
    return f"HTTP {response.status_code}: {detail}"
  return f"HTTP {response.status_code}"


def _retry_delay(response: Any, attempt: int, max_wait: float = 30.0) -> float:
  """Returns Retry-After seconds (clamped) if valid, else exponential backoff."""
  headers = getattr(response, "headers", None)
  retry_after = headers.get("Retry-After") if hasattr(headers, "get") else None
  if isinstance(retry_after, (int, float, str)):
    try:
      return min(max(float(retry_after), 0.0), max_wait)
    except (ValueError, TypeError):
      pass
  return float(1 << attempt)


def resolve_users_from_csv(
    manager: Any,
    emails: List[str],
    stop_event: threading.Event,
    log_func: Optional[Callable[[str], None]] = None,
    ui_update: Optional[Callable[..., None]] = None,
    url: Optional[str] = None,
    entity_label: str = "user",
    timeout: Tuple[int, int] | float = DEFAULT_HTTP_TIMEOUT,
) -> List[Dict[str, Any]]:
  """Resolves user or group records from CSV entries via Microsoft Graph."""
  if not emails:
    return []

  def _log(msg: str) -> None:
    if log_func is not None:
      log_func(msg)

  def _notify(count: int) -> None:
    if ui_update is not None:
      ui_update("user_discovery", count=count, status="Resolving CSV...")

  resolved: List[Dict[str, Any]] = []
  custom_url_provided = url is not None
  throttle_lock = threading.Lock()
  throttled_until = 0.0

  def _wait_for_shared_cooldown() -> None:
    with throttle_lock:
      remaining = throttled_until - time.monotonic()
    if remaining > 0:
      stop_event.wait(remaining)

  def _record_shared_cooldown(delay: float) -> None:
    nonlocal throttled_until
    if delay <= 0:
      return
    with throttle_lock:
      throttled_until = max(throttled_until, time.monotonic() + delay)

  def resolve_one(email: str):
    if stop_event.is_set():
      return None, None
    errors: List[str] = []
    token_data = None
    s = manager.get_session()
    try:
      # Escape single quotes for OData, then percent-encode reserved characters
      # such as '#' (guest '#EXT#' UPNs) and '+' before URL interpolation.
      cln = urllib.parse.quote(email.replace("'", "''"), safe="")
      if custom_url_provided:
        target_urls = [url.format(GRAPH_BASE_URL=GRAPH_BASE_URL, cln=cln)]
      else:
        target_urls = [
            (
                f"{GRAPH_BASE_URL}/users?$filter=userPrincipalName eq"
                f" '{cln}'&$select=id,userPrincipalName"
            ),
            (
                f"{GRAPH_BASE_URL}/users?$filter=mail eq"
                f" '{cln}'&$select=id,userPrincipalName"
            ),
            (
                f"{GRAPH_BASE_URL}/users?$filter=proxyAddresses/any(c:c eq"
                f" 'smtp:{cln}')&$select=id,userPrincipalName"
            ),
        ]
      for u in target_urls:
        lookup_error = None
        for attempt in range(3):
          _wait_for_shared_cooldown()
          if stop_event.is_set():
            return None, None
          if token_data is None:
            token_data = manager.get_valid_token_slot(log_func)
          h = {
              "Authorization": f"Bearer {token_data['token']}",
              "ConsistencyLevel": "eventual",
          }
          try:
            r = s.get(u, headers=h, timeout=timeout)
            if r.status_code in (429, 503):
              lookup_error = f"HTTP {r.status_code} after 3 attempts"
              if attempt < 2:
                delay = _retry_delay(r, attempt)
                _record_shared_cooldown(delay)
                manager.return_token_slot(token_data)
                token_data = None
                stop_event.wait(delay)
              continue
            if r.status_code == 200 and r.json().get("value"):
              return r.json()["value"][0], errors
            if r.status_code == 200:
              lookup_error = None
            else:
              lookup_error = _summarize_http_status(r)
            break
          except (requests.RequestException, ValueError) as exc:
            lookup_error = _summarize_exception(exc)
            if isinstance(exc, security_validators.DisallowedHostError):
              break
            if attempt < 2:
              manager.return_token_slot(token_data)
              token_data = None
              stop_event.wait(1 << attempt)
        if lookup_error:
          errors.append(f"{u} -> {lookup_error}")
    except Exception as exc:
      # Records unexpected exceptions for this entry so the remaining entries
      # still resolve.
      errors.append(_summarize_exception(exc))
    finally:
      if token_data is not None:
        manager.return_token_slot(token_data)
    return None, errors

  processed_count = 0
  not_attempted_count = 0
  with ThreadPoolExecutor(max_workers=min(50, len(emails))) as executor:
    futures = {executor.submit(resolve_one, e): e for e in emails}
    for f in as_completed(futures):
      if stop_event.is_set():
        break
      email = futures[f]
      processed_count += 1
      try:
        res, errors = f.result()
      except Exception as exc:
        res, errors = None, [_summarize_exception(exc)]
      if res:
        resolved.append(res)
        _notify(len(resolved))
      elif errors is None:
        not_attempted_count += 1
      elif errors:
        _log(
            f"[ERROR] Could not resolve {entity_label} '{email}'. Skipped."
            f" Errors: {' | '.join(errors)}"
        )
      else:
        _log(
            f"[WARNING] {entity_label.capitalize()} '{email}' was not found"
            " in the tenant. Skipped."
        )

  not_attempted_count += len(emails) - processed_count
  if not_attempted_count:
    _log(
        f"[WARNING] Scan stopped: {not_attempted_count} {entity_label}(s)"
        " from the CSV were not resolved."
    )
  return resolved
