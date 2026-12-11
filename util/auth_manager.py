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

"""Decoupled OAuth2 credential rotation and token validation handlers."""

import logging
import queue
import threading
import time
import types
from typing import Any, Callable, Hashable, Iterable, Sequence

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from util import redactor
from util.constants import TOKEN_URL_TEMPLATE
from util.scope_validator import ScopeSpec, ScopeValidationResult, decode_jwt_roles, validate_token_roles


logger = logging.getLogger(__name__)

# Token requests sent for one group of workers that wait on the same renewal:
# the request they waited on, plus one follow-up.
_REQUESTS_PER_WAITING_GROUP = 2


def _describe_request_outcome(error: Exception) -> str:
  """Returns a sanitized, bounded description of a token request outcome."""
  response = getattr(error, "response", None)
  if response is not None:
    formatted = redactor.format_http_error(response)
    if formatted:
      return formatted
  cause = redactor.sanitize_secrets(f"{type(error).__name__}: {error}")
  return redactor.truncate(cause)


class TokenManager:
  """Manages Microsoft Graph API tokens with rotation and concurrency logic."""

  tenant_id: str
  apps: list[tuple[str, str]]
  concurrency: int
  retries: int
  backoff: int
  token_queue: queue.Queue
  session: requests.Session
  tokens: list[dict[str, Any]]
  _client_secrets: dict[str, str]
  _refresh_lock: threading.Lock
  _renewal_attempts: dict[Hashable, int]

  def __init__(
      self,
      tenant_id: str,
      client_ids: list[str],
      client_secrets: list[str],
      concurrency: int,
      retries: int,
      backoff: int,
  ) -> None:
    self.tenant_id = tenant_id
    self.apps = list(zip(client_ids, client_secrets))
    self._client_secrets = dict(self.apps)
    redactor.register_context(tenant_id=tenant_id)
    for cid, secret in self.apps:
      redactor.register_context(client_id=cid)
      redactor.register_secret(secret)
    self.concurrency = concurrency
    self.retries = retries
    self.backoff = backoff
    self.token_queue = queue.Queue()
    self.tokens = []
    self._refresh_lock = threading.Lock()
    self._renewal_attempts = {}
    self.session = self._create_retry_session()

  def log_msg(self, type: str, message: str, current_logger: Callable[[str], None] = None):
    if type == "info":
      logger.info(message)
    elif type == "error":
      logger.error(message)
    elif type == "warning":
      logger.warning(message)

    if current_logger is not None:
      current_logger(message)

  def close(self) -> None:
    """Securely release session pool resources."""
    self.session.close()

  def __enter__(self) -> "TokenManager":
    """Safe execution environment initialization."""
    return self

  def __exit__(
      self,
      _exc_type: type[BaseException] | None,  # pylint: disable=invalid-name
      _exception: BaseException | None,  # pylint: disable=invalid-name
      _traceback: types.TracebackType | None,  # pylint: disable=invalid-name
  ) -> None:
    """Automatic resource cleanup handler."""
    self.close()

  def _create_retry_session(self) -> requests.Session:
    """Creates an encapsulated requests session with resilient retry logic."""
    session = requests.Session()
    retries = Retry(
        total=self.retries,
        backoff_factor=self.backoff,
        status_forcelist=[500, 502, 503, 504],
        allowed_methods=["GET", "POST"],
    )
    total_pool_size = len(self.apps) * self.concurrency * 2 + 100
    adapter = HTTPAdapter(
        max_retries=retries,
        pool_connections=total_pool_size,
        pool_maxsize=total_pool_size,
    )
    session.mount("https://", adapter)

    return session

  def authenticate_all(
      self,
      current_logger: Callable[[str], None] = None,
      required_scopes: Sequence[ScopeSpec] | None = None,
      allowed_scopes: Iterable[str] | None = None,
      confirm_overprivileged: Callable[[str, set[str]], bool] | None = None,
  ) -> list[ScopeValidationResult]:   # backward compatibility
    """Authenticates all configured applications and validates scopes."""
    self.log_msg("info", f"Signing in {len(self.apps)} app(s) to Microsoft Entra ID...", current_logger)
    url = TOKEN_URL_TEMPLATE.format(self.tenant_id)
    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    validation_results: list[ScopeValidationResult] = []

    for client_id, client_secret in self.apps:
      data = {
          "client_id": client_id,
          "scope": "https://graph.microsoft.com/.default",
          "client_secret": client_secret,
          "grant_type": "client_credentials",
      }
      try:
        # Hardened with explicit timeout.
        response = self.session.post(
            url, headers=headers, data=data, timeout=30.0
        )
        response.raise_for_status()

        token_response = response.json()
        token = token_response["access_token"]
        redactor.register_secret(token)
        expires_in = token_response.get("expires_in", 3599)

        token_data = {
            "token": token,
            "expires_at": time.time() + int(expires_in) - 900,
            "client_id": client_id,
            # Critical: "client_secret" stripped to prevent exposure.
        }

        strict_check = bool(required_scopes or allowed_scopes is not None)
        validation_result: ScopeValidationResult | None = None
        try:
          granted_roles = decode_jwt_roles(token)
          validation_result = validate_token_roles(
              granted_roles=granted_roles,
              required_scopes=required_scopes,
              allowed_roles=allowed_scopes,
          )
          validation_results.append(validation_result)

          roles_summary = (
              ", ".join(sorted(granted_roles)) if granted_roles else "(none)"
          )
          self.log_msg(
              "info",
              f"App {client_id[:5]}...: effective Graph roles: {roles_summary}",
              current_logger,
          )

          if validation_result.missing_requirements:
            raise ValueError(
                f"Missing required permissions for App {client_id[:5]}: "
                f"{', '.join(validation_result.missing_requirements)}"
            )

          for warn_msg in validation_result.higher_than_needed_warnings:
            self.log_msg(
                "warning",
                f"[WARNING] App {client_id[:5]}...: {warn_msg}",
                current_logger,
            )

          for rbac_role in validation_result.rbac_fallback_roles:
            self.log_msg(
                "warning",
                f"[WARNING] App {client_id[:5]}...: '{rbac_role}' is not in "
                "the token's tenant-wide roles claim. Continuing under the "
                "assumption that Exchange Online RBAC for Applications is "
                "configured; mailbox access will be verified on API calls.",
                current_logger,
            )

          if validation_result.unexpected_roles:
            extra_list = ", ".join(sorted(validation_result.unexpected_roles))
            high_priv_note = ""
            if validation_result.high_privilege_roles:
              hp_list = ", ".join(
                  sorted(validation_result.high_privilege_roles)
              )
              high_priv_note = f" High-privilege roles detected: {hp_list}."
            self.log_msg(
                "warning",
                f"[WARNING] App {client_id[:5]}...: token includes permissions "
                f"outside the required set for this scan mode: {extra_list}."
                f"{high_priv_note} Use a dedicated App Registration per "
                "workload/mode.",
                current_logger,
            )
            if confirm_overprivileged is not None and not confirm_overprivileged(
                client_id, validation_result.unexpected_roles
            ):
              raise ValueError(
                  f"Scan cancelled by user due to extra permissions on App "
                  f"{client_id[:5]}: {extra_list}"
              )
        except Exception as error:
          if strict_check or isinstance(error, ValueError) and "Missing required permissions" in str(error):
            self.log_msg("error", f"Token verification failed: {error}", current_logger)
            raise
          logger.debug("Skipping JWT role decode for non-JWT token: %s", error)

        self.tokens.append(token_data)
        for _ in range(self.concurrency):
          self.token_queue.put(token_data)
        # Only claim what was established: a token was issued, and permissions
        # were confirmed only if required_scopes were checked above. Later
        # calls can still fail (e.g. throttling), so avoid "verified".
        if required_scopes:
          signed_in_msg = f"App {client_id[:5]}...: signed in; required API permissions confirmed."
        else:
          signed_in_msg = f"App {client_id[:5]}...: signed in (access token issued)."
        self.log_msg("info", signed_in_msg, current_logger)

      except requests.exceptions.RequestException as error:
        error_summary = f": {_describe_request_outcome(error)}"
        self.log_msg(
            "error",
            f"Auth failed for app {client_id[:5]}{error_summary}",
            current_logger,
        )
        raise ConnectionError(
            f"Authentication failed. Verify credentials.{error_summary}"
        ) from error

    return validation_results

  def _slot_key(self, token_data: dict[str, Any]) -> Hashable:
    """Identifies the token slot that renewal attempts are counted for."""
    return token_data["client_id"]

  def _renewal_attempt_count(self, token_data: dict[str, Any]) -> int:
    """Returns how many renewal requests have finished for a token slot."""
    return self._renewal_attempts.get(self._slot_key(token_data), 0)

  def _record_renewal_attempt(self, token_data: dict[str, Any]) -> None:
    """Counts one finished renewal request; the caller holds the lock."""
    key = self._slot_key(token_data)
    self._renewal_attempts[key] = self._renewal_attempts.get(key, 0) + 1

  def _waiting_group_has_asked(
      self, token_data: dict[str, Any], attempts_before_wait: int
  ) -> bool:
    """Returns whether peers already sent the token requests for this caller.

    Args:
      token_data: Token slot the caller wants renewed.
      attempts_before_wait: Value of _renewal_attempt_count() that the caller
        read before it waited for the lock.
    """
    finished = self._renewal_attempt_count(token_data) - attempts_before_wait
    return finished >= _REQUESTS_PER_WAITING_GROUP

  def refresh_token_data(
      self,
      token_data: dict[str, Any],
      current_logger: Callable[[str], None] | None = None,
      *,
      presented_token: str | None = None,
  ) -> bool:    # backward compatibility
    """Renews the shared token once per presented credential.

    Args:
      token_data: Token slot shared by every worker of one application.
      current_logger: Optional callback that also receives log messages.
      presented_token: Token value the caller sent with the request that
        returned HTTP 401. When the slot already holds a different token, a
        peer worker has renewed it and that token is reused with no further
        request. When the request this caller waited on issued no token,
        one waiting worker sends a follow-up request; when that issues no
        token either, the remaining waiting workers share the outcome and
        send no further request. When omitted, the token is always renewed.

    Returns:
      True when the slot holds a token newer than the presented one.
    """
    attempts_before_wait = self._renewal_attempt_count(token_data)
    with self._refresh_lock:
      if presented_token is not None:
        if token_data["token"] != presented_token:
          return True
        if self._waiting_group_has_asked(token_data, attempts_before_wait):
          return False
      return self._renew_token_locked(token_data, current_logger)

  def _renew_token_locked(
      self,
      token_data: dict[str, Any],
      current_logger: Callable[[str], None] | None = None,
  ) -> bool:
    """Requests a new token and stores it in the shared slot.

    The caller holds self._refresh_lock, which keeps a single renewal in
    progress at a time and makes this the only writer of the slot. Every
    request that finishes is counted, so callers that waited on the lock can
    tell how many requests their peers have already sent.
    """
    client_id = token_data["client_id"]
    secret = self._client_secrets.get(client_id)
    if not secret:
      self.log_msg("error", "Attempted refresh without internal stored secret.", current_logger)
      return False

    url = TOKEN_URL_TEMPLATE.format(self.tenant_id)
    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    data = {
        "client_id": client_id,
        "scope": "https://graph.microsoft.com/.default",
        "client_secret": secret,
        "grant_type": "client_credentials",
    }
    try:
      # Hardened with explicit timeout.
      response = self.session.post(
          url, headers=headers, data=data, timeout=30.0
      )
      response.raise_for_status()
      token_response = response.json()

      new_token = token_response["access_token"]
      redactor.register_secret(new_token)
      expires_in = token_response.get("expires_in", 3599)
      # Both fields are stored in one call so readers see a matching pair.
      token_data.update(
          token=new_token,
          expires_at=time.time() + int(expires_in) - 900,
      )
      return True
    except Exception as error:
      self.log_msg(
          "error",
          f"Token refresh did not complete for App {client_id[:5]}...: "
          f"{_describe_request_outcome(error)}",
          current_logger,
      )
      return False
    finally:
      self._record_renewal_attempt(token_data)

  def get_valid_token_slot(self, current_logger: Callable[[str], None] = None) -> dict[str, Any]:       # backward compatibility
    """Yields ready-to-use token, preventing herd stampedes on concurrent expiry."""
    if not self.tokens and self.token_queue.empty():
      raise RuntimeError(
          "No authenticated token slots available. Call authenticate_all()"
          " with valid credentials first."
      )
    token_data = self.token_queue.get()

    # Critical check for herd mitigation using double-check serialization.
    if time.time() > token_data["expires_at"]:
      attempts_before_wait = self._renewal_attempt_count(token_data)
      with self._refresh_lock:
        # Re-evaluate inside lock to detect if another thread just refreshed
        # it, or if peers already sent the requests for the waiting workers.
        if (
            time.time() > token_data["expires_at"]
            and not self._waiting_group_has_asked(
                token_data, attempts_before_wait
            )
        ):
          self.log_msg("warning", f"Token expiring for App {token_data['client_id'][:5]}... triggering serial refresh.", current_logger)
          if self._renew_token_locked(token_data):
            self.log_msg("info", f"Successfully refreshed token for App {token_data['client_id'][:5]}...", current_logger)
    return token_data

  def return_token_slot(self, token_data: dict[str, Any]) -> None:
    """Releases checkout lease, restoring pool availability."""
    self.token_queue.put(token_data)

  def get_session(self) -> requests.Session:
    """Access method for utilizing unified connection pool."""
    return self.session
