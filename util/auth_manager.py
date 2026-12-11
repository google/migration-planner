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
from typing import Any, Callable, Iterable, Sequence

import requests
from urllib3.util.retry import Retry
from util import identifiers
from util import redactor
from util import security_validators
from util.constants import TOKEN_URL_TEMPLATE
from util.scope_validator import (
    ScopeSpec,
    ScopeValidationResult,
    decode_jwt_roles,
    decode_jwt_tenant_id,
    validate_token_roles,
)


logger = logging.getLogger(__name__)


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
  canonical_tenant_id: str | None
  apps: list[tuple[str, str]]
  concurrency: int
  retries: int
  backoff: int
  token_queue: queue.Queue
  session: requests.Session
  tokens: list[dict[str, Any]]
  _client_secrets: dict[str, str]
  _refresh_lock: threading.Lock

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
    stripped_tenant = tenant_id.strip() if isinstance(tenant_id, str) else ""
    self.canonical_tenant_id = (
        stripped_tenant.lower() if identifiers.is_guid(stripped_tenant) else None
    )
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

  def _token_url(self) -> str:
    """Returns the OAuth token endpoint URL using canonical tenant GUID when known."""
    effective_tenant = self.canonical_tenant_id or self.tenant_id
    return TOKEN_URL_TEMPLATE.format(effective_tenant)

  def _record_token_tenant_id(self, token: str) -> str | None:
    """Extracts and validates the canonical tenant GUID from a JWT's tid claim."""
    try:
      tid = decode_jwt_tenant_id(token)
    except Exception:  # pylint: disable=broad-except
      return None
    if not tid:
      return None
    if self.canonical_tenant_id and tid != self.canonical_tenant_id:
      raise ValueError(
          "Issued token tenant ID ('tid') does not match the authenticated tenant."
      )
    self.canonical_tenant_id = tid
    redactor.register_context(tenant_id=tid)
    return tid

  @staticmethod
  def _reject_oauth_redirect(response: requests.Response) -> None:
    """Raises if an OAuth token POST returned an unexpected 3xx redirect."""
    status_code = getattr(response, "status_code", None)
    if isinstance(status_code, int) and 300 <= status_code < 400:
      raise requests.exceptions.TooManyRedirects(
          f"Unexpected HTTP {status_code} redirect from OAuth token endpoint."
      )

  def _create_retry_session(self) -> requests.Session:
    """Creates an encapsulated requests session with host allowlist and retry logic."""
    session = security_validators.AllowlistedSession(
        default_timeout=security_validators.DEFAULT_HTTP_TIMEOUT,
    )
    retries = Retry(
        total=self.retries,
        backoff_factor=self.backoff,
        status_forcelist=[500, 502, 503, 504],
        allowed_methods=["GET", "POST"],
    )
    total_pool_size = len(self.apps) * self.concurrency * 2 + 100
    adapter = security_validators.AllowlistedHTTPAdapter(
        max_retries=retries,
        pool_connections=total_pool_size,
        pool_maxsize=total_pool_size,
        policy=session.cloud_host_policy,
        default_timeout=security_validators.DEFAULT_HTTP_TIMEOUT,
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)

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
    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    validation_results: list[ScopeValidationResult] = []

    for client_id, client_secret in self.apps:
      url = self._token_url()
      data = {
          "client_id": client_id,
          "scope": "https://graph.microsoft.com/.default",
          "client_secret": client_secret,
          "grant_type": "client_credentials",
      }
      try:
        # Hardened with explicit timeout and redirects disabled.
        response = self.session.post(
            url,
            headers=headers,
            data=data,
            timeout=security_validators.DEFAULT_HTTP_TIMEOUT,
            allow_redirects=False,
        )
        self._reject_oauth_redirect(response)
        response.raise_for_status()

        token_response = response.json()
        token = token_response["access_token"]
        redactor.register_secret(token)
        canonical_tid = self._record_token_tenant_id(token)
        expires_in = token_response.get("expires_in", 3599)

        token_data = {
            "token": token,
            "expires_at": time.time() + int(expires_in) - 900,
            "client_id": client_id,
            # Critical: "client_secret" stripped to prevent exposure.
        }
        if canonical_tid:
          token_data["tid"] = canonical_tid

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
        request. When omitted, the token is always renewed.

    Returns:
      True when the slot holds a token newer than the presented one.
    """
    with self._refresh_lock:
      if (
          presented_token is not None
          and token_data["token"] != presented_token
      ):
        return True
      return self._renew_token_locked(token_data, current_logger)

  def _renew_token_locked(
      self,
      token_data: dict[str, Any],
      current_logger: Callable[[str], None] | None = None,
  ) -> bool:
    """Requests a new token and stores it in the shared slot.

    The caller holds self._refresh_lock, which keeps a single renewal in
    progress at a time and makes this the only writer of the slot.
    """
    client_id = token_data["client_id"]
    secret = self._client_secrets.get(client_id)
    if not secret:
      self.log_msg("error", "Attempted refresh without internal stored secret.", current_logger)
      return False

    url = self._token_url()
    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    data = {
        "client_id": client_id,
        "scope": "https://graph.microsoft.com/.default",
        "client_secret": secret,
        "grant_type": "client_credentials",
    }
    try:
      # Hardened with explicit timeout and redirects disabled.
      response = self.session.post(
          url,
          headers=headers,
          data=data,
          timeout=security_validators.DEFAULT_HTTP_TIMEOUT,
          allow_redirects=False,
      )
      self._reject_oauth_redirect(response)
      response.raise_for_status()
      token_response = response.json()

      new_token = token_response["access_token"]
      redactor.register_secret(new_token)
      canonical_tid = self._record_token_tenant_id(new_token)
      expires_in = token_response.get("expires_in", 3599)
      # Both fields are stored in one call so readers see a matching pair.
      updates: dict[str, Any] = {
          "token": new_token,
          "expires_at": time.time() + int(expires_in) - 900,
      }
      if canonical_tid:
        updates["tid"] = canonical_tid
      token_data.update(**updates)
      return True
    except Exception as error:
      self.log_msg(
          "error",
          f"Token refresh did not complete for App {client_id[:5]}...: "
          f"{_describe_request_outcome(error)}",
          current_logger,
      )
      return False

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
      with self._refresh_lock:
        # Re-evaluate inside lock to detect if another thread just refreshed it.
        if time.time() > token_data["expires_at"]:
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
