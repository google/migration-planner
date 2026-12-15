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

from collections.abc import Iterator, Mapping
import contextlib
import json
import logging
import math
import queue
import re
import threading
import time
import types
from typing import Any, Callable, Hashable, Iterable, Sequence
from urllib import parse as urllib_parse

import msal
from msal import exceptions as msal_exceptions
import requests
from urllib3.util.retry import Retry
from util import identifiers
from util import redactor
from util import security_validators
from util.constants import AUTHORITY_URL_TEMPLATE, GRAPH_DEFAULT_SCOPE
from util.scope_validator import (
    decode_jwt_roles,
    decode_jwt_tenant_id,
    PermissionsNotConfirmedError,
    ScopeSpec,
    ScopeValidationResult,
    validate_token_roles,
)


logger = logging.getLogger(__name__)

# Token requests sent for one group of workers that wait on the same renewal:
# the request they waited on, plus one follow-up.
_REQUESTS_PER_WAITING_GROUP = 2

# After this many consecutive renewal requests for one token slot issued no
# token, further requests for that slot wait for a cooldown. This leaves the
# request a waiting group shares and its follow-up unchanged.
_FAILED_RENEWALS_BEFORE_COOLDOWN = _REQUESTS_PER_WAITING_GROUP
_RENEWAL_COOLDOWN_BASE_SECONDS = 2.0
_RENEWAL_COOLDOWN_MAX_SECONDS = 60.0
# Largest exponent used when the cooldown doubles, so it stays bounded.
_RENEWAL_COOLDOWN_MAX_DOUBLINGS = 6
# How often a worker waiting for a renewal lock checks whether Stop was set.
_STOP_POLL_SECONDS = 0.25
# How many chained causes are checked for a Retry-After header.
_MAX_ERROR_CAUSES_CHECKED = 5

# Clock used for renewal cooldowns. Tests replace it to move time forward.
_monotonic = time.monotonic

_TOKEN_REQUEST_TIMEOUT = security_validators.DEFAULT_HTTP_TIMEOUT
# Retries of one token or metadata request after a connection error or an
# HTTP 500, 502 or 504 answer. Longer outages are covered by the renewal
# cooldown, so a renewal holds its lock for a bounded time.
_TOKEN_REQUEST_RETRIES = 2
_TOKEN_REQUEST_BACKOFF_FACTOR = 0.5
_MSAL_LOGGER_NAME = "msal"
_AUTHORITY_HOST = (
    urllib_parse.urlsplit(AUTHORITY_URL_TEMPLATE.format("tenant")).hostname or ""
).lower()
_TENANT_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_DISALLOWED_TENANT_SEGMENTS = frozenset({".", "..", "adfs", "dstsv2"})


def _silence_msal_logger() -> None:
  """Keeps MSAL's internal loggers silent so token outcomes are logged only here."""
  msal_logger = logging.getLogger(_MSAL_LOGGER_NAME)
  if not any(isinstance(h, logging.NullHandler) for h in msal_logger.handlers):
    msal_logger.addHandler(logging.NullHandler())
  msal_logger.propagate = False
  msal_logger.setLevel(logging.CRITICAL + 1)


_silence_msal_logger()


def _describe_request_outcome(error: Exception) -> str:
  """Returns a sanitized, bounded description of a token request outcome."""
  response = getattr(error, "response", None)
  if response is not None:
    formatted = redactor.format_http_error(response)
    if formatted:
      return formatted
  cause = redactor.sanitize_secrets(f"{type(error).__name__}: {error}")
  return redactor.truncate(cause)


def _retry_after_seconds(error: BaseException | None) -> float:
  """Returns the Retry-After delay attached to a failed token request.

  The error and the errors it was raised from are checked for a response with
  a Retry-After header. Only a finite, non-negative number of seconds is used,
  capped at _RENEWAL_COOLDOWN_MAX_SECONDS.

  Args:
    error: Error raised by the token request.

  Returns:
    The delay in seconds, or 0.0 when no usable header is attached.
  """
  for _ in range(_MAX_ERROR_CAUSES_CHECKED):
    if error is None:
      break
    headers = getattr(getattr(error, "response", None), "headers", None)
    if isinstance(headers, Mapping):
      for name, value in headers.items():
        if str(name).lower() != "retry-after":
          continue
        try:
          seconds = float(value)
        except (TypeError, ValueError):
          return 0.0
        if not math.isfinite(seconds) or seconds < 0:
          return 0.0
        return min(seconds, _RENEWAL_COOLDOWN_MAX_SECONDS)
    error = error.__cause__
  return 0.0


@contextlib.contextmanager
def hold_lock_unless_stopped(
    lock: Any, stop_event: threading.Event | None
) -> Iterator[bool]:
  """Holds lock while the body runs, and stops waiting once Stop is set.

  Args:
    lock: Lock to acquire. With a stop_event it must support
      acquire(timeout=...) and release().
    stop_event: Event that is set when the user stops the scan. When None, the
      lock is acquired without a timeout.

  Yields:
    True when the lock is held and Stop is not set. False when Stop was set,
    either while waiting (the lock is then not held) or after acquiring it.
  """
  if stop_event is None:
    with lock:
      yield True
    return
  while not lock.acquire(timeout=_STOP_POLL_SECONDS):
    if stop_event.is_set():
      yield False
      return
  try:
    yield not stop_event.is_set()
  finally:
    lock.release()


def _is_error_response(response: Any) -> bool:
  """Returns True for an HTTP response with a 4xx or 5xx status code."""
  status_code = getattr(response, "status_code", None)
  return isinstance(status_code, int) and status_code >= 400


def _is_throttled_response(response: Any) -> bool:
  """Returns True for HTTP error responses that MSAL caches as throttled."""
  status_code = getattr(response, "status_code", None)
  if not isinstance(status_code, int):
    return False
  headers = getattr(response, "headers", None)
  has_retry_after = isinstance(headers, Mapping) and any(
      str(k).lower() == "retry-after" for k in headers
  )
  return status_code == 429 or status_code >= 500 or has_retry_after


class _ErrorResponseSnapshot:
  """Detached HTTP error response snapshot with public attributes only."""

  def __init__(
      self,
      *,
      status_code: int | None = None,
      reason: str | None = None,
      headers: Mapping[str, str] | None = None,
      text: str = "",
      url: str = "",
  ) -> None:
    self.status_code = status_code
    self.reason = reason
    self.headers: requests.structures.CaseInsensitiveDict[str] = (
        requests.structures.CaseInsensitiveDict(headers or {})
    )
    self.content: bytes = text.encode("utf-8")
    self.encoding: str | None = "utf-8" if text else None
    self.text: str = text
    self.url: str = url
    self.request = None

  def json(self) -> Any:
    return json.loads(self.text)


def _snapshot_error_response(response: Any) -> _ErrorResponseSnapshot:
  """Copies status, headers and body without retaining the outgoing request."""
  raw_status = getattr(response, "status_code", None)
  status_code = raw_status if isinstance(raw_status, int) else None
  raw_reason = getattr(response, "reason", None)
  reason = raw_reason if isinstance(raw_reason, str) else None
  raw_headers = getattr(response, "headers", None)
  headers = raw_headers if isinstance(raw_headers, Mapping) else None
  raw_text = getattr(response, "text", None)
  text = raw_text if isinstance(raw_text, str) else ""
  raw_url = getattr(response, "url", None)
  url = raw_url if isinstance(raw_url, str) else ""
  return _ErrorResponseSnapshot(
      status_code=status_code,
      reason=reason,
      headers=headers,
      text=text,
      url=url,
  )


def _normalize_authority_tenant(tenant_id: Any) -> str:
  """Returns a single-segment tenant identifier for the authority URL."""
  candidate = tenant_id.strip() if isinstance(tenant_id, str) else ""
  if (
      not candidate
      or not _TENANT_SEGMENT_RE.fullmatch(candidate)
      or candidate.lower() in _DISALLOWED_TENANT_SEGMENTS
  ):
    raise ValueError("Tenant identifier must be a single path segment.")
  return candidate


def _validate_authority_endpoint(url: str, allowed_host: str) -> None:
  """Checks that url targets allowed_host over HTTPS on the standard port."""
  security_validators.validate_authority_url(url, allowed_host)


class _SessionHttpClient:
  """HTTP client that MSAL uses to reach Microsoft Entra ID.

  Requests go through the token manager's session over HTTPS to the configured
  authority host without following redirects, with a timeout on every call. The
  last response received on the calling thread is kept until cleared.
  """

  def __init__(
      self,
      session_provider: Callable[[], requests.Session],
      *,
      allowed_host: str = _AUTHORITY_HOST,
  ) -> None:
    self._session_provider = session_provider
    self._allowed_host = allowed_host.lower()
    self._local = threading.local()

  def post(self, url, params=None, data=None, headers=None, **kwargs):
    return self._send("post", url, params, headers, data=data, **kwargs)

  def get(self, url, params=None, headers=None, **kwargs):
    return self._send("get", url, params, headers, **kwargs)

  def _send(self, method: str, url: str, params, headers, **kwargs):
    _validate_authority_endpoint(url, self._allowed_host)
    if kwargs.get("verify") is False:
      raise ValueError("Certificate verification must stay enabled.")
    if kwargs.get("timeout") is None:
      kwargs["timeout"] = _TOKEN_REQUEST_TIMEOUT
    kwargs["allow_redirects"] = False
    if params is not None:
      kwargs["params"] = params
    send = getattr(self._session_provider(), method)
    response = send(url, headers=headers, **kwargs)
    self._local.response = response
    status_code = getattr(response, "status_code", None)
    if isinstance(status_code, int) and 300 <= status_code < 400:
      raise requests.exceptions.HTTPError(
          f"Unexpected redirect status {status_code} from {self._allowed_host}.",
          response=_snapshot_error_response(response),
      )
    return response

  def close(self) -> None:
    """Does nothing: the token manager owns the session and closes it."""

  def forget_response(self) -> None:
    """Drops the response kept for the calling thread."""
    self._local.response = None

  def last_response(self) -> Any:
    """Returns the last response received on the calling thread, if any."""
    return getattr(self._local, "response", None)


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
  token_session: requests.Session
  tokens: list[dict[str, Any]]
  _client_secrets: dict[str, str]
  _renewal_locks: dict[Hashable, threading.Lock]
  _renewal_locks_guard: threading.Lock
  _renewal_attempts: dict[Hashable, int]
  _consecutive_failed_renewals: dict[Hashable, int]
  _renewal_resume_at: dict[Hashable, float]
  _msal_http_client: _SessionHttpClient
  _msal_applications: dict[str, msal.ConfidentialClientApplication]
  _msal_lock: threading.Lock
  _closed: bool
  _last_error_responses: dict[tuple[str, str], _ErrorResponseSnapshot]

  def __init__(
      self,
      tenant_id: str,
      client_ids: list[str],
      client_secrets: list[str],
      concurrency: int,
      retries: int,
      backoff: int,
  ) -> None:
    _silence_msal_logger()
    self.tenant_id = tenant_id
    self.canonical_tenant_id = None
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
    self._renewal_locks = {}
    self._renewal_locks_guard = threading.Lock()
    self._renewal_attempts = {}
    self._consecutive_failed_renewals = {}
    self._renewal_resume_at = {}
    self.session = self._create_retry_session()
    self.token_session = self._create_token_session()
    # MSAL applications are created on first use, one per application ID.
    self._msal_http_client = _SessionHttpClient(
        lambda: self.token_session, allowed_host=self._authority_host()
    )
    self._msal_applications = {}
    self._msal_lock = threading.Lock()
    self._closed = False
    self._last_error_responses = {}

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
    with self._msal_lock:
      self._closed = True
      self._msal_applications.clear()
      self._last_error_responses.clear()
    self._msal_http_client.forget_response()
    self.session.close()
    self.token_session.close()

  def __enter__(self) -> "TokenManager":
    """Safe execution environment initialization."""
    return self

  def __exit__(
      self,
      exc_type: type[BaseException] | None,
      exc_val: BaseException | None,
      exc_tb: types.TracebackType | None,
  ) -> None:
    """Automatic resource cleanup handler."""
    del exc_type, exc_val, exc_tb
    self.close()

  def _authority_host(self) -> str:
    """Returns the Entra authority host from the active single-cloud policy."""
    policy = getattr(self.session, "cloud_host_policy", None)
    if isinstance(policy, security_validators.CloudHostPolicy):
      return policy.login_host
    return _AUTHORITY_HOST

  def _record_token_tenant_id(self, token: str) -> str | None:
    """Extracts and validates the canonical tenant GUID from a JWT's tid claim."""
    try:
      tid = decode_jwt_tenant_id(token)
    except (AttributeError, TypeError, ValueError):
      return None
    if not tid:
      return None
    stripped_tenant = (
        self.tenant_id.strip() if isinstance(self.tenant_id, str) else ""
    )
    configured_guid = (
        stripped_tenant.lower() if identifiers.is_guid(stripped_tenant) else None
    )
    expected_tid = self.canonical_tenant_id or configured_guid
    if expected_tid and tid != expected_tid:
      raise ValueError(
          "Issued token tenant ID ('tid') does not match the authenticated tenant."
      )
    first_resolution = self.canonical_tenant_id is None
    self.canonical_tenant_id = tid
    redactor.register_context(tenant_id=tid)
    if first_resolution and stripped_tenant.lower() != tid:
      with self._msal_lock:
        self._msal_applications.clear()
    return tid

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

    return session

  def _create_token_session(self) -> requests.Session:
    """Creates the session for Microsoft Entra ID token and metadata requests.

    It applies the same cloud host allowlist and default timeouts as the data
    session. A request is retried at most _TOKEN_REQUEST_RETRIES times (and
    never more often than self.retries), without waiting for a Retry-After
    delay, so a renewal holds its lock for a bounded time. The last HTTP error
    answer is returned instead of raised, so its status and Retry-After header
    reach the renewal cooldown.
    """
    session = security_validators.AllowlistedSession(
        policy=self.session.cloud_host_policy,
        default_timeout=security_validators.DEFAULT_HTTP_TIMEOUT,
    )
    retries = Retry(
        total=max(0, min(self.retries, _TOKEN_REQUEST_RETRIES)),
        backoff_factor=_TOKEN_REQUEST_BACKOFF_FACTOR,
        # HTTP 429 and 503 answers are returned at once; the renewal cooldown
        # follows their Retry-After header.
        status_forcelist=[500, 502, 504],
        allowed_methods=["GET", "POST"],
        respect_retry_after_header=False,
        raise_on_status=False,
    )
    pool_size = len(self.apps) + 10
    adapter = security_validators.AllowlistedHTTPAdapter(
        max_retries=retries,
        pool_connections=pool_size,
        pool_maxsize=pool_size,
        policy=session.cloud_host_policy,
        default_timeout=security_validators.DEFAULT_HTTP_TIMEOUT,
    )
    session.mount("https://", adapter)
    return session

  def _client_credential(self, client_id: str) -> Any:
    """Returns the credential MSAL presents for an application."""
    return self._client_secrets[client_id]

  def _authority_url(self) -> str:
    """Returns the Microsoft Entra ID authority URL using canonical tid when known."""
    configured_segment = _normalize_authority_tenant(self.tenant_id)
    tenant_segment = self.canonical_tenant_id or configured_segment
    host = self._authority_host()
    if host != _AUTHORITY_HOST:
      return f"https://{host}/{tenant_segment}"
    return AUTHORITY_URL_TEMPLATE.format(tenant_segment)

  def _clear_error_responses_for_client_locked(self, client_id: str) -> None:
    """Drops cached error responses for every scope of client_id; caller holds _msal_lock."""
    stale_keys = [
        key for key in self._last_error_responses if key[0] == client_id
    ]
    for key in stale_keys:
      del self._last_error_responses[key]

  def _msal_application(
      self, client_id: str, credential: Any
  ) -> msal.ConfidentialClientApplication:
    """Returns the MSAL application for a client ID, creating it on first use.

    Creating it reads the tenant's OpenID configuration from the authority.
    """
    with self._msal_lock:
      application = self._msal_applications.get(client_id)
    if application is not None:
      return application
    created = msal.ConfidentialClientApplication(
        client_id,
        client_credential=credential,
        authority=self._authority_url(),
        http_client=self._msal_http_client,
        # The authority host comes from AUTHORITY_URL_TEMPLATE, so MSAL's host
        # discovery and regional authority lookup are turned off.
        instance_discovery=False,
        azure_region=False,
    )
    _validate_authority_endpoint(
        created.authority.token_endpoint, self._authority_host()
    )
    with self._msal_lock:
      application = self._msal_applications.get(client_id)
      if application is None:
        if not self._closed:
          self._msal_applications[client_id] = created
        application = created
    return application

  def _token_request_error(
      self,
      client_id: str,
      scope: str,
      description: str,
      *,
      allow_cached_throttle: bool,
  ) -> requests.exceptions.HTTPError:
    """Builds the error for a token request that did not issue a token.

    When an HTTP error response answered the request (directly or from MSAL's
    throttle cache for the same application and scope), a snapshot of that
    response is attached so callers handle it like any other session response.
    """
    cache_key = (client_id, scope)
    live_response = self._msal_http_client.last_response()
    attached_response: requests.Response | None = None
    if live_response is None:
      if allow_cached_throttle:
        # While Microsoft Entra ID asks an application and scope to wait, MSAL
        # repeats the throttled answer without sending a request.
        with self._msal_lock:
          attached_response = self._last_error_responses.get(cache_key)
    elif _is_error_response(live_response):
      attached_response = _snapshot_error_response(live_response)
      with self._msal_lock:
        if _is_throttled_response(attached_response):
          self._last_error_responses[cache_key] = attached_response
        else:
          self._last_error_responses.pop(cache_key, None)
        if attached_response.status_code == 400:
          # MSAL repeats an HTTP 400 answer to an identical request for a
          # minute. A new MSAL application is used for the next request, so
          # that request reaches Microsoft Entra ID and reflects a setting
          # changed in the meantime.
          self._msal_applications.pop(client_id, None)
          self._clear_error_responses_for_client_locked(client_id)
    return requests.exceptions.HTTPError(
        description, response=attached_response
    )

  def _request_token(self, client_id: str, scope: str) -> dict[str, Any]:
    """Requests a new access token for an application through MSAL.

    The token slots of this manager are the only place tokens are kept, so
    MSAL's token cache is emptied before and after each request and every call
    asks Microsoft Entra ID for a token.

    Args:
      client_id: Application (client) ID to request the token for.
      scope: Scope of the token, such as GRAPH_DEFAULT_SCOPE.

    Returns:
      The token response, with "access_token" and "expires_in".

    Raises:
      requests.exceptions.RequestException: No token was issued. When an HTTP
        error answered the request, a snapshot of the response is attached to
        the error.
    """
    credential = self._client_credential(client_id)
    self._msal_http_client.forget_response()
    application: msal.ConfidentialClientApplication | None = None
    try:
      try:
        application = self._msal_application(client_id, credential)
      except requests.exceptions.RequestException:
        raise
      except (
          msal_exceptions.MsalError,
          ValueError,
          KeyError,
          RuntimeError,
      ) as error:
        raise self._token_request_error(
            client_id, scope, str(error), allow_cached_throttle=False
        ) from error

      application.remove_tokens_for_client()
      try:
        result = application.acquire_token_for_client(scopes=[scope])
      except requests.exceptions.RequestException:
        raise
      except msal_exceptions.MsalError as error:
        raise self._token_request_error(
            client_id, scope, str(error), allow_cached_throttle=True
        ) from error
      except (ValueError, KeyError, RuntimeError) as error:
        raise self._token_request_error(
            client_id, scope, str(error), allow_cached_throttle=False
        ) from error

      if "access_token" not in result:
        raise self._token_request_error(
            client_id,
            scope,
            f"{result.get('error')}: {result.get('error_description')}",
            allow_cached_throttle=True,
        )
      with self._msal_lock:
        self._last_error_responses.pop((client_id, scope), None)
      return result
    finally:
      self._msal_http_client.forget_response()
      if application is not None:
        application.remove_tokens_for_client()

  def authenticate_all(
      self,
      current_logger: Callable[[str], None] = None,
      required_scopes: Sequence[ScopeSpec] | None = None,
      allowed_scopes: Iterable[str] | None = None,
      confirm_overprivileged: Callable[[str, set[str]], bool] | None = None,
  ) -> list[ScopeValidationResult]:   # backward compatibility
    """Authenticates all configured applications and validates scopes."""
    self.log_msg("info", f"Signing in {len(self.apps)} app(s) to Microsoft Entra ID...", current_logger)
    validation_results: list[ScopeValidationResult] = []

    for client_id, _ in self.apps:
      try:
        token_response = self._request_token(client_id, GRAPH_DEFAULT_SCOPE)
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
              raise PermissionsNotConfirmedError(
                  client_id, validation_result.unexpected_roles
              )
        except PermissionsNotConfirmedError:
          raise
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

  def _renewal_lock(self, token_data: dict[str, Any]) -> threading.Lock:
    """Returns the lock that keeps one renewal of a token slot at a time.

    Each slot key has its own lock, so a slow renewal for one application (or,
    for SharePoint, one domain) does not hold up the others. The attempt
    count and cooldown of a slot are written only under that slot's lock.
    """
    key = self._slot_key(token_data)
    with self._renewal_locks_guard:
      return self._renewal_locks.setdefault(key, threading.Lock())

  def _renewal_attempt_count(self, token_data: dict[str, Any]) -> int:
    """Returns how many renewal requests have finished for a token slot."""
    return self._renewal_attempts.get(self._slot_key(token_data), 0)

  def _record_renewal_attempt(self, token_data: dict[str, Any]) -> None:
    """Counts one finished renewal request; the caller holds the slot lock."""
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

  def _record_renewal_outcome(
      self, token_data: dict[str, Any], error: BaseException | None
  ) -> None:
    """Updates the renewal cooldown of a slot; the caller holds the slot lock.

    A renewal that issued a token clears the cooldown. Once
    _FAILED_RENEWALS_BEFORE_COOLDOWN consecutive requests issued no token, the
    next request waits for a cooldown that starts at
    _RENEWAL_COOLDOWN_BASE_SECONDS and doubles with each further failure, up
    to _RENEWAL_COOLDOWN_MAX_SECONDS. A longer Retry-After delay sent by
    Microsoft Entra ID is used instead.

    Args:
      token_data: Token slot the request was sent for.
      error: Error raised by the request, or None when a token was issued.
    """
    key = self._slot_key(token_data)
    if error is None:
      self._consecutive_failed_renewals.pop(key, None)
      self._renewal_resume_at.pop(key, None)
      return
    failures = self._consecutive_failed_renewals.get(key, 0) + 1
    self._consecutive_failed_renewals[key] = failures
    cooldown = 0.0
    if failures >= _FAILED_RENEWALS_BEFORE_COOLDOWN:
      doublings = min(
          failures - _FAILED_RENEWALS_BEFORE_COOLDOWN,
          _RENEWAL_COOLDOWN_MAX_DOUBLINGS,
      )
      cooldown = min(
          _RENEWAL_COOLDOWN_BASE_SECONDS * 2**doublings,
          _RENEWAL_COOLDOWN_MAX_SECONDS,
      )
    cooldown = max(cooldown, _retry_after_seconds(error))
    if cooldown > 0:
      self._renewal_resume_at[key] = _monotonic() + cooldown

  def renewal_retry_delay(self, token_data: dict[str, Any]) -> float:
    """Returns how long renewals for a token slot wait after failed requests.

    Args:
      token_data: Token slot to check.

    Returns:
      Seconds until a renewal request can be sent for the slot again, or 0.0
      when requests can be sent now.
    """
    resume_at = self._renewal_resume_at.get(self._slot_key(token_data))
    if resume_at is None:
      return 0.0
    return max(0.0, resume_at - _monotonic())

  def refresh_token_data(
      self,
      token_data: dict[str, Any],
      current_logger: Callable[[str], None] | None = None,
      *,
      presented_token: str | None = None,
      stop_event: threading.Event | None = None,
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
      stop_event: Event that is set when the user stops the scan. Once it is
        set, a caller waiting for the renewal lock returns without sending a
        request.

    Returns:
      True when the slot holds a token newer than the presented one. False
      when no token was issued, when renewals for the slot are in a cooldown
      (see renewal_retry_delay()), or when Stop was set.
    """
    attempts_before_wait = self._renewal_attempt_count(token_data)
    with hold_lock_unless_stopped(
        self._renewal_lock(token_data), stop_event
    ) as held:
      if not held:
        return False
      if presented_token is not None:
        if token_data["token"] != presented_token:
          return True
        if self._waiting_group_has_asked(token_data, attempts_before_wait):
          return False
      if self.renewal_retry_delay(token_data) > 0:
        return False
      return self._renew_token_locked(token_data, current_logger)

  def _renew_token_locked(
      self,
      token_data: dict[str, Any],
      current_logger: Callable[[str], None] | None = None,
  ) -> bool:
    """Requests a new token and stores it in the shared slot.

    The caller holds the slot's renewal lock, which keeps a single renewal of
    the slot in progress at a time and makes this the only writer of the slot.
    Every request that finishes is counted, so callers that waited on the lock
    can tell how many requests their peers have already sent.
    """
    client_id = token_data["client_id"]
    secret = self._client_secrets.get(client_id)
    if not secret:
      self.log_msg("error", "Attempted refresh without internal stored secret.", current_logger)
      return False

    try:
      token_response = self._request_token(client_id, GRAPH_DEFAULT_SCOPE)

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
      self._record_renewal_outcome(token_data, None)
      return True
    except Exception as error:
      self._record_renewal_outcome(token_data, error)
      self.log_msg(
          "error",
          f"Token refresh did not complete for App {client_id[:5]}...: "
          f"{_describe_request_outcome(error)}",
          current_logger,
      )
      return False
    finally:
      self._record_renewal_attempt(token_data)

  def get_valid_token_slot(
      self,
      current_logger: Callable[[str], None] = None,
      *,
      stop_event: threading.Event | None = None,
  ) -> dict[str, Any]:       # backward compatibility
    """Yields ready-to-use token, preventing herd stampedes on concurrent expiry.

    Args:
      current_logger: Optional callback that also receives log messages.
      stop_event: Event that is set when the user stops the scan. Once it is
        set, a caller waiting for the renewal lock gets the slot back without
        a renewal.

    Returns:
      A checked-out token slot. Return it with return_token_slot().
    """
    if not self.tokens and self.token_queue.empty():
      raise RuntimeError(
          "No authenticated token slots available. Call authenticate_all()"
          " with valid credentials first."
      )
    token_data = self.token_queue.get()

    # Critical check for herd mitigation using double-check serialization.
    if time.time() > token_data["expires_at"]:
      attempts_before_wait = self._renewal_attempt_count(token_data)
      with hold_lock_unless_stopped(
          self._renewal_lock(token_data), stop_event
      ) as held:
        # Re-evaluate inside lock to detect if another thread just refreshed
        # it, or if peers already sent the requests for the waiting workers.
        if (
            held
            and time.time() > token_data["expires_at"]
            and not self._waiting_group_has_asked(
                token_data, attempts_before_wait
            )
            and self.renewal_retry_delay(token_data) == 0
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
