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

"""Certificate-based OAuth2 token manager for SharePoint REST APIs."""

import base64
import json
import logging
import queue
import threading
import time
from typing import Any, Callable, Dict, Hashable, List, Optional
import uuid

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding
import requests

from core import cert_auth
from util import redactor
from util.auth_manager import TokenManager
from util.constants import THROTTLING_STATUS_CODES, TOKEN_URL_TEMPLATE
from util.scope_validator import validate_sharepoint_token_roles

logger = logging.getLogger(__name__)


class CertTokenManager(TokenManager):
  """Manages SharePoint REST API tokens using X.509 certificate assertions."""

  def __init__(
      self,
      tenant_id: str,
      client_ids: List[str],
      client_secrets: List[str],
      concurrency: int = 10,
      retries: int = 5,
      backoff: int = 2,
  ) -> None:
    super().__init__(
        tenant_id=tenant_id,
        client_ids=client_ids,
        client_secrets=client_secrets,
        concurrency=max(1, concurrency),
        retries=0,
        backoff=backoff,
    )
    self.retries = min(5, max(1, retries))
    self._lock = threading.Lock()
    self._domain_queues: Dict[str, queue.Queue] = {}
    # Private key objects stay in memory only; close() drops the references.
    self._app_certs: Dict[str, cert_auth.LoadedCertificate] = {}

  def close(self) -> None:
    """Releases pooled connections and drops in-memory key references."""
    self._app_certs.clear()
    super().close()

  def _slot_key(self, token_data: Dict[str, Any]) -> Hashable:
    """Identifies a token slot by application and SharePoint domain."""
    return (token_data["client_id"], token_data.get("domain"))

  def _load_certificate(
      self,
      client_id: str,
      current_logger: Optional[Callable[[str], None]] = None,
  ) -> cert_auth.LoadedCertificate:
    """Returns the in-memory certificate for an app, loading it once."""
    loaded = self._app_certs.get(client_id)
    if loaded is None:
      loaded = cert_auth.load_certificate(self.tenant_id, client_id)
      self._app_certs[client_id] = loaded
      msg = (
          f"Loaded certificate for App {client_id[:5]}... (thumbprint "
          f"{loaded.info.sha1_thumbprint}, expires "
          f"{loaded.info.not_valid_after.date().isoformat()})."
      )
      logger.info(msg)
      if current_logger:
        current_logger(msg)
    return loaded

  def load_all_certificates(
      self, current_logger: Optional[Callable[[str], None]] = None
  ) -> List[str]:
    """Loads the saved certificate of every configured app into memory.

    Certificates are created and uploaded in the Shallow Scan certificate
    setup (shallow_ui_helpers.ensure_certificates_and_prompt); this method
    only loads them.

    Returns:
      Paths of the public certificate.pem files.

    Raises:
      cert_auth.CertificateSetupRequired: An app has no usable certificate.
      cert_auth.CertificateLocked: A certificate cannot be unlocked.
    """
    return [
        str(self._load_certificate(client_id, current_logger).pem_path)
        for client_id, _ in self.apps
    ]

  def load_or_generate_all_certificates(
      self, current_logger: Optional[Callable[[str], None]] = None
  ) -> List[str]:
    """Alias of load_all_certificates() kept for existing callers."""
    return self.load_all_certificates(current_logger)

  def _create_client_assertion(self, client_id: str) -> str:
    """Creates an RS256 signed JWT assertion for Microsoft Entra ID."""
    loaded = self._load_certificate(client_id)

    token_url = TOKEN_URL_TEMPLATE.format(self.tenant_id)
    now = int(time.time())
    thumbprint_bytes = bytes.fromhex(loaded.info.sha1_thumbprint)
    x5t = (
        base64.urlsafe_b64encode(thumbprint_bytes)
        .rstrip(b"=")
        .decode("ascii")
    )

    header = {
        "alg": "RS256",
        "typ": "JWT",
        "x5t": x5t,
    }
    payload = {
        "aud": token_url,
        "iss": client_id,
        "sub": client_id,
        "jti": str(uuid.uuid4()),
        "nbf": now - 60,
        "exp": now + 600,
    }

    header_b64 = (
        base64.urlsafe_b64encode(
            json.dumps(header, separators=(",", ":")).encode("utf-8")
        )
        .rstrip(b"=")
    )
    payload_b64 = (
        base64.urlsafe_b64encode(
            json.dumps(payload, separators=(",", ":")).encode("utf-8")
        )
        .rstrip(b"=")
    )
    signing_input = header_b64 + b"." + payload_b64

    signature = loaded.private_key.sign(
        signing_input,
        padding.PKCS1v15(),
        hashes.SHA256(),
    )
    signature_b64 = base64.urlsafe_b64encode(signature).rstrip(b"=")
    return (signing_input + b"." + signature_b64).decode("ascii")

  def _acquire_token_for_domain(
      self,
      client_id: str,
      sharepoint_domain: str,
      current_logger: Optional[Callable[[str], None]] = None,
  ) -> Dict[str, Any]:
    """Acquires an OAuth2 access token for a specific SharePoint domain."""
    url = TOKEN_URL_TEMPLATE.format(self.tenant_id)
    assertion = self._create_client_assertion(client_id)
    scope = f"https://{sharepoint_domain}/.default"
    data = {
        "client_id": client_id,
        "client_assertion_type": (
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
        ),
        "client_assertion": assertion,
        "scope": scope,
        "grant_type": "client_credentials",
    }
    headers = {"Content-Type": "application/x-www-form-urlencoded"}

    try:
      response = self.session.post(
          url, headers=headers, data=data, timeout=30.0
      )
      response.raise_for_status()
      token_resp = response.json()
      access_token = token_resp["access_token"]
      redactor.register_secret(access_token)
      redactor.register_context(sites=[f"https://{sharepoint_domain}"])
      expires_in = int(token_resp.get("expires_in", 3599))

      granted_roles: set[str] = set()
      unexpected_roles: set[str] = set()
      high_privilege_roles: set[str] = set()
      try:
        sp_validation = validate_sharepoint_token_roles(access_token)
        granted_roles = sp_validation.granted_roles
        unexpected_roles = sp_validation.unexpected_roles
        high_privilege_roles = sp_validation.high_privilege_roles
        roles_summary = (
            ", ".join(sorted(granted_roles)) if granted_roles else "(none)"
        )
        msg = (
            f"App {client_id[:5]}...: effective SharePoint REST roles for "
            f"{sharepoint_domain}: {roles_summary}"
        )
        logger.info(msg)
        if current_logger:
          current_logger(msg)
        if unexpected_roles or high_privilege_roles:
          flagged = sorted(unexpected_roles | high_privilege_roles)
          warn_msg = (
              f"[WARNING] App {client_id[:5]}...: SharePoint REST token for "
              f"{sharepoint_domain} carries elevated/unexpected permissions: "
              f"{', '.join(flagged)}. Only SharePoint Sites.Read.All (or "
              "Sites.Selected for CSV-scoped scans) is needed."
          )
          logger.warning(warn_msg)
          if current_logger:
            current_logger(warn_msg)
      except Exception as decode_err:  # pylint: disable=broad-except
        logger.debug(
            "Skipping SharePoint JWT role inspection for non-JWT token: %s",
            decode_err,
        )

      return {
          "token": access_token,
          "expires_at": time.time() + expires_in - 600,
          "client_id": client_id,
          "domain": sharepoint_domain,
          "roles": granted_roles,
          "unexpected_roles": unexpected_roles,
          "high_privilege_roles": high_privilege_roles,
      }
    except requests.exceptions.RequestException as error:
      error_detail = ""
      status_code = None
      if error.response is not None:
        formatted = redactor.format_http_error(error.response)
        if formatted:
          error_detail = f": {formatted}"
        status_code = error.response.status_code
      if not error_detail:
        cause = redactor.sanitize_secrets(f"{type(error).__name__}: {error}")
        error_detail = f": {redactor.truncate(cause)}"
      if status_code in THROTTLING_STATUS_CODES:
        # Throttling is unrelated to the certificate, so don't point users at
        # re-uploading certificate.pem.
        msg = (
            f"Microsoft throttled the certificate token request for "
            f"{sharepoint_domain} (App {client_id[:5]}..., HTTP "
            f"{status_code}){error_detail}."
        )
      else:
        msg = (
            f"Certificate authentication failed for {sharepoint_domain} "
            f"(App {client_id[:5]}...){error_detail}. Ensure certificate.pem is "
            "uploaded to Azure App Registration under Certificates & secrets."
        )
      if current_logger:
        current_logger(msg)
      raise ConnectionError(msg) from error

  def ensure_domain_authenticated(
      self,
      sharepoint_domain: str,
      current_logger: Optional[Callable[[str], None]] = None,
      confirm_overprivileged: Optional[Callable[[str, set[str]], bool]] = None,
  ) -> None:
    """Initializes token slots for a SharePoint domain if not already present."""
    if not (self.tenant_id or "").strip() or not self.apps:
      raise ValueError(
          "Missing credentials: Tenant ID, Client ID, and Client Secret"
          " are required."
      )
    with self._lock:
      if sharepoint_domain in self._domain_queues:
        return
      domain_queue = queue.Queue()
      for client_id, _ in self.apps:
        token_data = self._acquire_token_for_domain(
            client_id, sharepoint_domain, current_logger
        )
        flagged = token_data.get("unexpected_roles", set()) | token_data.get(
            "high_privilege_roles", set()
        )
        if flagged and confirm_overprivileged is not None:
          if not confirm_overprivileged(client_id, flagged):
            raise ValueError(
                f"Scan cancelled by user due to elevated SharePoint permissions "
                f"on App {client_id[:5]}: {', '.join(sorted(flagged))}"
            )
        for _ in range(self.concurrency):
          domain_queue.put(token_data)
      self._domain_queues[sharepoint_domain] = domain_queue
      if current_logger:
        current_logger(
            f"Successfully authenticated SharePoint REST certificate token for "
            f"{sharepoint_domain}."
        )

  def get_valid_token_slot(
      self,
      sharepoint_domain: str,
      current_logger: Optional[Callable[[str], None]] = None,
  ) -> Dict[str, Any]:
    """Checks out a valid token slot for the given SharePoint domain."""
    if sharepoint_domain not in self._domain_queues:
      self.ensure_domain_authenticated(sharepoint_domain, current_logger)

    domain_queue = self._domain_queues[sharepoint_domain]
    token_data = domain_queue.get()

    if time.time() > token_data["expires_at"]:
      attempts_before_wait = self._renewal_attempt_count(token_data)
      with self._lock:
        # Peers that sent the requests for the waiting workers have already
        # covered this checkout, whether or not a token was issued.
        if (
            time.time() > token_data["expires_at"]
            and not self._waiting_group_has_asked(
                token_data, attempts_before_wait
            )
        ):
          if current_logger:
            current_logger(
                f"Refreshing SharePoint token for {sharepoint_domain} "
                f"(App {token_data['client_id'][:5]}...)..."
            )
          try:
            refreshed = self._acquire_token_for_domain(
                token_data["client_id"], sharepoint_domain, current_logger
            )
            # Both fields are stored in one call so readers see a matching
            # pair.
            token_data.update(
                token=refreshed["token"],
                expires_at=refreshed["expires_at"],
            )
          except Exception as e:
            if current_logger:
              current_logger(f"Failed to refresh SharePoint token: {e}")
          finally:
            self._record_renewal_attempt(token_data)
    return token_data

  def return_token_slot(
      self, sharepoint_domain: str, token_data: Dict[str, Any]
  ) -> None:
    """Returns a checked-out token slot back to the domain pool."""
    if sharepoint_domain in self._domain_queues:
      self._domain_queues[sharepoint_domain].put(token_data)

  def refresh_token_data(
      self,
      token_data: Dict[str, Any],
      current_logger: Optional[Callable[[str], None]] = None,
      *,
      presented_token: Optional[str] = None,
  ) -> bool:
    """Renews the shared SharePoint token once per presented credential.

    Args:
      token_data: Token slot shared by every worker of one app and domain.
      current_logger: Optional callback that receives log messages.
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
    try:
      with self._lock:
        if presented_token is not None:
          if token_data["token"] != presented_token:
            return True
          if self._waiting_group_has_asked(token_data, attempts_before_wait):
            return False
        try:
          refreshed = self._acquire_token_for_domain(
              token_data["client_id"], token_data["domain"], current_logger
          )
        finally:
          self._record_renewal_attempt(token_data)
        # Both fields are stored in one call so readers see a matching pair.
        token_data.update(
            token=refreshed["token"],
            expires_at=refreshed["expires_at"],
        )
        return True
    except Exception as e:
      if current_logger:
        current_logger(f"Inline SharePoint token refresh failed: {e}")
      return False
