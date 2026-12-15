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

"""Self-signed certificate lifecycle for SharePoint REST app-only access.

Each app's certificate is stored in the owner-only per-user data directory:

  <app data>/certificates/<storage key>/certificate.pem  (public, for upload)
  <app data>/certificates/<storage key>/certificate.pfx  (encrypted key)

The PFX passphrase is random and saved in the OS credential store. Without an
OS credential store, a passphrase entered for the session encrypts the PFX, or
the key is held in memory for the current session only and no PFX is written.
Loaded keys are kept as RSAPrivateKey objects and are never exported in an
unencrypted form.
"""

import atexit
import dataclasses
import datetime
import enum
import logging
import os
from pathlib import Path
import secrets
import stat
import threading
from typing import Optional

from cryptography import x509
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.serialization import pkcs12
from cryptography.x509.oid import NameOID

from util import credential_store
from util import file_security
from util import identifiers
from util import local_storage

logger = logging.getLogger(__name__)

KEY_SIZE = 3072
DEFAULT_VALIDITY_DAYS = 90
MIN_VALIDITY_DAYS = 30
MAX_VALIDITY_DAYS = 90
RENEWAL_WINDOW_DAYS = 14
VALIDITY_DAYS_ENV_VAR = "MIGRATION_PLANNER_CERT_VALIDITY_DAYS"
# Start of validity is set slightly in the past to tolerate clock differences.
CLOCK_SKEW = datetime.timedelta(minutes=5)
PFX_KDF_ROUNDS = 600_000
MIN_PASSPHRASE_LENGTH = 12

CERT_FILENAME = "certificate.pem"
PFX_FILENAME = "certificate.pfx"
# Present from the time a certificate is generated for upload until the user
# confirms that it was uploaded to Microsoft Entra ID.
UPLOAD_PENDING_FILENAME = "upload_pending"
COMMON_NAME_PREFIX = "MigrationPlanner SharePoint"
LEGACY_DIR_NAME = "certificate"
LEGACY_CERT_FILENAME = "certificate.pem"
LEGACY_PFX_FILENAME = "passkey.pfx"

_MAX_CERT_FILE_BYTES = 64 * 1024
_CREDENTIAL_KEY_PREFIX = "sharepoint-cert:"


class CertificateState(str, enum.Enum):
  """Usability of the saved certificate for an app."""

  MISSING = "missing"  # Nothing saved yet.
  VALID = "valid"  # Saved and usable.
  RENEWAL_DUE = "renewal_due"  # Usable; expires within the renewal window.
  EXPIRED = "expired"  # Past its expiry date.
  NONCOMPLIANT = "noncompliant"  # Key size or lifetime differs from policy.
  SESSION_ONLY = "session_only"  # Key was held in memory by an earlier run.
  UNREADABLE = "unreadable"  # The public certificate file cannot be read.


USABLE_STATES = frozenset({CertificateState.VALID, CertificateState.RENEWAL_DUE})


@dataclasses.dataclass(frozen=True)
class CertificateInfo:
  """Public certificate details that are safe to display and log."""

  # Uppercase hex SHA-1 fingerprint, the identifier Entra ID displays.
  sha1_thumbprint: str
  sha256_thumbprint: str
  not_valid_before: datetime.datetime
  not_valid_after: datetime.datetime
  key_size: int
  subject: str


@dataclasses.dataclass(frozen=True)
class CertificatePaths:
  """Locations of an app's certificate files."""

  directory: Path
  pem_path: Path
  pfx_path: Path
  upload_pending_path: Path


@dataclasses.dataclass(frozen=True)
class CertificateStatus:
  """State of the saved certificate for an app."""

  state: CertificateState
  paths: CertificatePaths
  info: Optional[CertificateInfo] = None
  # True when the certificate was generated for upload and the upload has not
  # been confirmed yet.
  upload_pending: bool = False


@dataclasses.dataclass(frozen=True, eq=False)
class LoadedCertificate:
  """An app's certificate and private key object, held in memory."""

  client_id: str
  private_key: rsa.RSAPrivateKey = dataclasses.field(repr=False)
  certificate: x509.Certificate = dataclasses.field(repr=False)
  info: CertificateInfo
  pem_path: Path
  # False when the key is held in memory for this session only.
  pfx_written: bool

  @property
  def public_pem(self) -> str:
    return self.certificate.public_bytes(serialization.Encoding.PEM).decode(
        "ascii"
    )


@dataclasses.dataclass(frozen=True)
class LegacyCertificate:
  """A certificate folder created by earlier versions in the project folder."""

  directory: Path
  base_dir: Path
  info: Optional[CertificateInfo]


class CertificateError(Exception):
  """Base class for certificate setup errors."""


class CertificateSetupRequired(CertificateError):
  """Raised when a certificate must be generated or renewed before use."""

  def __init__(self, status: CertificateStatus, message: str) -> None:
    super().__init__(message)
    self.status = status


class CertificateLocked(CertificateError):
  """Raised when the saved certificate cannot be unlocked on this device."""


_session_lock = threading.Lock()
_session_certificates: dict[str, LoadedCertificate] = {}


def _utcnow() -> datetime.datetime:
  return datetime.datetime.now(datetime.timezone.utc)


def _app_label(client_id: str) -> str:
  return f"App {str(client_id)[:5]}..."


def get_project_root() -> str:
  """Returns the root directory of the migration-planner checkout."""
  return os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def configured_validity_days() -> int:
  """Returns the certificate lifetime in days, within the supported range."""
  raw = os.environ.get(VALIDITY_DAYS_ENV_VAR, "").strip()
  if not raw:
    return DEFAULT_VALIDITY_DAYS
  try:
    days = int(raw)
  except ValueError:
    logger.warning(
        "Ignoring %s=%r; using %d days.",
        VALIDITY_DAYS_ENV_VAR,
        raw,
        DEFAULT_VALIDITY_DAYS,
    )
    return DEFAULT_VALIDITY_DAYS
  return min(MAX_VALIDITY_DAYS, max(MIN_VALIDITY_DAYS, days))


def validate_passphrase(passphrase: object) -> None:
  """Raises ValueError unless the passphrase meets the minimum length."""
  if not isinstance(passphrase, str) or len(passphrase) < MIN_PASSPHRASE_LENGTH:
    raise ValueError(
        f"The passphrase must be at least {MIN_PASSPHRASE_LENGTH} characters"
        " long."
    )


def get_cert_paths(tenant_id: str, client_id: str) -> CertificatePaths:
  """Returns the certificate file locations for an app.

  Raises:
    ValueError: The tenant or client ID is invalid.
  """
  key = identifiers.certificate_storage_key(tenant_id, client_id)
  directory = file_security.safe_child(local_storage.get_certificates_dir(), key)
  return CertificatePaths(
      directory=directory,
      pem_path=directory / CERT_FILENAME,
      pfx_path=directory / PFX_FILENAME,
      upload_pending_path=directory / UPLOAD_PENDING_FILENAME,
  )


def describe_certificate(certificate: x509.Certificate) -> CertificateInfo:
  """Returns the public details of a certificate."""
  return CertificateInfo(
      # Entra ID lists certificates by their SHA-1 thumbprint, so it is kept
      # as the display identifier next to the SHA-256 fingerprint.
      sha1_thumbprint=certificate.fingerprint(hashes.SHA1()).hex().upper(),
      sha256_thumbprint=certificate.fingerprint(hashes.SHA256()).hex().upper(),
      not_valid_before=certificate.not_valid_before_utc,
      not_valid_after=certificate.not_valid_after_utc,
      key_size=getattr(certificate.public_key(), "key_size", 0),
      subject=certificate.subject.rfc4514_string(),
  )


def evaluate_certificate(
    info: CertificateInfo, now: Optional[datetime.datetime] = None
) -> CertificateState:
  """Classifies a certificate against the key-size, lifetime and expiry policy."""
  now = now or _utcnow()
  max_lifetime = datetime.timedelta(days=MAX_VALIDITY_DAYS) + 2 * CLOCK_SKEW
  if info.key_size < KEY_SIZE:
    return CertificateState.NONCOMPLIANT
  if info.not_valid_after - info.not_valid_before > max_lifetime:
    return CertificateState.NONCOMPLIANT
  if now >= info.not_valid_after:
    return CertificateState.EXPIRED
  if info.not_valid_after - now <= datetime.timedelta(days=RENEWAL_WINDOW_DAYS):
    return CertificateState.RENEWAL_DUE
  return CertificateState.VALID


def _read_certificate(path: Path) -> x509.Certificate:
  return x509.load_pem_x509_certificate(
      file_security.read_regular_file(path, _MAX_CERT_FILE_BYTES)
  )


def _upload_record_mode(paths: CertificatePaths) -> Optional[int]:
  """Returns the file mode of the entry at the upload record path, if any."""
  try:
    return os.lstat(paths.upload_pending_path).st_mode
  except OSError:
    return None


def _has_upload_record(paths: CertificatePaths) -> bool:
  """Returns True when the upload record is present as a regular file.

  Any other kind of entry with that name is not an upload record and is left
  alone.
  """
  mode = _upload_record_mode(paths)
  return mode is not None and stat.S_ISREG(mode)


def _write_upload_record(paths: CertificatePaths, client_id: str) -> None:
  """Writes the upload record, unless a directory already has its name."""
  mode = _upload_record_mode(paths)
  if mode is not None and stat.S_ISDIR(mode):
    logger.warning(
        "Upload status for %s is not tracked: %s is a directory.",
        _app_label(client_id),
        paths.upload_pending_path,
    )
    return
  file_security.write_private_bytes(paths.upload_pending_path, b"")


def _get_session_certificate(storage_key: str) -> Optional[LoadedCertificate]:
  with _session_lock:
    return _session_certificates.get(storage_key)


def get_certificate_status(
    tenant_id: str, client_id: str, *, now: Optional[datetime.datetime] = None
) -> CertificateStatus:
  """Returns the state of the saved certificate for an app.

  Raises:
    ValueError: The tenant or client ID is invalid.
  """
  paths = get_cert_paths(tenant_id, client_id)
  if not os.path.lexists(paths.pem_path):
    return CertificateStatus(CertificateState.MISSING, paths)
  try:
    info = describe_certificate(_read_certificate(paths.pem_path))
  except (OSError, ValueError) as err:
    logger.warning(
        "Saved certificate for %s cannot be read: %s", _app_label(client_id), err
    )
    return CertificateStatus(CertificateState.UNREADABLE, paths)
  if not os.path.lexists(paths.pfx_path):
    storage_key = identifiers.certificate_storage_key(tenant_id, client_id)
    session = _get_session_certificate(storage_key)
    if (
        session is None
        or session.info.sha256_thumbprint != info.sha256_thumbprint
    ):
      return CertificateStatus(CertificateState.SESSION_ONLY, paths, info)
  return CertificateStatus(
      evaluate_certificate(info, now),
      paths,
      info,
      upload_pending=_has_upload_record(paths),
  )


def check_certificate_exists(tenant_id: str, client_id: str) -> bool:
  """Returns True when a valid, uploaded certificate is saved.

  The certificate is outside the renewal window and its upload was confirmed.
  """
  try:
    status = get_certificate_status(tenant_id, client_id)
  except (OSError, ValueError):
    return False
  return status.state is CertificateState.VALID and not status.upload_pending


def _build_certificate(
    private_key: rsa.RSAPrivateKey,
    *,
    now: datetime.datetime,
    validity_days: int,
) -> x509.Certificate:
  name = x509.Name([
      x509.NameAttribute(
          NameOID.COMMON_NAME, f"{COMMON_NAME_PREFIX} {now.date().isoformat()}"
      )
  ])
  return (
      x509.CertificateBuilder()
      .subject_name(name)
      .issuer_name(name)
      .public_key(private_key.public_key())
      .serial_number(x509.random_serial_number())
      .not_valid_before(now - CLOCK_SKEW)
      .not_valid_after(now + datetime.timedelta(days=validity_days))
      .sign(private_key, hashes.SHA256())
  )


def _serialize_pfx(
    private_key: rsa.RSAPrivateKey,
    certificate: x509.Certificate,
    passphrase: str,
) -> bytes:
  encryption = (
      serialization.PrivateFormat.PKCS12.encryption_builder()
      .kdf_rounds(PFX_KDF_ROUNDS)
      .key_cert_algorithm(pkcs12.PBES.PBESv2SHA256AndAES256CBC)
      .hmac_hash(hashes.SHA256())
      .build(passphrase.encode("utf-8"))
  )
  return pkcs12.serialize_key_and_certificates(
      name=COMMON_NAME_PREFIX.encode("utf-8"),
      key=private_key,
      cert=certificate,
      cas=None,
      encryption_algorithm=encryption,
  )


def generate_certificate(
    tenant_id: str,
    client_id: str,
    *,
    passphrase: Optional[str] = None,
    now: Optional[datetime.datetime] = None,
    upload_pending: bool = False,
) -> LoadedCertificate:
  """Generates a key pair and self-signed certificate, replacing any saved one.

  With the OS credential store, a random passphrase encrypts the PFX file and
  is saved in the store; `passphrase` is ignored. With session storage, a
  user-entered `passphrase` encrypts the PFX file and is kept for the session;
  when it is None, no PFX file is written and the key is held in memory for
  this session only. The public certificate.pem is always written.

  Args:
    tenant_id: Tenant GUID or domain.
    client_id: Application (client) ID.
    passphrase: Passphrase for session storage, or None.
    now: Issue time override, for tests.
    upload_pending: Records that the certificate still has to be uploaded to
      Microsoft Entra ID. The record stays until confirm_certificate_upload()
      is called, so a later run can show the upload instructions again.

  Returns:
    The new certificate with its private key object.

  Raises:
    ValueError: An ID or the passphrase is invalid.
    credential_store.CredentialStoreError: The OS credential store did not
      accept the passphrase. No files were changed.
    OSError: The certificate files could not be written.
  """
  paths = get_cert_paths(tenant_id, client_id)
  storage_key = identifiers.certificate_storage_key(tenant_id, client_id)
  credential_key = _CREDENTIAL_KEY_PREFIX + storage_key
  store = credential_store.get_credential_store()
  if store.mode is credential_store.StoreMode.KEYRING:
    pfx_passphrase = secrets.token_urlsafe(32)
  else:
    pfx_passphrase = passphrase
    if pfx_passphrase is not None:
      validate_passphrase(pfx_passphrase)

  now = now or _utcnow()
  private_key = rsa.generate_private_key(public_exponent=65537, key_size=KEY_SIZE)
  certificate = _build_certificate(
      private_key, now=now, validity_days=configured_validity_days()
  )

  # Save the passphrase before writing a PFX file that depends on it.
  if pfx_passphrase is not None:
    store.set(credential_key, pfx_passphrase)
  else:
    store.delete(credential_key)

  file_security.ensure_private_dir(str(paths.directory))
  # The upload record is written before the certificate files, so a saved
  # certificate is never left without it.
  if upload_pending:
    _write_upload_record(paths, client_id)
  else:
    file_security.remove_private_file(
        paths.upload_pending_path, paths.directory
    )
  if pfx_passphrase is not None:
    file_security.write_private_bytes(
        paths.pfx_path, _serialize_pfx(private_key, certificate, pfx_passphrase)
    )
  else:
    file_security.remove_private_file(paths.pfx_path, paths.directory)
  file_security.write_private_bytes(
      paths.pem_path, certificate.public_bytes(serialization.Encoding.PEM)
  )

  loaded = LoadedCertificate(
      client_id=identifiers.normalize_client_id(client_id),
      private_key=private_key,
      certificate=certificate,
      info=describe_certificate(certificate),
      pem_path=paths.pem_path,
      pfx_written=pfx_passphrase is not None,
  )
  with _session_lock:
    if loaded.pfx_written:
      _session_certificates.pop(storage_key, None)
    else:
      _session_certificates[storage_key] = loaded
  logger.info(
      "Generated certificate for %s (thumbprint %s, expires %s).",
      _app_label(client_id),
      loaded.info.sha1_thumbprint,
      loaded.info.not_valid_after.date().isoformat(),
  )
  return loaded


_SETUP_MESSAGES = {
    CertificateState.MISSING: "No certificate is set up for {app}.",
    CertificateState.EXPIRED: "The certificate for {app} has expired.",
    CertificateState.NONCOMPLIANT: (
        "The certificate for {app} needs to be replaced with a new one."
    ),
    CertificateState.SESSION_ONLY: (
        "The certificate for {app} was available for an earlier session only."
    ),
    CertificateState.UNREADABLE: "The certificate file for {app} cannot be read.",
}


def _setup_message(status: CertificateStatus, client_id: str) -> str:
  template = _SETUP_MESSAGES.get(
      status.state, "The certificate for {app} needs to be set up again."
  )
  return (
      template.format(app=_app_label(client_id))
      + " Start a Shallow Scan from the Files planner to set up a certificate."
  )


def load_certificate(
    tenant_id: str,
    client_id: str,
    *,
    passphrase: Optional[str] = None,
    now: Optional[datetime.datetime] = None,
) -> LoadedCertificate:
  """Loads the saved certificate and private key object into memory.

  The PFX passphrase comes from the credential store. A `passphrase` argument
  is tried first when given (session storage after a restart) and, when it
  works, is kept in session storage for the rest of the session.

  Raises:
    ValueError: The tenant or client ID is invalid.
    CertificateSetupRequired: No usable certificate is saved.
    CertificateLocked: The saved certificate cannot be unlocked.
  """
  status = get_certificate_status(tenant_id, client_id, now=now)
  if status.state not in USABLE_STATES:
    raise CertificateSetupRequired(status, _setup_message(status, client_id))
  storage_key = identifiers.certificate_storage_key(tenant_id, client_id)
  session = _get_session_certificate(storage_key)
  if (
      session is not None
      and session.info.sha256_thumbprint == status.info.sha256_thumbprint
  ):
    return session

  credential_key = _CREDENTIAL_KEY_PREFIX + storage_key
  store = credential_store.get_credential_store()
  try:
    stored = store.get(credential_key)
  except credential_store.CredentialStoreError as err:
    logger.warning(
        "Saved passphrase for %s is unavailable: %s", _app_label(client_id), err
    )
    stored = None
  candidates = [value for value in (passphrase, stored) if value]
  if not candidates:
    raise CertificateLocked(
        f"The saved certificate for {_app_label(client_id)} needs its"
        " passphrase to be unlocked on this device."
    )
  try:
    pfx_data = file_security.read_regular_file(
        status.paths.pfx_path, _MAX_CERT_FILE_BYTES
    )
  except (OSError, ValueError) as err:
    raise CertificateLocked(
        f"The saved certificate for {_app_label(client_id)} cannot be read."
    ) from err

  private_key = certificate = None
  used = None
  for candidate in candidates:
    try:
      private_key, certificate, _ = pkcs12.load_key_and_certificates(
          pfx_data, candidate.encode("utf-8")
      )
    except ValueError:
      continue
    used = candidate
    break
  if (
      used is None
      or not isinstance(private_key, rsa.RSAPrivateKey)
      or certificate is None
  ):
    raise CertificateLocked(
        f"The saved certificate for {_app_label(client_id)} could not be"
        " unlocked."
    )
  matches_public_file = (
      certificate.fingerprint(hashes.SHA256()).hex().upper()
      == status.info.sha256_thumbprint
  )
  if (
      not matches_public_file
      or private_key.public_key().public_numbers()
      != certificate.public_key().public_numbers()
  ):
    raise CertificateLocked(
        f"The certificate files for {_app_label(client_id)} do not match."
    )
  if used != stored and store.mode is credential_store.StoreMode.SESSION:
    store.set(credential_key, used)
  return LoadedCertificate(
      client_id=identifiers.normalize_client_id(client_id),
      private_key=private_key,
      certificate=certificate,
      info=describe_certificate(certificate),
      pem_path=status.paths.pem_path,
      pfx_written=True,
  )


def confirm_certificate_upload(tenant_id: str, client_id: str) -> None:
  """Records that the saved certificate was uploaded to Microsoft Entra ID.

  Raises:
    ValueError: The tenant or client ID is invalid.
    OSError: The upload record could not be removed.
  """
  paths = get_cert_paths(tenant_id, client_id)
  file_security.remove_private_file(paths.upload_pending_path, paths.directory)


def verify_public_certificate_file(loaded: LoadedCertificate) -> bool:
  """Returns True when certificate.pem on disk matches the in-memory certificate."""
  try:
    on_disk = _read_certificate(loaded.pem_path)
  except (OSError, ValueError):
    return False
  return on_disk.fingerprint(hashes.SHA256()) == loaded.certificate.fingerprint(
      hashes.SHA256()
  )


def find_legacy_certificate(
    tenant_id: str, client_id: str, *, project_root: Optional[str] = None
) -> Optional[LegacyCertificate]:
  """Returns the certificate folder an earlier version created for this app.

  Earlier versions stored certificates in <project root>/certificate/
  <tenant_id>_<client_id>/. The thumbprint and expiry are read from the public
  certificate.pem there, so no passphrase is needed.
  """
  raw_tenant = tenant_id.strip() if isinstance(tenant_id, str) else ""
  raw_client = client_id.strip() if isinstance(client_id, str) else ""
  try:
    identifiers.normalize_tenant_id(raw_tenant)
    identifiers.normalize_client_id(raw_client)
  except ValueError:
    return None
  base_dir = Path(project_root or get_project_root()) / LEGACY_DIR_NAME
  if file_security.is_link_or_junction(base_dir) or not base_dir.is_dir():
    return None
  name = f"{raw_tenant}_{raw_client}"
  if file_security.is_link_or_junction(base_dir / name):
    return None
  try:
    directory = file_security.safe_child(base_dir, name)
  except ValueError:
    return None
  if not directory.is_dir():
    return None
  try:
    info = describe_certificate(
        _read_certificate(directory / LEGACY_CERT_FILENAME)
    )
  except (OSError, ValueError):
    info = None
  if info is None and not (directory / LEGACY_PFX_FILENAME).is_file():
    return None
  return LegacyCertificate(
      directory=directory, base_dir=base_dir.resolve(), info=info
  )


def remove_legacy_certificate(legacy: LegacyCertificate) -> bool:
  """Removes a legacy certificate folder's files, and the folders once empty.

  Returns:
    True if any file was removed.
  """
  removed = False
  for filename in (LEGACY_CERT_FILENAME, LEGACY_PFX_FILENAME):
    removed = (
        file_security.remove_private_file(
            legacy.directory / filename, legacy.base_dir
        )
        or removed
    )
  file_security.remove_dir_if_empty(legacy.directory, legacy.base_dir)
  file_security.remove_dir_if_empty(legacy.base_dir, legacy.base_dir.parent)
  return removed


def remove_local_certificate(tenant_id: str, client_id: str) -> bool:
  """Deletes an app's certificate files, saved passphrase and session key.

  Returns:
    True if a file or session key was removed.
  """
  paths = get_cert_paths(tenant_id, client_id)
  storage_key = identifiers.certificate_storage_key(tenant_id, client_id)
  removed = False
  for path in (paths.pfx_path, paths.pem_path, paths.upload_pending_path):
    removed = file_security.remove_private_file(path, paths.directory) or removed
  file_security.remove_dir_if_empty(
      paths.directory, local_storage.get_certificates_dir()
  )
  try:
    credential_store.get_credential_store().delete(
        _CREDENTIAL_KEY_PREFIX + storage_key
    )
  except credential_store.CredentialStoreError as err:
    logger.warning(
        "Saved passphrase for %s could not be removed: %s",
        _app_label(client_id),
        err,
    )
  with _session_lock:
    removed = _session_certificates.pop(storage_key, None) is not None or removed
  if removed:
    logger.info("Removed the local certificate for %s.", _app_label(client_id))
  return removed


def clear_session_certificates() -> None:
  """Drops all session-only keys held in memory."""
  with _session_lock:
    _session_certificates.clear()


atexit.register(clear_session_certificates)
