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

"""Unit tests for Shallow Scan certificate storage and lifecycle."""

import datetime
import os
from pathlib import Path
import stat
import tempfile
import unittest
from unittest import mock

from cryptography import x509
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.serialization import pkcs12
from cryptography.x509.oid import NameOID
from keyring import errors as keyring_errors

from core import cert_auth
from util import credential_store
from util import local_storage
from util import redactor

TENANT = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
CLIENT = "11111111-2222-3333-4444-555555555555"
SESSION_PASSPHRASE = "correct horse battery staple"
_POSIX = os.name == "posix"
_NOW = datetime.datetime(2026, 12, 10, 12, 0, tzinfo=datetime.timezone.utc)


class _FakeBackend:
  """In-memory stand-in for a keyring backend."""

  def __init__(self):
    self.values = {}

  def get_password(self, service, key):
    return self.values.get((service, key))

  def set_password(self, service, key, value):
    self.values[(service, key)] = value

  def delete_password(self, service, key):
    if (service, key) not in self.values:
      raise keyring_errors.PasswordDeleteError("not found")
    del self.values[(service, key)]


class _RejectingBackend(_FakeBackend):

  def set_password(self, service, key, value):
    raise keyring_errors.PasswordSetError("cannot save")


def _make_certificate(key_size, days, now=_NOW):
  key = rsa.generate_private_key(public_exponent=65537, key_size=key_size)
  name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Other")])
  cert = (
      x509.CertificateBuilder()
      .subject_name(name)
      .issuer_name(name)
      .public_key(key.public_key())
      .serial_number(x509.random_serial_number())
      .not_valid_before(now)
      .not_valid_after(now + datetime.timedelta(days=days))
      .sign(key, hashes.SHA256())
  )
  return key, cert


class CertAuthTestBase(unittest.TestCase):
  """Isolates the app data directory, credential store and session keys."""

  def setUp(self):
    super().setUp()
    self._tmp = tempfile.TemporaryDirectory()
    self.addCleanup(self._tmp.cleanup)
    self.root = Path(self._tmp.name).resolve()
    self.app_dir = str(self.root / "MigrationPlanner")
    patcher = mock.patch.object(
        local_storage, "get_app_data_dir", return_value=self.app_dir
    )
    patcher.start()
    self.addCleanup(patcher.stop)
    env_patcher = mock.patch.dict(
        os.environ, {cert_auth.VALIDITY_DAYS_ENV_VAR: ""}
    )
    env_patcher.start()
    self.addCleanup(env_patcher.stop)
    credential_store.reset_credential_store()
    cert_auth.clear_session_certificates()
    self.addCleanup(credential_store.reset_credential_store)
    self.addCleanup(cert_auth.clear_session_certificates)
    self.addCleanup(redactor.clear_registered)

  def use_store(self, store):
    patcher = mock.patch.object(
        credential_store, "_create_store", return_value=store
    )
    patcher.start()
    self.addCleanup(patcher.stop)
    credential_store.reset_credential_store()
    return store

  def use_keyring(self, backend=None):
    backend = backend or _FakeBackend()
    self.use_store(credential_store.KeyringCredentialStore(backend))
    return backend


class KeyringModeTest(CertAuthTestBase):

  def test_generates_policy_compliant_certificate(self):
    backend = self.use_keyring()
    loaded = cert_auth.generate_certificate(TENANT, CLIENT, now=_NOW)

    self.assertIsInstance(loaded.private_key, rsa.RSAPrivateKey)
    self.assertEqual(loaded.private_key.key_size, 3072)
    self.assertEqual(loaded.info.key_size, 3072)
    self.assertIsInstance(
        loaded.certificate.signature_hash_algorithm, hashes.SHA256
    )
    self.assertEqual(
        loaded.info.not_valid_after - loaded.info.not_valid_before,
        datetime.timedelta(days=90) + cert_auth.CLOCK_SKEW,
    )
    self.assertTrue(loaded.pfx_written)

    paths = cert_auth.get_cert_paths(TENANT, CLIENT)
    expected_dir = (
        Path(self.app_dir).resolve() / "certificates" / f"{TENANT}_{CLIENT}"
    )
    self.assertEqual(paths.directory, expected_dir)
    self.assertTrue(paths.pem_path.is_file())
    self.assertTrue(paths.pfx_path.is_file())
    self.assertNotIn(b"PRIVATE KEY", paths.pem_path.read_bytes())
    if _POSIX:
      self.assertEqual(stat.S_IMODE(paths.directory.stat().st_mode), 0o700)
      self.assertEqual(stat.S_IMODE(paths.pem_path.stat().st_mode), 0o600)
      self.assertEqual(stat.S_IMODE(paths.pfx_path.stat().st_mode), 0o600)

    stored = backend.values[(
        credential_store.SERVICE_NAME,
        f"sharepoint-cert:{TENANT}_{CLIENT}",
    )]
    self.assertGreaterEqual(len(stored), 40)
    key, cert, _ = pkcs12.load_key_and_certificates(
        paths.pfx_path.read_bytes(), stored.encode("utf-8")
    )
    self.assertEqual(
        cert.fingerprint(hashes.SHA256()),
        loaded.certificate.fingerprint(hashes.SHA256()),
    )
    self.assertIsNotNone(key)
    with self.assertRaises(ValueError):
      pkcs12.load_key_and_certificates(paths.pfx_path.read_bytes(), b"secret-1")

  def test_status_follows_expiry_and_renewal_window(self):
    self.use_keyring()
    loaded = cert_auth.generate_certificate(TENANT, CLIENT, now=_NOW)
    not_after = loaded.info.not_valid_after
    cases = (
        (_NOW + datetime.timedelta(days=1), cert_auth.CertificateState.VALID),
        (not_after - datetime.timedelta(days=10),
         cert_auth.CertificateState.RENEWAL_DUE),
        (not_after + datetime.timedelta(seconds=1),
         cert_auth.CertificateState.EXPIRED),
    )
    for now, expected in cases:
      status = cert_auth.get_certificate_status(TENANT, CLIENT, now=now)
      self.assertIs(status.state, expected, now)
      self.assertEqual(status.info.sha1_thumbprint, loaded.info.sha1_thumbprint)
    with self.assertRaises(cert_auth.CertificateSetupRequired):
      cert_auth.load_certificate(
          TENANT, CLIENT, now=not_after + datetime.timedelta(days=1)
      )

  def test_load_returns_key_object_and_checks_files_match(self):
    self.use_keyring()
    generated = cert_auth.generate_certificate(TENANT, CLIENT)
    loaded = cert_auth.load_certificate(TENANT, CLIENT)
    self.assertIsInstance(loaded.private_key, rsa.RSAPrivateKey)
    self.assertEqual(loaded.info, generated.info)
    self.assertTrue(cert_auth.verify_public_certificate_file(loaded))

    _, other_cert = _make_certificate(3072, 60, now=datetime.datetime.now(
        datetime.timezone.utc))
    loaded.pem_path.write_bytes(other_cert.public_bytes(serialization.Encoding.PEM))
    self.assertFalse(cert_auth.verify_public_certificate_file(loaded))
    with self.assertRaises(cert_auth.CertificateLocked):
      cert_auth.load_certificate(TENANT, CLIENT)

  def test_missing_passphrase_entry_reports_locked(self):
    backend = self.use_keyring()
    cert_auth.generate_certificate(TENANT, CLIENT)
    backend.values.clear()
    with self.assertRaises(cert_auth.CertificateLocked):
      cert_auth.load_certificate(TENANT, CLIENT)

  def test_rejected_passphrase_leaves_files_unchanged(self):
    self.use_keyring(_RejectingBackend())
    with self.assertRaises(credential_store.CredentialStoreError):
      cert_auth.generate_certificate(TENANT, CLIENT)
    paths = cert_auth.get_cert_paths(TENANT, CLIENT)
    self.assertFalse(paths.pem_path.exists())
    self.assertFalse(paths.pfx_path.exists())

  def test_remove_local_certificate(self):
    backend = self.use_keyring()
    cert_auth.generate_certificate(TENANT, CLIENT)
    self.assertTrue(cert_auth.remove_local_certificate(TENANT, CLIENT))
    self.assertEqual(backend.values, {})
    status = cert_auth.get_certificate_status(TENANT, CLIENT)
    self.assertIs(status.state, cert_auth.CertificateState.MISSING)
    self.assertFalse(status.paths.directory.exists())

  def test_upload_record_lasts_until_upload_is_confirmed(self):
    self.use_keyring()
    cert_auth.generate_certificate(TENANT, CLIENT, upload_pending=True)
    paths = cert_auth.get_cert_paths(TENANT, CLIENT)

    pending = cert_auth.get_certificate_status(TENANT, CLIENT)
    ready_while_pending = cert_auth.check_certificate_exists(TENANT, CLIENT)
    cert_auth.confirm_certificate_upload(TENANT, CLIENT)
    confirmed = cert_auth.get_certificate_status(TENANT, CLIENT)

    self.assertIs(pending.state, cert_auth.CertificateState.VALID)
    self.assertTrue(pending.upload_pending)
    self.assertFalse(ready_while_pending)
    self.assertIs(confirmed.state, cert_auth.CertificateState.VALID)
    self.assertFalse(confirmed.upload_pending)
    self.assertTrue(cert_auth.check_certificate_exists(TENANT, CLIENT))
    self.assertFalse(paths.upload_pending_path.exists())

  def test_certificate_generated_without_upload_record_is_ready(self):
    self.use_keyring()
    cert_auth.generate_certificate(TENANT, CLIENT, upload_pending=True)

    cert_auth.generate_certificate(TENANT, CLIENT)

    status = cert_auth.get_certificate_status(TENANT, CLIENT)
    self.assertFalse(status.upload_pending)
    self.assertTrue(cert_auth.check_certificate_exists(TENANT, CLIENT))

  def test_confirming_upload_without_a_record_changes_nothing(self):
    self.use_keyring()
    cert_auth.generate_certificate(TENANT, CLIENT)

    cert_auth.confirm_certificate_upload(TENANT, CLIENT)

    status = cert_auth.get_certificate_status(TENANT, CLIENT)
    self.assertIs(status.state, cert_auth.CertificateState.VALID)
    self.assertFalse(status.upload_pending)

  def test_remove_local_certificate_removes_upload_record(self):
    self.use_keyring()
    cert_auth.generate_certificate(TENANT, CLIENT, upload_pending=True)
    paths = cert_auth.get_cert_paths(TENANT, CLIENT)

    removed = cert_auth.remove_local_certificate(TENANT, CLIENT)

    self.assertTrue(removed)
    self.assertFalse(paths.upload_pending_path.exists())
    self.assertFalse(paths.directory.exists())

  @unittest.skipUnless(_POSIX, "POSIX file modes")
  def test_upload_record_is_an_empty_owner_only_file(self):
    self.use_keyring()
    cert_auth.generate_certificate(TENANT, CLIENT, upload_pending=True)

    record = cert_auth.get_cert_paths(TENANT, CLIENT).upload_pending_path

    self.assertEqual(record.read_bytes(), b"")
    self.assertEqual(stat.S_IMODE(record.stat().st_mode), 0o600)

  def test_directory_named_like_the_upload_record_is_left_alone(self):
    self.use_keyring()
    paths = cert_auth.get_cert_paths(TENANT, CLIENT)
    paths.upload_pending_path.mkdir(parents=True)

    cert_auth.generate_certificate(TENANT, CLIENT, upload_pending=True)
    status = cert_auth.get_certificate_status(TENANT, CLIENT)
    cert_auth.confirm_certificate_upload(TENANT, CLIENT)
    loaded = cert_auth.load_certificate(TENANT, CLIENT)
    cert_auth.remove_local_certificate(TENANT, CLIENT)

    self.assertIs(status.state, cert_auth.CertificateState.VALID)
    self.assertFalse(status.upload_pending)
    self.assertIsInstance(loaded.private_key, rsa.RSAPrivateKey)
    self.assertTrue(paths.upload_pending_path.is_dir())
    self.assertFalse(paths.pem_path.exists())

  @unittest.skipUnless(_POSIX, "POSIX symlinks")
  def test_symlink_named_like_the_upload_record_is_not_a_record(self):
    self.use_keyring()
    cert_auth.generate_certificate(TENANT, CLIENT)
    paths = cert_auth.get_cert_paths(TENANT, CLIENT)
    outside = self.root / "outside.txt"
    outside.write_text("kept")
    paths.upload_pending_path.symlink_to(outside)

    with_symlink = cert_auth.get_certificate_status(TENANT, CLIENT)
    cert_auth.generate_certificate(TENANT, CLIENT, upload_pending=True)
    after_generation = cert_auth.get_certificate_status(TENANT, CLIENT)

    self.assertFalse(with_symlink.upload_pending)
    self.assertTrue(after_generation.upload_pending)
    self.assertFalse(paths.upload_pending_path.is_symlink())
    self.assertEqual(outside.read_text(), "kept")


class SessionModeTest(CertAuthTestBase):

  def test_passphrase_encrypts_pfx_for_later_sessions(self):
    self.use_store(credential_store.SessionCredentialStore())
    cert_auth.generate_certificate(TENANT, CLIENT, passphrase=SESSION_PASSPHRASE)
    paths = cert_auth.get_cert_paths(TENANT, CLIENT)
    self.assertTrue(paths.pfx_path.is_file())

    # A new session starts without the passphrase.
    self.use_store(credential_store.SessionCredentialStore())
    with self.assertRaises(cert_auth.CertificateLocked):
      cert_auth.load_certificate(TENANT, CLIENT)
    with self.assertRaises(cert_auth.CertificateLocked):
      cert_auth.load_certificate(TENANT, CLIENT, passphrase="wrong passphrase!")
    loaded = cert_auth.load_certificate(
        TENANT, CLIENT, passphrase=SESSION_PASSPHRASE
    )
    self.assertIsInstance(loaded.private_key, rsa.RSAPrivateKey)
    # Reused for the rest of the session.
    cert_auth.load_certificate(TENANT, CLIENT)

  def test_without_passphrase_key_stays_in_memory_for_session(self):
    self.use_store(credential_store.SessionCredentialStore())
    generated = cert_auth.generate_certificate(TENANT, CLIENT, passphrase=None)
    paths = cert_auth.get_cert_paths(TENANT, CLIENT)
    self.assertFalse(generated.pfx_written)
    self.assertTrue(paths.pem_path.is_file())
    self.assertFalse(paths.pfx_path.exists())
    self.assertIs(
        cert_auth.get_certificate_status(TENANT, CLIENT).state,
        cert_auth.CertificateState.VALID,
    )
    self.assertIs(cert_auth.load_certificate(TENANT, CLIENT), generated)

    cert_auth.clear_session_certificates()
    self.assertIs(
        cert_auth.get_certificate_status(TENANT, CLIENT).state,
        cert_auth.CertificateState.SESSION_ONLY,
    )
    with self.assertRaises(cert_auth.CertificateSetupRequired):
      cert_auth.load_certificate(TENANT, CLIENT)

  def test_session_certificate_keeps_its_upload_record(self):
    self.use_store(credential_store.SessionCredentialStore())
    cert_auth.generate_certificate(
        TENANT, CLIENT, passphrase=None, upload_pending=True
    )

    status = cert_auth.get_certificate_status(TENANT, CLIENT)

    self.assertIs(status.state, cert_auth.CertificateState.VALID)
    self.assertTrue(status.upload_pending)

  def test_short_passphrase_is_rejected_before_writing(self):
    self.use_store(credential_store.SessionCredentialStore())
    with self.assertRaises(ValueError):
      cert_auth.generate_certificate(TENANT, CLIENT, passphrase="short")
    self.assertFalse(cert_auth.get_cert_paths(TENANT, CLIENT).pem_path.exists())


class PolicyTest(CertAuthTestBase):

  def test_validity_days_are_clamped(self):
    for raw, expected in (("", 90), ("45", 45), ("200", 90), ("10", 30),
                          ("abc", 90)):
      with mock.patch.dict(os.environ, {cert_auth.VALIDITY_DAYS_ENV_VAR: raw}):
        self.assertEqual(cert_auth.configured_validity_days(), expected, raw)

  def test_previous_certificate_parameters_are_noncompliant(self):
    _, cert = _make_certificate(2048, 730)
    info = cert_auth.describe_certificate(cert)
    self.assertIs(
        cert_auth.evaluate_certificate(info, _NOW),
        cert_auth.CertificateState.NONCOMPLIANT,
    )
    _, long_cert = _make_certificate(3072, 365)
    self.assertIs(
        cert_auth.evaluate_certificate(
            cert_auth.describe_certificate(long_cert), _NOW
        ),
        cert_auth.CertificateState.NONCOMPLIANT,
    )

  def test_paths_validate_ids_and_hash_domain_tenants(self):
    paths = cert_auth.get_cert_paths("contoso.onmicrosoft.com", CLIENT)
    self.assertRegex(paths.directory.name, r"^[0-9a-f]{32}_" + CLIENT + "$")
    for tenant, client in (("../x", CLIENT), (TENANT, "../x"), ("", CLIENT)):
      with self.assertRaises(ValueError):
        cert_auth.get_cert_paths(tenant, client)

  def test_missing_and_unreadable_states(self):
    self.use_keyring()
    status = cert_auth.get_certificate_status(TENANT, CLIENT)
    self.assertIs(status.state, cert_auth.CertificateState.MISSING)
    status.paths.directory.mkdir(parents=True, exist_ok=True)
    status.paths.pem_path.write_bytes(b"not a certificate")
    self.assertIs(
        cert_auth.get_certificate_status(TENANT, CLIENT).state,
        cert_auth.CertificateState.UNREADABLE,
    )


class LegacyFolderTest(CertAuthTestBase):

  def _make_legacy(self, tenant=TENANT, client=CLIENT):
    legacy_dir = self.root / "project" / "certificate" / f"{tenant}_{client}"
    legacy_dir.mkdir(parents=True)
    _, cert = _make_certificate(2048, 730)
    (legacy_dir / "certificate.pem").write_bytes(
        cert.public_bytes(serialization.Encoding.PEM)
    )
    (legacy_dir / "passkey.pfx").write_bytes(b"legacy")
    return legacy_dir, cert

  def test_finds_and_removes_legacy_folder(self):
    legacy_dir, cert = self._make_legacy()
    project = str(self.root / "project")
    legacy = cert_auth.find_legacy_certificate(
        TENANT, CLIENT, project_root=project
    )
    self.assertIsNotNone(legacy)
    self.assertEqual(
        legacy.info.sha1_thumbprint,
        cert.fingerprint(hashes.SHA1()).hex().upper(),
    )
    self.assertTrue(cert_auth.remove_legacy_certificate(legacy))
    self.assertFalse(legacy_dir.exists())
    self.assertFalse((self.root / "project" / "certificate").exists())
    self.assertTrue((self.root / "project").exists())

  def test_ignores_symlinks_and_invalid_ids(self):
    project = self.root / "project"
    (project / "certificate").mkdir(parents=True)
    outside = self.root / "outside"
    outside.mkdir()
    (project / "certificate" / f"{TENANT}_{CLIENT}").symlink_to(
        outside, target_is_directory=True
    )
    self.assertIsNone(
        cert_auth.find_legacy_certificate(
            TENANT, CLIENT, project_root=str(project)
        )
    )
    self.assertIsNone(
        cert_auth.find_legacy_certificate(
            "../x", CLIENT, project_root=str(project)
        )
    )
    self.assertIsNone(
        cert_auth.find_legacy_certificate(
            TENANT, "11111111-2222-3333-4444-000000000000",
            project_root=str(project),
        )
    )


if __name__ == "__main__":
  unittest.main()
