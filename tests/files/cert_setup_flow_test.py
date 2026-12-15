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

"""Unit tests for the Shallow Scan certificate setup flow (dialogs mocked)."""

import datetime
import unittest
from unittest import mock

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives import serialization

from core import cert_auth
from tests.files.cert_auth_test import _FakeBackend
from tests.files.cert_auth_test import _make_certificate
from tests.files.cert_auth_test import _RejectingBackend
from tests.files.cert_auth_test import CertAuthTestBase
from tests.files.cert_auth_test import CLIENT
from tests.files.cert_auth_test import SESSION_PASSPHRASE
from tests.files.cert_auth_test import TENANT
from ui.files_shallow import shallow_ui_helpers as helpers
from util import credential_store


def _config(tenant=TENANT, clients=(CLIENT,)):
  return mock.Mock(
      tenant_id=tenant,
      client_ids=list(clients),
      client_secrets=["client-secret-value"] * len(clients),
      retries=1,
      backoff=1,
  )


def _fake_dialog(action=None, passphrase=None, result=None):
  """Returns a dialog class that records its arguments and answers at once."""
  calls = []

  class _Dialog:

    def __init__(self, *args, **kwargs):
      calls.append((args, kwargs))
      self.dialog = mock.Mock()
      self.action = action
      self.passphrase = passphrase
      self.result = result

  _Dialog.calls = calls
  return _Dialog


class CertificateSetupFlowTest(CertAuthTestBase):

  def setUp(self):
    super().setUp()
    self.tool = mock.Mock()
    self.ctk = mock.Mock()
    progress = mock.patch.object(
        helpers,
        "_run_with_progress",
        side_effect=self._run_inline,
    )
    self.progress = progress.start()
    self.addCleanup(progress.stop)
    modal = mock.patch.object(
        helpers, "_show_cert_upload_instructions_modal", return_value=True
    )
    self.modal = modal.start()
    self.addCleanup(modal.stop)
    project = mock.patch.object(
        cert_auth, "get_project_root", return_value=str(self.root / "project")
    )
    project.start()
    self.addCleanup(project.stop)

  @staticmethod
  def _run_inline(tool, ctk, title, message, func):
    try:
      return func(), None
    except Exception as error:  # pylint: disable=broad-except
      # Mirrors _run_with_progress by capturing any callback error for assertions.
      return None, error

  def _ensure(self, config=None):
    return helpers.ensure_certificates_and_prompt(
        self.tool, config or _config(), self.ctk
    )

  def _modal_kwargs(self):
    self.modal.assert_called_once()
    return self.modal.call_args.kwargs

  def test_valid_certificate_is_used_without_prompts(self):
    self.use_keyring()
    generated = cert_auth.generate_certificate(TENANT, CLIENT)
    self.assertTrue(self._ensure())
    self.modal.assert_not_called()
    self.progress.assert_not_called()
    reminders = self.tool.certificate_reminders
    self.assertEqual(len(reminders), 1)
    self.assertEqual(
        reminders[0].info.sha1_thumbprint, generated.info.sha1_thumbprint
    )

  def test_missing_certificate_is_generated_and_upload_shown(self):
    self.use_keyring()
    self.assertTrue(self._ensure())
    kwargs = self._modal_kwargs()
    self.assertEqual(kwargs["reason"], "new")
    self.assertIsNone(kwargs["previous"])
    status = cert_auth.get_certificate_status(TENANT, CLIENT)
    self.assertIs(status.state, cert_auth.CertificateState.VALID)

  def test_cancelled_upload_stops_the_scan(self):
    self.use_keyring()
    self.modal.return_value = False
    self.assertFalse(self._ensure())

  def test_cancelled_upload_is_offered_again_on_the_next_run(self):
    self.use_keyring()
    self.modal.return_value = False
    self.assertFalse(self._ensure())
    generated = self.modal.call_args.args[1]
    self.modal.reset_mock()
    self.progress.reset_mock()
    self.modal.return_value = True

    ready = self._ensure()

    self.assertTrue(ready)
    kwargs = self._modal_kwargs()
    self.assertEqual(kwargs["reason"], "pending")
    self.assertIsNone(kwargs["previous"])
    self.assertEqual(
        self.modal.call_args.args[1].info.sha1_thumbprint,
        generated.info.sha1_thumbprint,
    )
    self.progress.assert_not_called()
    status = cert_auth.get_certificate_status(TENANT, CLIENT)
    self.assertFalse(status.upload_pending)

  def test_upload_offered_again_can_be_cancelled_again(self):
    self.use_keyring()
    self.modal.return_value = False
    self.assertFalse(self._ensure())
    self.modal.reset_mock()

    ready = self._ensure()

    self.assertFalse(ready)
    self.assertEqual(self._modal_kwargs()["reason"], "pending")
    status = cert_auth.get_certificate_status(TENANT, CLIENT)
    self.assertTrue(status.upload_pending)

  def test_confirmed_upload_is_not_offered_again(self):
    self.use_keyring()
    self.assertTrue(self._ensure())
    self.modal.reset_mock()

    ready = self._ensure()

    self.assertTrue(ready)
    self.modal.assert_not_called()

  def test_session_only_certificate_upload_is_offered_again(self):
    self.use_store(credential_store.SessionCredentialStore())
    self.modal.return_value = False
    with mock.patch.object(
        helpers, "PassphraseDialog", _fake_dialog(action="session_only")
    ):
      self.assertFalse(self._ensure())
    generated = self.modal.call_args.args[1]
    self.modal.reset_mock()
    self.modal.return_value = True

    ready = self._ensure()

    self.assertTrue(ready)
    self.assertEqual(self._modal_kwargs()["reason"], "pending")
    self.assertIs(self.modal.call_args.args[1], generated)

  def test_upload_stays_pending_when_confirmation_cannot_be_recorded(self):
    self.use_keyring()
    with mock.patch.object(
        cert_auth, "confirm_certificate_upload", side_effect=OSError("disk")
    ):
      ready = self._ensure()

    self.assertTrue(ready)
    status = cert_auth.get_certificate_status(TENANT, CLIENT)
    self.assertTrue(status.upload_pending)

  def test_upload_text_for_certificate_waiting_for_upload(self):
    self.use_keyring()
    loaded = cert_auth.generate_certificate(TENANT, CLIENT, upload_pending=True)

    text = helpers._upload_intro_text("pending", loaded, None)

    self.assertIn("waiting to be uploaded", text)
    self.assertIn("It is valid until", text)

  def test_legacy_folder_is_listed_and_removed_after_check(self):
    self.use_keyring()
    legacy_dir = self.root / "project" / "certificate" / f"{TENANT}_{CLIENT}"
    legacy_dir.mkdir(parents=True)
    _, legacy_cert = _make_certificate(2048, 730)
    (legacy_dir / "certificate.pem").write_bytes(
        legacy_cert.public_bytes(serialization.Encoding.PEM)
    )
    self.assertTrue(self._ensure())
    kwargs = self._modal_kwargs()
    self.assertEqual(kwargs["reason"], "legacy")
    self.assertEqual(
        kwargs["previous"].sha1_thumbprint,
        legacy_cert.fingerprint(hashes.SHA1()).hex().upper(),
    )
    self.assertTrue(legacy_dir.exists())
    helpers._remove_pending_legacy_certificates(self.tool)
    self.assertFalse(legacy_dir.exists())

  def test_legacy_folder_is_removed_when_new_certificate_already_exists(self):
    self.use_keyring()
    cert_auth.generate_certificate(TENANT, CLIENT)
    legacy_dir = self.root / "project" / "certificate" / f"{TENANT}_{CLIENT}"
    legacy_dir.mkdir(parents=True)
    _, legacy_cert = _make_certificate(2048, 730)
    (legacy_dir / "certificate.pem").write_bytes(
        legacy_cert.public_bytes(serialization.Encoding.PEM)
    )
    self.assertTrue(self._ensure())
    self.modal.assert_not_called()
    logged = " ".join(str(call.args[0]) for call in self.tool.log_msg.call_args_list)
    self.assertIn(legacy_cert.fingerprint(hashes.SHA1()).hex().upper(), logged)
    helpers._remove_pending_legacy_certificates(self.tool)
    self.assertFalse(legacy_dir.exists())

  def test_renewal_window_offers_replacement(self):
    self.use_keyring()
    issued = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(
        days=80
    )
    current = cert_auth.generate_certificate(TENANT, CLIENT, now=issued)

    with mock.patch.object(helpers.messagebox, "askyesno", return_value=False):
      self.assertTrue(self._ensure())
    self.modal.assert_not_called()

    with mock.patch.object(helpers.messagebox, "askyesno", return_value=True):
      self.assertTrue(self._ensure())
    kwargs = self._modal_kwargs()
    self.assertEqual(kwargs["reason"], "renewal")
    self.assertEqual(
        kwargs["previous"].sha1_thumbprint, current.info.sha1_thumbprint
    )

  def test_expired_certificate_is_replaced(self):
    self.use_keyring()
    issued = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(
        days=120
    )
    expired = cert_auth.generate_certificate(TENANT, CLIENT, now=issued)
    self.assertTrue(self._ensure())
    kwargs = self._modal_kwargs()
    self.assertEqual(kwargs["reason"], "renewal")
    self.assertEqual(
        kwargs["previous"].sha1_thumbprint, expired.info.sha1_thumbprint
    )

  def test_locked_certificate_can_be_replaced_or_cancelled(self):
    backend = self.use_keyring()
    cert_auth.generate_certificate(TENANT, CLIENT)
    backend.values.clear()

    cancel_dialog = _fake_dialog(result=None)
    with mock.patch.object(helpers, "CertificateUnlockDialog", cancel_dialog):
      self.assertFalse(self._ensure())
    self.modal.assert_not_called()

    generate_dialog = _fake_dialog(result="generate")
    with mock.patch.object(helpers, "CertificateUnlockDialog", generate_dialog):
      self.assertTrue(self._ensure())
    self.assertEqual(self._modal_kwargs()["reason"], "replacement")

  def test_session_store_uses_passphrase_or_session_only(self):
    self.use_store(credential_store.SessionCredentialStore())
    with mock.patch.object(
        helpers,
        "PassphraseDialog",
        _fake_dialog(action="submit", passphrase=SESSION_PASSPHRASE),
    ):
      self.assertTrue(self._ensure())
    self.assertTrue(cert_auth.get_cert_paths(TENANT, CLIENT).pfx_path.exists())

    cert_auth.remove_local_certificate(TENANT, CLIENT)
    self.modal.reset_mock()
    with mock.patch.object(
        helpers, "PassphraseDialog", _fake_dialog(action="session_only")
    ):
      self.assertTrue(self._ensure())
    self.assertFalse(cert_auth.get_cert_paths(TENANT, CLIENT).pfx_path.exists())

    with mock.patch.object(
        helpers, "PassphraseDialog", _fake_dialog(action=None)
    ):
      cert_auth.remove_local_certificate(TENANT, CLIENT)
      self.assertFalse(self._ensure())

  def test_credential_store_failure_falls_back_to_session_storage(self):
    self.use_keyring(_RejectingBackend())
    dialog = _fake_dialog(action="session_only")
    with mock.patch.object(helpers, "PassphraseDialog", dialog):
      self.assertTrue(self._ensure())
    self.assertEqual(len(dialog.calls), 1)
    self.assertIs(
        credential_store.get_credential_store().mode,
        credential_store.StoreMode.SESSION,
    )
    loaded = self.modal.call_args.args[1]
    self.assertFalse(loaded.pfx_written)

  def test_invalid_identifiers_are_reported(self):
    self.use_keyring()
    with mock.patch.object(helpers.messagebox, "showerror") as showerror:
      self.assertFalse(self._ensure(_config(tenant="tenant")))
      self.assertFalse(self._ensure(_config(clients=("client-1",))))
    self.assertEqual(showerror.call_count, 2)

  def test_reminder_lines_and_local_removal(self):
    backend = self.use_keyring()
    self.assertTrue(self._ensure())
    lines = helpers.certificate_reminder_lines(self.tool)
    info = self.tool.certificate_reminders[0].info
    self.assertEqual(len(lines), 1)
    self.assertIn(info.sha1_thumbprint, lines[0])

    button = mock.Mock()
    with mock.patch.object(helpers.messagebox, "askyesno", return_value=True):
      helpers._remove_local_certificates(self.tool, button)
    self.assertIs(
        cert_auth.get_certificate_status(TENANT, CLIENT).state,
        cert_auth.CertificateState.MISSING,
    )
    self.assertEqual(backend.values, {})
    button.configure.assert_called_with(
        text="Removed from this device", state="disabled"
    )
    self.assertTrue(self.tool.certificate_local_copies_removed)

  def test_reminder_helpers_ignore_tools_without_reminders(self):
    self.assertEqual(helpers.certificate_reminder_lines(object()), [])
    helpers.close_scan_certificate_manager(object())
    factory = mock.Mock()
    tool = mock.Mock()
    tool.factory = factory
    helpers.close_scan_certificate_manager(tool)
    factory.close_cert_token_manager.assert_called_once_with()


if __name__ == "__main__":
  unittest.main()
