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

"""Unit tests for the OS credential store wrapper and session fallback."""

import os
import unittest
from unittest import mock

from keyring import errors as keyring_errors

from util import credential_store
from util import redactor


class _FakeBackend:
  """In-memory stand-in for a keyring backend."""

  viable = True

  def __init__(self):
    self.values = {}
    self.persist = None

  def get_password(self, service, key):
    return self.values.get((service, key))

  def set_password(self, service, key, value):
    self.values[(service, key)] = value

  def delete_password(self, service, key):
    if (service, key) not in self.values:
      raise keyring_errors.PasswordDeleteError("not found")
    del self.values[(service, key)]


class _NotViableBackend(_FakeBackend):
  viable = False


class _LockedBackend(_FakeBackend):

  def get_password(self, service, key):
    raise keyring_errors.KeyringLocked("collection is locked")

  def set_password(self, service, key, value):
    raise keyring_errors.PasswordSetError("cannot save")


class CredentialStoreTestBase(unittest.TestCase):

  def setUp(self):
    super().setUp()
    credential_store.reset_credential_store()
    self.addCleanup(credential_store.reset_credential_store)
    self.addCleanup(redactor.clear_registered)


class SessionStoreTest(CredentialStoreTestBase):

  def test_round_trip_and_clear(self):
    store = credential_store.SessionCredentialStore()
    self.assertIs(store.mode, credential_store.StoreMode.SESSION)
    self.assertIsNone(store.get("k"))
    store.set("k", "session-passphrase-value")
    self.assertEqual(store.get("k"), "session-passphrase-value")
    store.delete("k")
    store.delete("k")
    self.assertIsNone(store.get("k"))
    store.set("k2", "another-session-value")
    store.clear()
    self.assertIsNone(store.get("k2"))

  def test_values_are_registered_for_redaction(self):
    store = credential_store.SessionCredentialStore()
    store.set("k", "Redact-This-Passphrase-123")
    self.assertNotIn(
        "Redact-This-Passphrase-123",
        redactor.sanitize_secrets("value=Redact-This-Passphrase-123"),
    )


class KeyringStoreTest(CredentialStoreTestBase):

  def test_round_trip_uses_service_name(self):
    backend = _FakeBackend()
    store = credential_store.KeyringCredentialStore(backend)
    self.assertIs(store.mode, credential_store.StoreMode.KEYRING)
    store.set("sharepoint-cert:key", "keyring-passphrase-value")
    self.assertIn(
        (credential_store.SERVICE_NAME, "sharepoint-cert:key"), backend.values
    )
    self.assertEqual(
        store.get("sharepoint-cert:key"), "keyring-passphrase-value"
    )
    store.delete("sharepoint-cert:key")
    store.delete("sharepoint-cert:key")  # Missing entries are ignored.
    self.assertIsNone(store.get("sharepoint-cert:key"))

  def test_backend_errors_become_credential_store_errors(self):
    store = credential_store.KeyringCredentialStore(_LockedBackend())
    with self.assertRaises(credential_store.CredentialStoreError):
      store.get("k")
    with self.assertRaises(credential_store.CredentialStoreError):
      store.set("k", "value-that-cannot-be-saved")


class StoreSelectionTest(CredentialStoreTestBase):

  def test_env_override_selects_session_store(self):
    with mock.patch.dict(
        os.environ, {credential_store.CREDENTIAL_STORE_ENV_VAR: "session"}
    ), mock.patch.object(
        credential_store, "_select_native_backend"
    ) as select:
      store = credential_store.get_credential_store()
    self.assertIsInstance(store, credential_store.SessionCredentialStore)
    select.assert_not_called()

  def test_uses_first_viable_native_backend(self):
    with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(
        credential_store,
        "_native_backend_classes",
        return_value=iter([_NotViableBackend, _FakeBackend]),
    ):
      store = credential_store.get_credential_store()
    self.assertIsInstance(store, credential_store.KeyringCredentialStore)
    self.assertIn("_FakeBackend", store.description)
    self.assertIs(credential_store.get_credential_store(), store)

  def test_falls_back_to_session_store_without_native_backend(self):
    with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(
        credential_store,
        "_native_backend_classes",
        return_value=iter([_NotViableBackend]),
    ):
      store = credential_store.get_credential_store()
    self.assertIsInstance(store, credential_store.SessionCredentialStore)

  def test_only_platform_native_backends_are_considered(self):
    with mock.patch.object(credential_store.sys, "platform", "linux"):
      names = [
          f"{cls.__module__}.{cls.__name__}"
          for cls in credential_store._native_backend_classes()
      ]
    self.assertTrue(names)
    for name in names:
      self.assertTrue(
          name.startswith((
              "keyring.backends.SecretService",
              "keyring.backends.libsecret",
              "keyring.backends.kwallet",
          )),
          name,
      )
    with mock.patch.object(credential_store.sys, "platform", "sunos5"):
      self.assertEqual(list(credential_store._native_backend_classes()), [])

  def test_windows_backend_keeps_entries_on_this_computer(self):
    with mock.patch.object(
        credential_store.sys, "platform", "win32"
    ), mock.patch.object(
        credential_store,
        "_native_backend_classes",
        return_value=iter([_FakeBackend]),
    ):
      backend = credential_store._select_native_backend()
    self.assertEqual(backend.persist, "local machine")

  def test_use_session_store_switches_mode(self):
    with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(
        credential_store,
        "_native_backend_classes",
        return_value=iter([_FakeBackend]),
    ):
      self.assertIs(
          credential_store.get_credential_store().mode,
          credential_store.StoreMode.KEYRING,
      )
    session = credential_store.use_session_store()
    self.assertIs(session.mode, credential_store.StoreMode.SESSION)
    self.assertIs(credential_store.get_credential_store(), session)


if __name__ == "__main__":
  unittest.main()
