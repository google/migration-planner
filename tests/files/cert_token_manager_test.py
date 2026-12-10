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

"""Unit tests for in-memory certificate handling in CertTokenManager."""

import base64
import json
import unittest
from unittest import mock

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding
from cryptography.hazmat.primitives.asymmetric import rsa

from core import cert_auth
from tests.files.cert_auth_test import CertAuthTestBase
from tests.files.cert_auth_test import CLIENT
from tests.files.cert_auth_test import TENANT
from util.files_shallow.cert_token_manager import CertTokenManager


def _b64url_decode(value: str) -> bytes:
  return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


class CertTokenManagerKeyTest(CertAuthTestBase):

  def _manager(self):
    manager = CertTokenManager(
        TENANT,
        [CLIENT],
        ["client-secret-value-1"],
        concurrency=1,
        retries=1,
        backoff=1,
    )
    self.addCleanup(manager.close)
    return manager

  def test_assertion_is_signed_with_in_memory_key(self):
    self.use_keyring()
    generated = cert_auth.generate_certificate(TENANT, CLIENT)
    manager = self._manager()

    self.assertEqual(manager.load_all_certificates(), [str(generated.pem_path)])
    loaded = manager._app_certs[CLIENT]
    self.assertIsInstance(loaded.private_key, rsa.RSAPrivateKey)

    assertion = manager._create_client_assertion(CLIENT)
    header_b64, payload_b64, signature_b64 = assertion.split(".")
    header = json.loads(_b64url_decode(header_b64))
    payload = json.loads(_b64url_decode(payload_b64))
    self.assertEqual(header["alg"], "RS256")
    self.assertEqual(
        _b64url_decode(header["x5t"]),
        bytes.fromhex(generated.info.sha1_thumbprint),
    )
    self.assertEqual(payload["iss"], CLIENT)
    self.assertEqual(payload["sub"], CLIENT)
    self.assertIn(TENANT, payload["aud"])
    generated.certificate.public_key().verify(
        _b64url_decode(signature_b64),
        f"{header_b64}.{payload_b64}".encode("ascii"),
        padding.PKCS1v15(),
        hashes.SHA256(),
    )

    manager.close()
    self.assertEqual(manager._app_certs, {})

  def test_missing_certificate_requires_setup(self):
    self.use_keyring()
    manager = self._manager()
    with self.assertRaises(cert_auth.CertificateSetupRequired):
      manager.load_all_certificates()
    with self.assertRaises(cert_auth.CertificateSetupRequired):
      manager.load_or_generate_all_certificates()

  def test_factory_closes_certificate_manager(self):
    from estimators.factory import EstimatorFactory  # pylint: disable=g-import-not-at-top

    config = mock.Mock(
        tenant_id=TENANT,
        client_ids=[CLIENT],
        client_secrets=["client-secret-value-1"],
        concurrency=1,
        retries=1,
        backoff=1,
    )
    factory = EstimatorFactory(config)
    factory.close_cert_token_manager()  # Nothing created yet.
    manager = factory.get_cert_token_manager()
    with mock.patch.object(manager, "close") as close:
      factory.close_cert_token_manager()
    close.assert_called_once_with()
    self.assertIsNone(factory.cert_token_manager)
    self.assertIsNot(factory.get_cert_token_manager(), manager)
    factory.close_cert_token_manager()


if __name__ == "__main__":
  unittest.main()
