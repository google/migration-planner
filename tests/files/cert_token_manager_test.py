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
from tests.util import entra_fakes
from util import constants
from util.files_shallow.cert_token_manager import CertTokenManager

SHAREPOINT_DOMAIN = "contoso.sharepoint.com"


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

  def test_token_request_is_signed_with_in_memory_key(self):
    self.use_keyring()
    generated = cert_auth.generate_certificate(TENANT, CLIENT)
    manager = self._manager()
    entra_fakes.answer_metadata_requests(manager)
    token_requests = []

    def _post(url, headers=None, data=None, timeout=None, allow_redirects=None):
      del headers
      token_requests.append((url, dict(data), timeout, allow_redirects))
      return entra_fakes.token_response("sharepoint-token-value")

    manager.token_session.post = _post

    self.assertEqual(manager.load_all_certificates(), [str(generated.pem_path)])
    loaded = manager._app_certs[CLIENT]
    self.assertIsInstance(loaded.private_key, rsa.RSAPrivateKey)
    token_data = manager._acquire_token_for_domain(CLIENT, SHAREPOINT_DOMAIN)

    self.assertEqual(token_data["token"], "sharepoint-token-value")
    self.assertEqual(token_data["domain"], SHAREPOINT_DOMAIN)
    self.assertEqual(len(token_requests), 1)
    url, data, timeout, allow_redirects = token_requests[0]
    self.assertEqual(url, constants.TOKEN_URL_TEMPLATE.format(TENANT))
    self.assertIsNotNone(timeout)
    self.assertIs(allow_redirects, False)
    self.assertEqual(data["client_id"], CLIENT)
    self.assertEqual(data["grant_type"], "client_credentials")
    self.assertEqual(data["scope"], f"https://{SHAREPOINT_DOMAIN}/.default")
    self.assertEqual(
        data["client_assertion_type"],
        "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
    )
    self.assertNotIn("client_secret", data)
    assertion = data["client_assertion"]
    if isinstance(assertion, bytes):
      assertion = assertion.decode("ascii")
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
    self.assertEqual(manager._msal_applications, {})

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
