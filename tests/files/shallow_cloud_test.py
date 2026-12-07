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

"""Tests for cloud-aware endpoints and portal text in Files Shallow Scan.

Run with:
  python3 -m unittest tests.files.shallow_cloud_test -v
"""

import base64
import json
import os
import unittest
from unittest import mock

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from ui.files_shallow import shallow_ui_helpers
from util.cloud_environment import CLOUD_ENVIRONMENT_ENV_VAR
from util.cloud_environment import CloudEnvironment
from util.files_shallow.cert_token_manager import CertTokenManager


def _generate_test_private_key_pem() -> str:
  key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
  return key.private_bytes(
      encoding=serialization.Encoding.PEM,
      format=serialization.PrivateFormat.PKCS8,
      encryption_algorithm=serialization.NoEncryption(),
  ).decode("utf-8")


def _decode_jwt_payload(jwt_token: str) -> dict[str, object]:
  payload_b64 = jwt_token.split(".")[1]
  payload_b64 += "=" * (-len(payload_b64) % 4)
  return json.loads(base64.urlsafe_b64decode(payload_b64))


class ShallowFilesCloudTest(unittest.TestCase):
  """Covers Commercial vs. GCC High behavior in Shallow Scan helpers."""

  @classmethod
  def setUpClass(cls):
    super().setUpClass()
    cls.private_key_pem = _generate_test_private_key_pem()

  def _make_cert_manager(self) -> CertTokenManager:
    manager = CertTokenManager(
        tenant_id="tenant-123",
        client_ids=["client-abc"],
        client_secrets=["secret-xyz"],
        concurrency=1,
    )
    manager._app_certs["client-abc"] = {
        "thumbprint": "00112233445566778899aabbccddeeff00112233",
        "private_key_pem": self.private_key_pem,
    }
    manager.session = mock.Mock()
    return manager

  def test_client_assertion_audience_uses_active_cloud_login_host(self):
    cases = [
        (
            CloudEnvironment.COMMERCIAL.value,
            "https://login.microsoftonline.com/tenant-123/oauth2/v2.0/token",
        ),
        (
            CloudEnvironment.GCC_HIGH.value,
            "https://login.microsoftonline.us/tenant-123/oauth2/v2.0/token",
        ),
    ]
    for cloud_val, expected_aud in cases:
      with self.subTest(cloud=cloud_val):
        manager = self._make_cert_manager()
        with mock.patch.dict(
            os.environ, {CLOUD_ENVIRONMENT_ENV_VAR: cloud_val}, clear=True
        ):
          assertion = manager._create_client_assertion("client-abc")
        payload = _decode_jwt_payload(assertion)
        self.assertEqual(payload["aud"], expected_aud)

  def test_acquire_token_for_domain_uses_active_cloud_token_url(self):
    cases = [
        (
            CloudEnvironment.COMMERCIAL.value,
            "contoso.sharepoint.com",
            "https://login.microsoftonline.com/tenant-123/oauth2/v2.0/token",
        ),
        (
            CloudEnvironment.GCC_HIGH.value,
            "contoso.sharepoint.us",
            "https://login.microsoftonline.us/tenant-123/oauth2/v2.0/token",
        ),
    ]
    for cloud_val, domain, expected_url in cases:
      with self.subTest(cloud=cloud_val):
        manager = self._make_cert_manager()
        resp = mock.Mock(status_code=200)
        resp.json.return_value = {"access_token": "tok", "expires_in": 3600}
        manager.session.post.return_value = resp

        with mock.patch.dict(
            os.environ, {CLOUD_ENVIRONMENT_ENV_VAR: cloud_val}, clear=True
        ):
          token_data = manager._acquire_token_for_domain("client-abc", domain)

        self.assertEqual(token_data["domain"], domain)
        post_call = manager.session.post.call_args
        self.assertEqual(post_call.args[0], expected_url)
        self.assertEqual(post_call.kwargs["data"]["scope"], f"https://{domain}/.default")
        assertion_payload = _decode_jwt_payload(
            post_call.kwargs["data"]["client_assertion"]
        )
        self.assertEqual(assertion_payload["aud"], expected_url)

  def test_validate_certificate_auth_resolves_root_site_on_active_cloud(self):
    cases = [
        (
            CloudEnvironment.COMMERCIAL.value,
            "https://graph.microsoft.com/v1.0/sites/root?$select=webUrl",
            "https://contoso.sharepoint.com",
            "contoso.sharepoint.com",
        ),
        (
            CloudEnvironment.GCC_HIGH.value,
            "https://graph.microsoft.us/v1.0/sites/root?$select=webUrl",
            "https://contoso.sharepoint.us",
            "contoso.sharepoint.us",
        ),
    ]
    for cloud_val, expected_graph_url, root_web_url, expected_domain in cases:
      with self.subTest(cloud=cloud_val):
        config = mock.Mock(
            tenant_id="tenant-123",
            client_ids=["client-abc"],
            client_secrets=["secret-xyz"],
            retries=1,
            backoff=1,
        )
        graph_mgr = mock.MagicMock()
        graph_mgr.__enter__.return_value = graph_mgr
        graph_mgr.get_valid_token_slot.return_value = {"token": "graph-tok"}
        graph_resp = mock.Mock(status_code=200)
        graph_resp.json.return_value = {"webUrl": root_web_url}
        graph_mgr.session.get.return_value = graph_resp

        cert_mgr = mock.MagicMock()
        cert_mgr.__enter__.return_value = cert_mgr
        cert_mgr.apps = [("client-abc", "secret-xyz")]
        cert_mgr.get_valid_token_slot.return_value = {
            "token": "sp-tok",
            "client_id": "client-abc",
        }
        cert_mgr.session.get.return_value = mock.Mock(status_code=200)

        with (
            mock.patch.dict(
                os.environ, {CLOUD_ENVIRONMENT_ENV_VAR: cloud_val}, clear=True
            ),
            mock.patch.object(shallow_ui_helpers, "TokenManager", return_value=graph_mgr),
            mock.patch.object(shallow_ui_helpers, "CertTokenManager", return_value=cert_mgr),
            mock.patch.object(shallow_ui_helpers, "_apply_preflight_retry_policy"),
        ):
          ok, detail = shallow_ui_helpers.validate_certificate_auth(config)

        self.assertEqual((ok, detail), (True, expected_domain))
        self.assertEqual(
            graph_mgr.session.get.call_args.args[0], expected_graph_url
        )
        self.assertEqual(
            cert_mgr.session.get.call_args.args[0],
            f"https://{expected_domain}/_api/web?$select=Title",
        )

  def test_cert_upload_modal_displays_active_cloud_portal_name(self):
    cases = [
        (CloudEnvironment.COMMERCIAL.value, "Microsoft Azure portal"),
        (
            CloudEnvironment.GCC_HIGH.value,
            "Azure Government portal (portal.azure.us)",
        ),
    ]
    for cloud_val, expected_portal in cases:
      with self.subTest(cloud=cloud_val):
        label_texts = []
        fake_ctk = mock.MagicMock()

        def _capture_label(*args, **kwargs):
          if "text" in kwargs:
            label_texts.append(kwargs["text"])
          return mock.MagicMock()

        fake_ctk.CTkLabel.side_effect = _capture_label
        parent = mock.MagicMock()
        parent.winfo_rootx.return_value = 0
        parent.winfo_rooty.return_value = 0
        parent.winfo_width.return_value = 800
        parent.winfo_height.return_value = 600

        with mock.patch.dict(
            os.environ, {CLOUD_ENVIRONMENT_ENV_VAR: cloud_val}, clear=True
        ):
          shallow_ui_helpers._show_cert_upload_instructions_modal(
              parent,
              "/tmp/cert.pem",
              "client-abc",
              "secret-xyz",
              "tenant-123",
              fake_ctk,
          )

        self.assertTrue(
            any(expected_portal in text for text in label_texts),
            f"Expected {expected_portal!r} in {label_texts!r}",
        )


if __name__ == "__main__":
  unittest.main()
