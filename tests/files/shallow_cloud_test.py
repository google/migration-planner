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

import datetime
import os
from pathlib import Path
import unittest
from unittest import mock

from core import cert_auth
from cryptography.hazmat.primitives.asymmetric import rsa
from ui.files_shallow import shallow_ui_helpers
from util.cloud_environment import CLOUD_ENVIRONMENT_ENV_VAR
from util.cloud_environment import CloudEnvironment
from util.files_shallow.cert_token_manager import CertTokenManager

_TENANT_ID = "11111111-2222-3333-4444-555555555555"
_CLIENT_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"


def _make_loaded_cert() -> cert_auth.LoadedCertificate:
  key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
  now = datetime.datetime.now(datetime.timezone.utc)
  info = cert_auth.CertificateInfo(
      sha1_thumbprint="00112233445566778899AABBCCDDEEFF00112233",
      sha256_thumbprint="0" * 64,
      not_valid_before=now - datetime.timedelta(days=1),
      not_valid_after=now + datetime.timedelta(days=89),
      key_size=2048,
      subject=f"CN=MigrationPlanner-{_CLIENT_ID[:8]}",
  )
  return cert_auth.LoadedCertificate(
      client_id=_CLIENT_ID,
      private_key=key,
      certificate=mock.MagicMock(),
      info=info,
      pem_path=Path("/tmp/cert.pem"),
      pfx_written=True,
  )


class ShallowFilesCloudTest(unittest.TestCase):
  """Covers Commercial vs. GCC High behavior in Shallow Scan helpers."""

  @classmethod
  def setUpClass(cls):
    super().setUpClass()
    cls.loaded_cert = _make_loaded_cert()

  def _make_cert_manager(self) -> CertTokenManager:
    manager = CertTokenManager(
        tenant_id=_TENANT_ID,
        client_ids=[_CLIENT_ID],
        client_secrets=["secret-xyz"],
        concurrency=1,
    )
    manager._load_certificate = mock.Mock(return_value=self.loaded_cert)
    return manager

  def test_authority_url_uses_active_cloud_login_host(self):
    cases = [
        (
            CloudEnvironment.COMMERCIAL.value,
            f"https://login.microsoftonline.com/{_TENANT_ID}",
        ),
        (
            CloudEnvironment.GCC_HIGH.value,
            f"https://login.microsoftonline.us/{_TENANT_ID}",
        ),
    ]
    for cloud_val, expected_authority in cases:
      with self.subTest(cloud=cloud_val):
        with mock.patch.dict(
            os.environ, {CLOUD_ENVIRONMENT_ENV_VAR: cloud_val}, clear=True
        ):
          manager = self._make_cert_manager()
          self.assertEqual(manager._authority_url(), expected_authority)
          manager.close()

  def test_acquire_token_for_domain_uses_active_cloud_authority_and_scope(self):
    cases = [
        (
            CloudEnvironment.COMMERCIAL.value,
            "contoso.sharepoint.com",
            f"https://login.microsoftonline.com/{_TENANT_ID}",
        ),
        (
            CloudEnvironment.GCC_HIGH.value,
            "contoso.sharepoint.us",
            f"https://login.microsoftonline.us/{_TENANT_ID}",
        ),
    ]
    for cloud_val, domain, expected_authority in cases:
      with self.subTest(cloud=cloud_val):
        with mock.patch.dict(
            os.environ, {CLOUD_ENVIRONMENT_ENV_VAR: cloud_val}, clear=True
        ):
          manager = self._make_cert_manager()
          fake_app = mock.MagicMock()
          fake_app.authority.token_endpoint = (
              f"{expected_authority}/oauth2/v2.0/token"
          )
          fake_app.acquire_token_for_client.return_value = {
              "access_token": "tok",
              "expires_in": 3600,
          }
          with mock.patch(
              "util.auth_manager.msal.ConfidentialClientApplication",
              return_value=fake_app,
          ) as mock_cca:
            token_data = manager._acquire_token_for_domain(_CLIENT_ID, domain)
          manager.close()

        self.assertEqual(token_data["domain"], domain)
        self.assertEqual(mock_cca.call_args.kwargs["authority"], expected_authority)
        fake_app.acquire_token_for_client.assert_called_once_with(
            scopes=[f"https://{domain}/.default"]
        )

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
            tenant_id=_TENANT_ID,
            client_ids=[_CLIENT_ID],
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
        cert_mgr.apps = [(_CLIENT_ID, "secret-xyz")]
        cert_mgr.get_valid_token_slot.return_value = {
            "token": "sp-tok",
            "client_id": _CLIENT_ID,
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
              self.loaded_cert,
              _CLIENT_ID,
              fake_ctk,
          )

        self.assertTrue(
            any(expected_portal in text for text in label_texts),
            f"Expected {expected_portal!r} in {label_texts!r}",
        )


if __name__ == "__main__":
  unittest.main()
