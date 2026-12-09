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
"""Unit tests for util.redactor."""

import json
import os
import unittest
from unittest import mock

from util import redactor


class FakeResponse:

  def __init__(self, text: str, payload=None):
    self.text = text
    self._payload = payload

  def json(self):
    if self._payload is not None:
      return self._payload
    return json.loads(self.text)


class RedactorTest(unittest.TestCase):

  def setUp(self):
    redactor.clear_registered()

  def tearDown(self):
    redactor.clear_registered()

  def test_sanitize_secrets_masks_registered_and_encoded_secrets(self):
    raw_secret = "AbC~123+xyz/99"
    redactor.register_secret(raw_secret)
    text = f"raw={raw_secret} encoded=AbC~123%2Bxyz%2F99"
    sanitized = redactor.sanitize_secrets(text)
    self.assertNotIn(raw_secret, sanitized)
    self.assertNotIn("%2B", sanitized)
    self.assertEqual(sanitized, "raw=<SECRET> encoded=<SECRET>")

  def test_sanitize_secrets_masks_bearer_jwt_and_home_dir(self):
    jwt_token = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiIxMjM0NSJ9.signaturePart99"
    home = os.path.expanduser("~")
    text = f"Authorization: Bearer abc123.def_456 jwt={jwt_token} path={home}/work/file.py"
    sanitized = redactor.sanitize_secrets(text)
    self.assertNotIn("abc123.def_456", sanitized)
    self.assertNotIn("signaturePart99", sanitized)
    self.assertIn("Bearer <SECRET>", sanitized)
    self.assertIn("jwt=<SECRET>", sanitized)
    if len(home) > 1:
      self.assertNotIn(home, sanitized)
      self.assertIn("<HOME>/work/file.py", sanitized)

  def test_sanitize_pii_masks_registered_context_and_unregistered_patterns(self):
    redactor.register_context(
        tenant_id="11111111-2222-3333-4444-555555555555",
        client_id="abcde123-0000-0000-0000-000000000000",
        users=["alice@contoso.onmicrosoft.com"],
        sites=["https://contoso.sharepoint.com/sites/Finance"],
    )
    text = (
        "Tenant 11111111-2222-3333-4444-555555555555 client abcde123-0000-0000-0000-000000000000 "
        "user alice@contoso.onmicrosoft.com extra bob@fabrikam.onmicrosoft.com "
        "url https://fabrikam-my.sharepoint.com/personal/bob_fabrikam_onmicrosoft_com/Documents"
    )
    sanitized = redactor.sanitize_pii(text)
    self.assertIn("<TENANT_ID>", sanitized)
    self.assertIn("<CLIENT_ID>", sanitized)
    self.assertNotIn("alice@contoso.onmicrosoft.com", sanitized)
    self.assertNotIn("bob@fabrikam.onmicrosoft.com", sanitized)
    self.assertNotIn("fabrikam-my.sharepoint.com", sanitized)
    self.assertIn("https://<TENANT>/personal/<USER>/Documents", sanitized)

  def test_format_http_error_extracts_structured_fields_and_truncates(self):
    long_desc = "Invalid client credentials " + ("x" * 500)
    payload = {
        "error": "invalid_client",
        "error_description": long_desc,
        "correlation_id": "corr-999",
    }
    resp = FakeResponse(json.dumps(payload), payload=payload)
    formatted = redactor.format_http_error(resp)
    self.assertLessEqual(len(formatted), redactor.DEFAULT_HTTP_ERROR_MAX_LEN)
    self.assertIn("error=invalid_client", formatted)
    self.assertTrue(formatted.endswith("..."))

  def test_format_http_error_strips_embedded_secret(self):
    redactor.register_secret("topsecret-value-123")
    resp = FakeResponse(
        '{"error": {"code": "AccessDenied", "message": "Bad secret topsecret-value-123"}}'
    )
    formatted = redactor.format_http_error(resp)
    self.assertNotIn("topsecret-value-123", formatted)
    self.assertIn("<SECRET>", formatted)
    self.assertIn("code=AccessDenied", formatted)


if __name__ == "__main__":
  unittest.main()
