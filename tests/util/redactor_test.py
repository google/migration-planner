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
import time
import unittest
from unittest import mock

import requests

from tests.util import entra_fakes
from util import redactor
from util.auth_manager import TokenManager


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

  def test_register_secret_skips_token_shaped_values_and_keeps_them_masked(self):
    redactor.register_secret("client-secret-value-1")
    self.assertEqual(redactor.sanitize_secrets("s=client-secret-value-1"), "s=<SECRET>")
    compiled = redactor._DEFAULT_REDACTOR._secrets_pattern
    self.assertIsNotNone(compiled)

    tokens = [
        f"eyJ0eXAiOiJKV1QifQ.eyJzdWIiOiJ1c2VyLXtpfSJ9{i:04d}.c2lnbmF0dXJl{i:04d}"
        for i in range(1000)
    ]
    with mock.patch("util.redactor.re.compile", wraps=redactor.re.compile) as mock_compile:
      for token in tokens:
        redactor.register_secret(token)
      line = redactor.sanitize_secrets(
          f"refreshed token={tokens[0]} then {tokens[-1]}; s=client-secret-value-1"
      )
      self.assertEqual(mock_compile.call_count, 0)

    self.assertEqual(line, "refreshed token=<SECRET> then <SECRET>; s=<SECRET>")
    self.assertFalse(redactor._DEFAULT_REDACTOR._secrets_dirty)
    self.assertIs(redactor._DEFAULT_REDACTOR._secrets_pattern, compiled)
    self.assertEqual(
        redactor._DEFAULT_REDACTOR._secrets,
        {"client-secret-value-1"},
    )

  def test_unregistered_tokens_are_masked_in_full(self):
    samples = [
        "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiIxMjM0NSJ9.signaturePart99",
        "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiIxMjM0NSJ9.signature-ends-with-dash-",
        "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiIxMjM0NSJ9.signature_ends_with_underscore_",
    ]
    for token in samples:
      with self.subTest(token=token):
        self.assertEqual(
            redactor.sanitize_secrets(f"token {token} done"), "token <SECRET> done"
        )
        self.assertEqual(redactor.sanitize_secrets(f"'{token}'"), "'<SECRET>'")

  def test_register_secret_still_registers_non_token_values(self):
    for value in ["passphrase.with.two.dots", "eyJ-not-a-token", "p@ss/w0rd+1"]:
      redactor.register_secret(value)
    sanitized = redactor.sanitize_secrets(
        "a=passphrase.with.two.dots b=eyJ-not-a-token c=p@ss/w0rd+1 d=p%40ss%2Fw0rd%2B1"
    )
    self.assertEqual(sanitized, "a=<SECRET> b=<SECRET> c=<SECRET> d=<SECRET>")

  def test_sanitize_secrets_masks_bearer_jwt_and_preserves_home_dir(self):
    jwt_token = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiIxMjM0NSJ9.signaturePart99"
    home = os.path.expanduser("~")
    text = f"Authorization: Bearer abc123.def_456 jwt={jwt_token} path={home}/work/file.py"
    sanitized = redactor.sanitize_secrets(text)
    self.assertNotIn("abc123.def_456", sanitized)
    self.assertNotIn("signaturePart99", sanitized)
    self.assertIn("Bearer <SECRET>", sanitized)
    self.assertIn("jwt=<SECRET>", sanitized)
    if len(home) > 1:
      self.assertIn(f"{home}/work/file.py", sanitized)

  def test_sanitize_pii_masks_home_dir(self):
    home = os.path.expanduser("~")
    if len(home) <= 1:
      self.skipTest("Home directory is single-character root")
    sanitized = redactor.sanitize_pii(f"Exported to {home}/Downloads/report.csv")
    self.assertNotIn(home, sanitized)
    self.assertEqual(sanitized, "Exported to <HOME>/Downloads/report.csv")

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

  def test_sanitize_pii_masks_whole_address_on_registered_tenant_domain(self):
    redactor.register_context(sites=["https://contoso.sharepoint.com"])
    sanitized = redactor.sanitize_pii(
        "user john.doe@contoso.onmicrosoft.com guest"
        " jane_example.com#EXT#@contoso.onmicrosoft.com path"
        " /users/john.doe%40contoso.onmicrosoft.com/drive"
    )
    self.assertEqual(sanitized, "user <USER> guest <USER> path /users/<USER>/drive")

  def test_mask_home_ignores_case_only_when_requested(self):
    home = "C:\\Users\\JDoe"
    text = "a=C:\\Users\\JDoe\\x.log b=c:\\users\\jdoe\\y.log"
    self.assertEqual(
        redactor._mask_home(text, home, ignore_case=True),
        "a=<HOME>\\x.log b=<HOME>\\y.log",
    )
    self.assertEqual(
        redactor._mask_home(text, home, ignore_case=False),
        "a=<HOME>\\x.log b=c:\\users\\jdoe\\y.log",
    )
    self.assertEqual(redactor._mask_home("/x", "/", ignore_case=True), "/x")

  def test_sanitize_pii_masks_home_dir_case_insensitively_on_windows(self):
    with (
        mock.patch("util.redactor.os.path.expanduser", return_value="C:\\Users\\JDoe"),
        mock.patch("util.redactor.os.name", "nt"),
    ):
      self.assertEqual(
          redactor.sanitize_pii("log at c:\\users\\jdoe\\AppData\\run.log"),
          "log at <HOME>\\AppData\\run.log",
      )

  def test_host_pattern_masks_hosts_and_stays_fast_on_long_hyphenated_text(self):
    self.assertEqual(
        redactor.sanitize_pii(
            "https://contoso-my.sharepoint.com/x and fabrikam.onmicrosoft.com"
            " and my-long-name-admin.sharepoint.com"
        ),
        "https://<TENANT>/x and <TENANT> and <TENANT>",
    )
    long_run = "a-" * 20000
    started = time.perf_counter()
    self.assertEqual(redactor.sanitize_pii(long_run), long_run)
    self.assertEqual(
        redactor.sanitize_pii(long_run + "x.sharepoint.com"), "<TENANT>"
    )
    self.assertLess(time.perf_counter() - started, 2.0)

  def test_sanitize_pii_redacts_all_registered_client_ids(self):
    cid1 = "aaaaaaaa-1111-1111-1111-111111111111"
    cid2 = "bbbbbbbb-2222-2222-2222-222222222222"
    redactor.register_context(client_id=cid1)
    redactor.register_context(client_id=cid2)
    sanitized = redactor.sanitize_pii(f"first={cid1} second={cid2}")
    self.assertEqual(sanitized, "first=<CLIENT_ID> second=<CLIENT_ID>")

  def test_sanitize_pii_preserves_common_words_matching_bare_tenant_name(self):
    redactor.register_context(users=["alice@data.onmicrosoft.com"])
    sanitized = redactor.sanitize_pii("Loading data from data.onmicrosoft.com")
    self.assertEqual(sanitized, "Loading data from <TENANT>")

  def test_sanitize_pii_caches_compiled_context_across_calls(self):
    redactor.register_context(
        tenant_id="11111111-2222-3333-4444-555555555555",
        users=["alice@contoso.onmicrosoft.com"],
    )
    with mock.patch("util.redactor.build", wraps=redactor.build) as mock_build:
      self.assertEqual(
          redactor.sanitize_pii("alice@contoso.onmicrosoft.com line 1"),
          "<USER> line 1",
      )
      self.assertEqual(
          redactor.sanitize_pii("alice@contoso.onmicrosoft.com line 2"),
          "<USER> line 2",
      )
      self.assertEqual(mock_build.call_count, 1)

  def test_cache_invalidates_when_new_secrets_and_context_registered_mid_run(self):
    cid1 = "aaaaaaaa-1111-1111-1111-111111111111"
    cid2 = "bbbbbbbb-2222-2222-2222-222222222222"
    redactor.register_secret("initial-secret-111")
    redactor.register_context(
        tenant_id="11111111-2222-3333-4444-555555555555",
        client_id=cid1,
        users=["alice@contoso.onmicrosoft.com"],
    )
    with mock.patch("util.redactor.build", wraps=redactor.build) as mock_build:
      self.assertEqual(redactor.sanitize_secrets("s=initial-secret-111"), "s=<SECRET>")
      self.assertEqual(
          redactor.sanitize_pii(f"c={cid1} u=alice@contoso.onmicrosoft.com"),
          "c=<CLIENT_ID> u=<USER>",
      )
      self.assertEqual(mock_build.call_count, 1)

      # Register a newly refreshed token, second client ID, and newly resolved user.
      redactor.register_secret("refreshed-token-222")
      redactor.register_context(
          client_id=cid2,
          users=["bob@contoso.onmicrosoft.com"],
      )
      self.assertEqual(
          redactor.sanitize_secrets("s=initial-secret-111 next=refreshed-token-222"),
          "s=<SECRET> next=<SECRET>",
      )
      self.assertEqual(
          redactor.sanitize_pii(f"c={cid2} u=bob@contoso.onmicrosoft.com s=refreshed-token-222"),
          "c=<CLIENT_ID> u=<USER> s=<SECRET>",
      )
      self.assertEqual(mock_build.call_count, 2)

  def test_format_http_error_extracts_structured_fields_and_preserves_correlation_id(self):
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
    self.assertIn("correlation_id=corr-999", formatted)
    self.assertTrue(formatted.endswith("..."))

  def test_format_http_error_preserves_request_id_on_long_graph_message(self):
    payload = {
        "error": {
            "code": "TooManyRequests",
            "message": "throttled " + ("y" * 500),
            "innerError": {"request-id": "req-777"},
        }
    }
    resp = FakeResponse(json.dumps(payload), payload=payload)
    formatted = redactor.format_http_error(resp)
    self.assertLessEqual(len(formatted), redactor.DEFAULT_HTTP_ERROR_MAX_LEN)
    self.assertIn("code=TooManyRequests", formatted)
    self.assertIn("request_id=req-777", formatted)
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

  def test_format_batch_item_summary_reports_code_message_and_request_id(self):
    item = {
        "id": "7",
        "status": 503,
        "headers": {"Retry-After": "5"},
        "body": {
            "error": {
                "code": "serviceNotAvailable",
                "message": "Service is temporarily unavailable.",
                "innerError": {"request-id": "req-321"},
            }
        },
    }
    summary = redactor.format_batch_item_summary(item)
    self.assertEqual(
        summary,
        "id=7; status=503; code=serviceNotAvailable; request_id=req-321; "
        "message=Service is temporarily unavailable.",
    )

  def test_format_batch_item_summary_omits_payload_for_any_body_shape(self):
    marker = "payload-marker-value"
    bodies = [
        {"value": [{"displayName": marker}], "@odata.nextLink": marker},
        marker,
        [marker],
        marker.encode("utf-8"),
        None,
        42,
    ]
    for body in bodies:
      with self.subTest(body_type=type(body).__name__):
        summary = redactor.format_batch_item_summary(
            {"id": "3", "status": 500, "body": body}
        )
        self.assertEqual(summary, "id=3; status=500")
    self.assertEqual(
        redactor.format_batch_item_summary({"id": "3", "status": 204}),
        "id=3; status=204",
    )

  def test_format_batch_item_summary_masks_credentials_and_bounds_length(self):
    redactor.register_secret("topsecret-value-123")
    jwt_like = "eyJhbGciOiJSUzI1NiJ9.eyJyb2xlcyI6W119.c2lnbmF0dXJl"
    item = {
        "id": "9",
        "status": 401,
        "body": {
            "error": {
                "code": "InvalidAuthenticationToken",
                "message": (
                    f"Presented topsecret-value-123 Bearer {jwt_like} "
                    + ("z" * 600)
                ),
            }
        },
    }
    summary = redactor.format_batch_item_summary(item)
    self.assertLessEqual(len(summary), redactor.DEFAULT_HTTP_ERROR_MAX_LEN)
    self.assertIn("code=InvalidAuthenticationToken", summary)
    self.assertNotIn("topsecret-value-123", summary)
    self.assertNotIn(jwt_like, summary)
    self.assertIn("<SECRET>", summary)

  def test_format_batch_item_summary_accepts_non_mapping_items(self):
    for item in (None, "text", ["list"], 5):
      with self.subTest(item_type=type(item).__name__):
        self.assertEqual(redactor.format_batch_item_summary(item), "")

  def test_auth_manager_logs_network_error_cause_when_response_is_none(self):
    logged = []
    tm = TokenManager("tenant-1", ["client-1"], ["super-secret-val"], 1, 0, 1)
    entra_fakes.answer_metadata_requests(tm)
    with mock.patch.object(
        tm.token_session,
        "post",
        side_effect=requests.exceptions.ConnectionError(
            "DNS lookup failed super-secret-val"
        ),
    ):
      with self.assertRaises(ConnectionError) as ctx:
        tm.authenticate_all(current_logger=logged.append)

    self.assertIn("ConnectionError: DNS lookup failed <SECRET>", str(ctx.exception))
    self.assertNotIn("super-secret-val", str(ctx.exception))
    self.assertTrue(any("ConnectionError: DNS lookup failed <SECRET>" in m for m in logged))


if __name__ == "__main__":
  unittest.main()
