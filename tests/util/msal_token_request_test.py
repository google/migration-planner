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

"""Unit tests for token requests made through MSAL by the token managers."""

import io
import logging
import os
import time
import unittest
from unittest import mock

import requests

from core import cert_auth
from tests.files.cert_auth_test import CertAuthTestBase
from tests.util import entra_fakes
from ui.files_shallow import shallow_ui_helpers
from util import auth_manager
from util import constants
from util import redactor
from util import security_validators
from util.files_shallow import cert_token_manager

TENANT_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
CLIENT_ID = "11111111-2222-3333-4444-555555555555"
OTHER_CLIENT_ID = "66666666-7777-8888-9999-000000000000"
CLIENT_SECRET = "unit-test-client-secret"
SHAREPOINT_DOMAIN = "contoso.sharepoint.com"
TOKEN_URL = constants.TOKEN_URL_TEMPLATE.format(TENANT_ID)
METADATA_URL = (
    constants.AUTHORITY_URL_TEMPLATE.format(TENANT_ID)
    + "/v2.0/.well-known/openid-configuration"
)


class _ScriptedEntra:
  """Answers metadata and token requests from a script and records them."""

  def __init__(self, token_answers=()) -> None:
    self.token_answers = list(token_answers)
    self.metadata_answers = []
    self.token_requests = []
    self.metadata_requests = []

  def install(self, manager) -> "_ScriptedEntra":
    manager.token_session.get = self.get
    manager.token_session.post = self.post
    return self

  @staticmethod
  def _deliver(answer):
    if isinstance(answer, Exception):
      raise answer
    return answer

  def get(self, url, headers=None, **kwargs):
    del headers
    self.metadata_requests.append({"url": url, **kwargs})
    if self.metadata_answers:
      return self._deliver(self.metadata_answers.pop(0))
    return entra_fakes.openid_configuration_response(TENANT_ID)

  def post(self, url, headers=None, data=None, **kwargs):
    self.token_requests.append(
        {"url": url, "headers": dict(headers or {}), "data": dict(data), **kwargs}
    )
    return self._deliver(self.token_answers.pop(0))


def _graph_manager(client_ids=(CLIENT_ID,)) -> auth_manager.TokenManager:
  return auth_manager.TokenManager(
      tenant_id=TENANT_ID,
      client_ids=list(client_ids),
      client_secrets=[CLIENT_SECRET] * len(client_ids),
      concurrency=1,
      retries=1,
      backoff=1,
  )


class GraphTokenRequestTest(unittest.TestCase):

  def setUp(self):
    super().setUp()
    redactor.clear_registered()
    self.addCleanup(redactor.clear_registered)
    self.manager = _graph_manager()
    self.addCleanup(self.manager.close)
    self.logs: list[str] = []

  def test_sign_in_sends_one_metadata_and_one_token_request(self):
    entra = _ScriptedEntra([entra_fakes.token_response("token-1")]).install(
        self.manager
    )

    self.manager.authenticate_all(self.logs.append)

    self.assertEqual([r["url"] for r in entra.metadata_requests], [METADATA_URL])
    self.assertEqual(len(entra.token_requests), 1)
    request = entra.token_requests[0]
    self.assertEqual(request["url"], TOKEN_URL)
    self.assertEqual(request["data"]["client_id"], CLIENT_ID)
    self.assertEqual(request["data"]["client_secret"], CLIENT_SECRET)
    self.assertEqual(request["data"]["grant_type"], "client_credentials")
    self.assertEqual(request["data"]["scope"], constants.GRAPH_DEFAULT_SCOPE)
    self.assertNotIn("Authorization", request["headers"])
    self.assertEqual(request["timeout"], (10, 30))
    self.assertFalse(request["allow_redirects"])
    self.assertEqual(entra.metadata_requests[0]["timeout"], (10, 30))
    self.assertFalse(entra.metadata_requests[0]["allow_redirects"])
    self.assertNotIn("http://", self.manager.session.adapters)
    self.assertEqual(self.manager.tokens[0]["token"], "token-1")
    self.assertEqual(self.manager.tokens[0]["client_id"], CLIENT_ID)
    self.assertIsNone(self.manager._msal_http_client.last_response())  # pylint: disable=protected-access
    app = self.manager._msal_applications[CLIENT_ID]  # pylint: disable=protected-access
    self.assertEqual(
        list(app.token_cache.search(app.token_cache.CredentialType.ACCESS_TOKEN)),
        [],
    )

  def test_expiry_is_taken_from_the_token_response(self):
    _ScriptedEntra(
        [entra_fakes.token_response("token-1", expires_in=7200)]
    ).install(self.manager)
    before = time.time()

    self.manager.authenticate_all()

    expires_at = self.manager.tokens[0]["expires_at"]
    self.assertGreaterEqual(expires_at, before + 7200 - 900)
    self.assertLessEqual(expires_at, time.time() + 7200 - 900)

  def test_each_application_gets_its_own_metadata_and_token_request(self):
    manager = _graph_manager((CLIENT_ID, OTHER_CLIENT_ID))
    self.addCleanup(manager.close)
    entra = _ScriptedEntra([
        entra_fakes.token_response("token-1"),
        entra_fakes.token_response("token-2"),
    ]).install(manager)

    manager.authenticate_all()

    self.assertEqual(
        [r["data"]["client_id"] for r in entra.token_requests],
        [CLIENT_ID, OTHER_CLIENT_ID],
    )
    self.assertEqual(len(entra.metadata_requests), 2)
    self.assertEqual([t["token"] for t in manager.tokens], ["token-1", "token-2"])

  def test_every_renewal_asks_for_a_new_token(self):
    entra = _ScriptedEntra([
        entra_fakes.token_response("token-1"),
        entra_fakes.token_response("token-2"),
        entra_fakes.token_response("token-3"),
    ]).install(self.manager)
    self.manager.authenticate_all()
    slot = self.manager.tokens[0]

    first = self.manager.refresh_token_data(slot)
    second = self.manager.refresh_token_data(slot)

    self.assertTrue(first)
    self.assertTrue(second)
    self.assertEqual(slot["token"], "token-3")
    self.assertEqual(len(entra.token_requests), 3)
    self.assertEqual(len(entra.metadata_requests), 1)

  def test_error_answer_is_reported_with_its_response(self):
    entra = _ScriptedEntra([
        entra_fakes.error_response(
            401,
            "invalid_client",
            f"AADSTS7000215: client_secret={CLIENT_SECRET} was not accepted.",
        )
    ]).install(self.manager)

    with self.assertRaises(ConnectionError) as raised:
      self.manager.authenticate_all(self.logs.append)

    cause = raised.exception.__cause__
    self.assertIsInstance(cause, requests.exceptions.HTTPError)
    self.assertEqual(cause.response.status_code, 401)
    self.assertIn("Authentication failed. Verify credentials.", str(raised.exception))
    self.assertIn("AADSTS7000215", str(raised.exception))
    self.assertNotIn(CLIENT_SECRET, str(raised.exception))
    self.assertTrue(any("Auth failed for app" in line for line in self.logs))
    for line in self.logs:
      self.assertNotIn(CLIENT_SECRET, line)
    self.assertEqual(self.manager.tokens, [])
    self.assertEqual(len(entra.token_requests), 1)

  def test_request_after_an_http_401_answer_reaches_the_token_endpoint(self):
    entra = _ScriptedEntra([
        entra_fakes.error_response(401, "invalid_client", "AADSTS7000215"),
        entra_fakes.token_response("token-1"),
    ]).install(self.manager)
    with self.assertRaises(ConnectionError):
      self.manager.authenticate_all()

    self.manager.authenticate_all()

    self.assertEqual(len(entra.token_requests), 2)
    self.assertEqual(len(entra.metadata_requests), 1)
    self.assertEqual(self.manager.tokens[0]["token"], "token-1")

  def test_request_after_an_http_400_answer_reaches_the_token_endpoint(self):
    entra = _ScriptedEntra([
        entra_fakes.error_response(400, "unauthorized_client", "AADSTS700016"),
        entra_fakes.token_response("token-1"),
    ]).install(self.manager)
    with self.assertRaises(ConnectionError) as raised:
      self.manager.authenticate_all()

    self.manager.authenticate_all()

    self.assertEqual(raised.exception.__cause__.response.status_code, 400)
    self.assertEqual(len(entra.token_requests), 2)
    self.assertEqual(len(entra.metadata_requests), 2)
    self.assertEqual(self.manager.tokens[0]["token"], "token-1")

  def test_throttled_answer_is_repeated_without_a_new_request(self):
    entra = _ScriptedEntra([
        entra_fakes.error_response(
            429, "throttled", "AADSTS50196", {"Retry-After": "30"}
        ),
        entra_fakes.token_response("token-1"),
    ]).install(self.manager)
    with self.assertRaises(ConnectionError) as first:
      self.manager.authenticate_all()

    with self.assertRaises(ConnectionError) as second:
      self.manager.authenticate_all()

    first_response = first.exception.__cause__.response
    second_response = second.exception.__cause__.response
    self.assertEqual(first_response.status_code, 429)
    self.assertIs(second_response, first_response)
    self.assertIsNone(second_response.request)
    self.assertEqual(second_response.headers["Retry-After"], "30")
    self.assertEqual(len(entra.token_requests), 1)

  def test_throttled_sign_in_is_reported_with_its_retry_period(self):
    _ScriptedEntra([
        entra_fakes.error_response(
            429, "throttled", "AADSTS50196", {"Retry-After": "30"}
        )
    ]).install(self.manager)

    with self.assertRaises(shallow_ui_helpers.ThrottledError) as raised:
      shallow_ui_helpers._call_raising_throttling(  # pylint: disable=protected-access
          self.manager.authenticate_all, "sign-in"
      )

    self.assertEqual(raised.exception.status_code, 429)
    self.assertEqual(raised.exception.retry_after_seconds, 30)

  def test_server_error_answer_is_reported_with_its_response(self):
    entra = _ScriptedEntra([
        entra_fakes.FakeResponse(503, "Service unavailable", {"Retry-After": "7"})
    ]).install(self.manager)

    with self.assertRaises(ConnectionError) as raised:
      self.manager.authenticate_all()

    cause = raised.exception.__cause__
    self.assertIsInstance(cause, requests.exceptions.HTTPError)
    self.assertEqual(cause.response.status_code, 503)
    self.assertEqual(cause.response.headers["Retry-After"], "7")
    self.assertEqual(len(entra.token_requests), 1)

  def test_metadata_error_answer_is_reported_with_its_response(self):
    entra = _ScriptedEntra().install(self.manager)
    entra.metadata_answers.append(
        entra_fakes.error_response(
            400, "invalid_tenant", "AADSTS90002: Tenant was not found."
        )
    )

    with self.assertRaises(ConnectionError) as raised:
      self.manager.authenticate_all(self.logs.append)

    cause = raised.exception.__cause__
    self.assertIsInstance(cause, requests.exceptions.HTTPError)
    self.assertEqual(cause.response.status_code, 400)
    self.assertIn("AADSTS90002", str(raised.exception))
    self.assertEqual(entra.token_requests, [])

  def test_network_error_on_metadata_request_keeps_its_cause(self):
    entra = _ScriptedEntra().install(self.manager)
    entra.metadata_answers.append(
        requests.exceptions.ConnectionError(
            f"name lookup did not complete client_secret={CLIENT_SECRET}"
        )
    )

    with self.assertRaises(ConnectionError) as raised:
      self.manager.authenticate_all(self.logs.append)

    self.assertIsInstance(
        raised.exception.__cause__, requests.exceptions.ConnectionError
    )
    self.assertIn(
        "ConnectionError: name lookup did not complete", str(raised.exception)
    )
    self.assertNotIn(CLIENT_SECRET, str(raised.exception))
    self.assertEqual(entra.token_requests, [])

  def test_non_json_answers_write_nothing_to_stderr_or_root_logger(self):
    sample_jwt = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ0ZXN0In0.sample-token-sig"
    cases = [
        (
            "truncated-200",
            entra_fakes.FakeResponse(
                200, '{"token_type":"Bearer","access_token":"' + sample_jwt
            ),
            None,
        ),
        (
            "html-403",
            entra_fakes.FakeResponse(
                403, f"<html>denied client_secret={CLIENT_SECRET}</html>"
            ),
            403,
        ),
    ]
    for label, response, expected_status in cases:
      with self.subTest(case=label):
        manager = _graph_manager()
        self.addCleanup(manager.close)
        _ScriptedEntra([response]).install(manager)
        stderr_buf = io.StringIO()
        root_records: list[logging.LogRecord] = []

        class _CaptureHandler(logging.Handler):

          def emit(self, record):
            root_records.append(record)

        root_logger = logging.getLogger()
        capture = _CaptureHandler()
        root_logger.addHandler(capture)
        try:
          with mock.patch("sys.stderr", stderr_buf):
            with self.assertRaises(ConnectionError) as raised:
              manager.authenticate_all()
        finally:
          root_logger.removeHandler(capture)

        self.assertEqual(stderr_buf.getvalue(), "")
        msal_records = [
            rec for rec in root_records if rec.name.startswith("msal")
        ]
        self.assertEqual(msal_records, [])
        cause = raised.exception.__cause__
        self.assertIsInstance(cause, requests.exceptions.HTTPError)
        if expected_status is None:
          self.assertIsNone(cause.response)
        else:
          self.assertEqual(cause.response.status_code, expected_status)
          self.assertNotIn(CLIENT_SECRET, str(raised.exception))

  def test_region_environment_variables_do_not_change_authority_or_call_imds(
      self,
  ):
    entra = _ScriptedEntra([entra_fakes.token_response("token-1")]).install(
        self.manager
    )
    stderr_buf = io.StringIO()
    with mock.patch.dict(
        os.environ,
        {"MSAL_FORCE_REGION": "westus", "REGION_NAME": "westus"},
    ):
      with mock.patch("sys.stderr", stderr_buf):
        self.manager.authenticate_all()

    self.assertEqual([r["url"] for r in entra.metadata_requests], [METADATA_URL])
    self.assertEqual([r["url"] for r in entra.token_requests], [TOKEN_URL])
    self.assertEqual(stderr_buf.getvalue(), "")

  def test_metadata_with_foreign_token_endpoint_is_rejected_before_posting(self):
    entra = _ScriptedEntra([entra_fakes.token_response("token-1")]).install(
        self.manager
    )
    authority = constants.AUTHORITY_URL_TEMPLATE.format(TENANT_ID)
    entra.metadata_answers.append(
        entra_fakes.FakeResponse(
            200,
            {
                "authorization_endpoint": f"{authority}/oauth2/v2.0/authorize",
                "token_endpoint": "https://other.example/token",
                "issuer": f"{authority}/v2.0",
            },
        )
    )

    with self.assertRaises(ConnectionError):
      self.manager.authenticate_all()

    self.assertEqual(entra.token_requests, [])
    self.assertEqual(self.manager._msal_applications, {})  # pylint: disable=protected-access

  def test_metadata_missing_required_fields_raises_connection_error(self):
    entra = _ScriptedEntra().install(self.manager)
    entra.metadata_answers.append(
        entra_fakes.FakeResponse(200, {"issuer": "partial"})
    )

    with self.assertRaises(ConnectionError) as raised:
      self.manager.authenticate_all()

    self.assertIsInstance(
        raised.exception.__cause__, requests.exceptions.HTTPError
    )
    self.assertIsNone(raised.exception.__cause__.response)
    self.assertEqual(entra.token_requests, [])

  def test_redirect_on_metadata_or_token_request_is_not_followed(self):
    for stage in ("metadata", "token"):
      with self.subTest(stage=stage):
        manager = _graph_manager()
        self.addCleanup(manager.close)
        redirect = entra_fakes.FakeResponse(
            302, "", {"Location": "https://other.example/redirect"}
        )
        if stage == "metadata":
          entra = _ScriptedEntra().install(manager)
          entra.metadata_answers.append(redirect)
        else:
          entra = _ScriptedEntra([redirect]).install(manager)

        with self.assertRaises(ConnectionError) as raised:
          manager.authenticate_all()

        self.assertIsInstance(
            raised.exception.__cause__, requests.exceptions.HTTPError
        )
        self.assertEqual(raised.exception.__cause__.response.status_code, 302)
        if stage == "metadata":
          self.assertEqual(entra.token_requests, [])

  def test_invalid_tenant_identifier_is_rejected_before_any_request(self):
    for bad_tenant in ("", "tenant/extra", "tenant?a=1", "adfs", "dstsv2", ".."):
      with self.subTest(tenant_id=bad_tenant):
        manager = auth_manager.TokenManager(
            tenant_id=bad_tenant,
            client_ids=[CLIENT_ID],
            client_secrets=[CLIENT_SECRET],
            concurrency=1,
            retries=1,
            backoff=1,
        )
        self.addCleanup(manager.close)
        entra = _ScriptedEntra().install(manager)

        with self.assertRaises(ConnectionError) as raised:
          manager.authenticate_all()

        self.assertIsNone(raised.exception.__cause__.response)
        self.assertEqual(entra.metadata_requests, [])
        self.assertEqual(entra.token_requests, [])

  def test_earlier_http_400_is_not_attached_to_a_later_local_validation_error(
      self,
  ):
    _ScriptedEntra([
        entra_fakes.error_response(400, "unauthorized_client", "AADSTS700016")
    ]).install(self.manager)
    with self.assertRaises(ConnectionError) as first:
      self.manager.authenticate_all()
    self.assertEqual(first.exception.__cause__.response.status_code, 400)

    self.manager.tenant_id = ""
    with self.assertRaises(ConnectionError) as second:
      self.manager.authenticate_all()

    self.assertIsNone(second.exception.__cause__.response)

  def test_renewal_with_error_answer_keeps_the_slot(self):
    entra = _ScriptedEntra([
        entra_fakes.token_response("token-1"),
        entra_fakes.error_response(
            401, "invalid_client", f"AADSTS7000215 {CLIENT_SECRET}"
        ),
    ]).install(self.manager)
    self.manager.authenticate_all()
    slot = self.manager.tokens[0]
    expiry = slot["expires_at"]

    renewed = self.manager.refresh_token_data(slot, self.logs.append)

    self.assertFalse(renewed)
    self.assertEqual(slot["token"], "token-1")
    self.assertEqual(slot["expires_at"], expiry)
    self.assertEqual(len(entra.token_requests), 2)
    self.assertTrue(
        any("Token refresh did not complete" in line for line in self.logs)
    )
    for line in self.logs:
      self.assertNotIn(CLIENT_SECRET, line)

  def test_close_drops_msal_applications(self):
    _ScriptedEntra([entra_fakes.token_response("token-1")]).install(self.manager)
    self.manager.authenticate_all()
    self.assertEqual(list(self.manager._msal_applications), [CLIENT_ID])  # pylint: disable=protected-access

    self.manager.close()

    self.assertEqual(self.manager._msal_applications, {})  # pylint: disable=protected-access
    self.assertEqual(self.manager._last_error_responses, {})  # pylint: disable=protected-access
    self.assertIsNone(self.manager._msal_http_client.last_response())  # pylint: disable=protected-access


class TokenSessionTest(unittest.TestCase):
  """Token and metadata requests use their own session and retry policy."""

  def _manager(self, retries: int) -> auth_manager.TokenManager:
    manager = auth_manager.TokenManager(
        tenant_id=TENANT_ID,
        client_ids=[CLIENT_ID],
        client_secrets=[CLIENT_SECRET],
        concurrency=1,
        retries=retries,
        backoff=2,
    )
    self.addCleanup(manager.close)
    return manager

  @staticmethod
  def _retry_policy(session: requests.Session):
    return session.get_adapter(TOKEN_URL).max_retries

  def test_token_session_retries_a_few_times_without_waiting_for_retry_after(
      self,
  ):
    manager = self._manager(retries=30)

    retry = self._retry_policy(manager.token_session)

    self.assertEqual(
        (
            retry.total,
            retry.backoff_factor,
            sorted(retry.status_forcelist),
            sorted(retry.allowed_methods),
            retry.respect_retry_after_header,
            retry.raise_on_status,
        ),
        (2, 0.5, [500, 502, 504], ["GET", "POST"], False, False),
    )
    self.assertNotIn("http://", manager.token_session.adapters)

  def test_token_session_applies_the_data_session_host_allowlist(self):
    manager = self._manager(retries=1)

    with self.assertRaises(security_validators.DisallowedHostError):
      manager.token_session.get("https://token.example.com/oauth2/token")

    self.assertIsInstance(
        manager.token_session, security_validators.AllowlistedSession
    )
    self.assertIsInstance(
        manager.token_session.get_adapter(TOKEN_URL),
        security_validators.AllowlistedHTTPAdapter,
    )
    self.assertIs(
        manager.token_session.cloud_host_policy,
        manager.session.cloud_host_policy,
    )

  def test_token_session_never_retries_more_than_configured(self):
    for retries, expected in ((0, 0), (1, 1), (5, 2)):
      with self.subTest(retries=retries):
        manager = self._manager(retries=retries)

        retry = self._retry_policy(manager.token_session)

        self.assertEqual(retry.total, expected)

  def test_data_session_keeps_the_configured_retries(self):
    manager = self._manager(retries=30)

    retry = self._retry_policy(manager.session)

    self.assertEqual(retry.total, 30)
    self.assertIsNot(manager.session, manager.token_session)

  def test_sign_in_sends_no_request_through_the_data_session(self):
    manager = self._manager(retries=1)
    _ScriptedEntra([entra_fakes.token_response("token-1")]).install(manager)
    manager.session.get = mock.Mock()
    manager.session.post = mock.Mock()

    manager.authenticate_all()

    self.assertEqual(manager.tokens[0]["token"], "token-1")
    manager.session.get.assert_not_called()
    manager.session.post.assert_not_called()

  def test_close_closes_both_sessions(self):
    manager = self._manager(retries=1)

    with mock.patch.object(manager.session, "close") as close_data, \
        mock.patch.object(manager.token_session, "close") as close_token:
      manager.close()

    close_data.assert_called_once_with()
    close_token.assert_called_once_with()

  def test_certificate_token_session_keeps_retries_off(self):
    manager = cert_token_manager.CertTokenManager(
        tenant_id=TENANT_ID,
        client_ids=[CLIENT_ID],
        client_secrets=[CLIENT_SECRET],
        retries=5,
    )
    self.addCleanup(manager.close)

    retry = self._retry_policy(manager.token_session)

    self.assertEqual(retry.total, 0)


class SessionHttpClientTest(unittest.TestCase):

  def test_requests_use_the_current_session_and_keep_caller_timeout(self):
    sessions = [mock.Mock(), mock.Mock()]
    client = auth_manager._SessionHttpClient(  # pylint: disable=protected-access
        lambda: sessions[-1], allowed_host="example.test"
    )

    client.get("https://example.test/metadata", params={"a": "b"}, timeout=5)
    sessions.append(mock.Mock())
    client.post("https://example.test/token", data={"k": "v"}, timeout=None)

    sessions[1].get.assert_called_once_with(
        "https://example.test/metadata",
        headers=None,
        timeout=5,
        allow_redirects=False,
        params={"a": "b"},
    )
    sessions[2].post.assert_called_once_with(
        "https://example.test/token",
        headers=None,
        data={"k": "v"},
        timeout=(10, 30),
        allow_redirects=False,
    )
    self.assertIs(client.last_response(), sessions[2].post.return_value)

  def test_disallowed_urls_and_disabled_verification_are_rejected(self):
    session = mock.Mock()
    client = auth_manager._SessionHttpClient(  # pylint: disable=protected-access
        lambda: session, allowed_host="example.test"
    )
    bad_urls = (
        "http://example.test/token",
        "https://other.example/token",
        "https://example.test.other.example/token",
        "https://example.test:8443/token",
        "https://user@example.test/token",
        "https://example.test/",
    )
    for url in bad_urls:
      with self.subTest(url=url):
        with self.assertRaises(ValueError):
          client.get(url)
    with self.assertRaises(ValueError):
      client.get("https://example.test/metadata", verify=False)
    session.get.assert_not_called()

  def test_last_response_is_kept_until_forgotten(self):
    session = mock.Mock()
    client = auth_manager._SessionHttpClient(  # pylint: disable=protected-access
        lambda: session, allowed_host="example.test"
    )
    self.assertIsNone(client.last_response())
    client.get("https://example.test/metadata")

    kept = client.last_response()
    client.forget_response()

    self.assertIs(kept, session.get.return_value)
    self.assertIsNone(client.last_response())
    client.close()
    session.close.assert_not_called()


class CertificateTokenRequestTest(CertAuthTestBase):

  def setUp(self):
    super().setUp()
    self.use_keyring()
    self.tenant = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    self.client = "11111111-2222-3333-4444-555555555555"
    cert_auth.generate_certificate(self.tenant, self.client)
    self.manager = cert_token_manager.CertTokenManager(
        self.tenant, [self.client], [CLIENT_SECRET], concurrency=1
    )
    self.addCleanup(self.manager.close)
    self.logs: list[str] = []

  def test_tokens_for_two_domains_share_one_metadata_request(self):
    entra = _ScriptedEntra([
        entra_fakes.token_response("sharepoint-token-1"),
        entra_fakes.token_response("sharepoint-token-2"),
    ]).install(self.manager)

    self.manager.ensure_domain_authenticated(SHAREPOINT_DOMAIN)
    self.manager.ensure_domain_authenticated("contoso-my.sharepoint.com")

    self.assertEqual(
        [r["data"]["scope"] for r in entra.token_requests],
        [
            f"https://{SHAREPOINT_DOMAIN}/.default",
            "https://contoso-my.sharepoint.com/.default",
        ],
    )
    self.assertEqual(len(entra.metadata_requests), 1)
    first = self.manager.get_valid_token_slot(SHAREPOINT_DOMAIN)
    second = self.manager.get_valid_token_slot("contoso-my.sharepoint.com")
    self.assertEqual(first["token"], "sharepoint-token-1")
    self.assertEqual(second["token"], "sharepoint-token-2")

  def test_renewal_asks_for_a_new_token(self):
    entra = _ScriptedEntra([
        entra_fakes.token_response("sharepoint-token-1"),
        entra_fakes.token_response("sharepoint-token-2"),
    ]).install(self.manager)
    self.manager.ensure_domain_authenticated(SHAREPOINT_DOMAIN)
    slot = self.manager.get_valid_token_slot(SHAREPOINT_DOMAIN)

    renewed = self.manager.refresh_token_data(
        slot, presented_token="sharepoint-token-1"
    )

    self.assertTrue(renewed)
    self.assertEqual(slot["token"], "sharepoint-token-2")
    self.assertEqual(len(entra.token_requests), 2)

  def test_error_answer_points_at_the_certificate_upload(self):
    _ScriptedEntra([
        entra_fakes.error_response(
            401, "invalid_client", "AADSTS700027: The certificate was not found."
        )
    ]).install(self.manager)

    with self.assertRaises(ConnectionError) as raised:
      self.manager.ensure_domain_authenticated(
          SHAREPOINT_DOMAIN, self.logs.append
      )

    message = str(raised.exception)
    self.assertIn("Certificate authentication failed", message)
    self.assertIn("AADSTS700027", message)
    self.assertIn("Ensure certificate.pem is uploaded", message)
    self.assertEqual(raised.exception.__cause__.response.status_code, 401)
    self.assertEqual(self.logs, [message])

  def test_throttled_answer_is_reported_as_throttling(self):
    _ScriptedEntra([
        entra_fakes.error_response(
            429, "throttled", "AADSTS50196", {"Retry-After": "12"}
        )
    ]).install(self.manager)

    with self.assertRaises(ConnectionError) as raised:
      self.manager.ensure_domain_authenticated(SHAREPOINT_DOMAIN)

    message = str(raised.exception)
    self.assertIn("Microsoft throttled the certificate token request", message)
    self.assertIn("HTTP 429", message)
    self.assertNotIn("certificate.pem", message)
    throttled = shallow_ui_helpers._throttling_from_exception(  # pylint: disable=protected-access
        raised.exception, "certificate token"
    )
    self.assertEqual(throttled.retry_after_seconds, 12)

  def test_throttled_domain_keeps_its_response_when_another_domain_runs(self):
    other_domain = "contoso-my.sharepoint.com"
    for second_domain_answer in (
        entra_fakes.token_response("onedrive-token"),
        entra_fakes.error_response(401, "invalid_client", "AADSTS700027"),
    ):
      with self.subTest(status=second_domain_answer.status_code):
        manager = cert_token_manager.CertTokenManager(
            self.tenant, [self.client], [CLIENT_SECRET], concurrency=1
        )
        self.addCleanup(manager.close)
        entra = _ScriptedEntra([
            entra_fakes.error_response(
                429, "throttled", "AADSTS50196", {"Retry-After": "30"}
            ),
            second_domain_answer,
        ]).install(manager)

        with self.assertRaises(ConnectionError):
          manager.ensure_domain_authenticated(SHAREPOINT_DOMAIN)

        if second_domain_answer.status_code == 200:
          manager.ensure_domain_authenticated(other_domain)
        else:
          with self.assertRaises(ConnectionError) as other_raised:
            manager.ensure_domain_authenticated(other_domain)
          self.assertEqual(other_raised.exception.__cause__.response.status_code, 401)

        with self.assertRaises(ConnectionError) as replayed:
          manager.ensure_domain_authenticated(SHAREPOINT_DOMAIN)

        self.assertEqual(len(entra.token_requests), 2)
        cause = replayed.exception.__cause__
        self.assertEqual(cause.response.status_code, 429)
        self.assertEqual(cause.response.headers["Retry-After"], "30")
        self.assertNotIn("certificate.pem", str(replayed.exception))
        throttled = shallow_ui_helpers._throttling_from_exception(  # pylint: disable=protected-access
            replayed.exception, "certificate token"
        )
        self.assertIsNotNone(throttled)
        self.assertEqual(throttled.retry_after_seconds, 30)

  def test_cached_server_error_keeps_its_response_on_repeat(self):
    entra = _ScriptedEntra([
        entra_fakes.FakeResponse(503, "Service unavailable", {"Retry-After": "9"})
    ]).install(self.manager)

    with self.assertRaises(ConnectionError) as first:
      self.manager.ensure_domain_authenticated(SHAREPOINT_DOMAIN)
    with self.assertRaises(ConnectionError) as second:
      self.manager.ensure_domain_authenticated(SHAREPOINT_DOMAIN)

    self.assertEqual(len(entra.token_requests), 1)
    self.assertEqual(first.exception.__cause__.response.status_code, 503)
    self.assertEqual(second.exception.__cause__.response.status_code, 503)
    self.assertEqual(
        second.exception.__cause__.response.headers["Retry-After"], "9"
    )

  def test_missing_certificate_is_reported_before_any_request(self):
    cert_auth.remove_local_certificate(self.tenant, self.client)
    entra = _ScriptedEntra().install(self.manager)

    with self.assertRaises(cert_auth.CertificateSetupRequired):
      self.manager.ensure_domain_authenticated(SHAREPOINT_DOMAIN)

    self.assertEqual(entra.metadata_requests, [])
    self.assertEqual(entra.token_requests, [])


if __name__ == "__main__":
  unittest.main()
