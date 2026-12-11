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

"""Unit tests for single-cloud host allowlist, URL validators, redirects, timeouts, and tid."""

import asyncio
import base64
import json
import sys
import types
import unittest
from unittest import mock

import aiohttp
import requests
from requests.adapters import HTTPAdapter

from chat import chat_service
from ui import files_ui
from ui.files_shallow import shallow_ui_helpers
from util import auth_manager
from util import scope_validator
from util import security_validators
from util.files_shallow import cert_token_manager
from util.files_shallow import sp_rest_connector


def _make_jwt(claims: dict) -> str:
  header = (
      base64.urlsafe_b64encode(json.dumps({"alg": "RS256"}).encode("utf-8"))
      .rstrip(b"=")
      .decode("ascii")
  )
  payload = (
      base64.urlsafe_b64encode(json.dumps(claims).encode("utf-8"))
      .rstrip(b"=")
      .decode("ascii")
  )
  return f"{header}.{payload}.signature"


def _make_response(
    status_code: int,
    url: str,
    headers: dict | None = None,
    body: bytes = b"{}",
) -> requests.Response:
  resp = requests.Response()
  resp.status_code = status_code
  resp.url = url
  resp._content = body  # pylint: disable=protected-access
  if headers:
    resp.headers.update(headers)
  return resp


HOSTILE_SHAREPOINT_URLS = (
    ("http_scheme", "http://contoso.sharepoint.com/sites/Finance"),
    ("evil_host", "https://evil.com/sites/Finance"),
    ("lookalike_suffix", "https://sharepoint.com.evil.com/sites/Finance"),
    ("lookalike_tenant_suffix", "https://contoso.sharepoint.com.evil.com/sites/Finance"),
    ("concatenated_suffix", "https://evilsharepoint.com/sites/Finance"),
    ("bare_suffix", "https://sharepoint.com/sites/Finance"),
    ("ipv4_metadata", "https://169.254.169.254/latest/meta-data"),
    ("ipv6_loopback", "https://[::1]/sites/Finance"),
    ("embedded_userinfo", "https://user:supersecretpass@contoso.sharepoint.com/sites/Finance"),
    ("non_443_port_8443", "https://contoso.sharepoint.com:8443/sites/Finance"),
    ("non_443_port_80", "https://contoso.sharepoint.com:80/sites/Finance"),
    ("empty_port", "https://contoso.sharepoint.com:/sites/Finance"),
    ("backslash_authority", "https://evil.com\\@contoso.sharepoint.com/sites/Finance"),
    ("trailing_dot", "https://contoso.sharepoint.com./sites/Finance"),
    ("crlf_injection", "https://contoso.sharepoint.com/sites/a\r\nX-Test: 1"),
)


class SecurityValidatorsTest(unittest.TestCase):

  def test_validate_sharepoint_url_accepts_valid_commercial_urls(self):
    valid_urls = (
        "https://contoso.sharepoint.com/sites/Finance",
        "https://contoso-my.sharepoint.com/personal/alice_contoso_com",
        "https://contoso.sharepoint.com:443/sites/Finance",
        "HTTPS://CONTOSO.SHAREPOINT.COM/sites/Legal/Bob's Docs",
    )
    for url in valid_urls:
      with self.subTest(url=url):
        self.assertEqual(
            security_validators.validate_sharepoint_url(url, cloud="commercial"),
            url.strip(),
        )

  def test_validate_sharepoint_url_rejects_hostile_urls(self):
    for name, url in HOSTILE_SHAREPOINT_URLS:
      with self.subTest(case=name, url=url):
        with self.assertRaises(ValueError) as ctx:
          security_validators.validate_sharepoint_url(url, cloud="commercial")
        self.assertNotIn("supersecretpass", str(ctx.exception))

  def test_single_cloud_isolation_commercial_vs_gcc_high(self):
    commercial_sp = "https://contoso.sharepoint.com/sites/Finance"
    gcc_high_sp = "https://contoso.sharepoint.us/sites/Finance"
    commercial_graph = "https://graph.microsoft.com/v1.0/users"
    gcc_high_graph = "https://graph.microsoft.us/v1.0/users"

    self.assertEqual(
        security_validators.validate_sharepoint_url(commercial_sp, cloud="commercial"),
        commercial_sp,
    )
    with self.assertRaises(ValueError):
      security_validators.validate_sharepoint_url(gcc_high_sp, cloud="commercial")

    self.assertEqual(
        security_validators.validate_sharepoint_url(gcc_high_sp, cloud="gcc_high"),
        gcc_high_sp,
    )
    with self.assertRaises(ValueError):
      security_validators.validate_sharepoint_url(commercial_sp, cloud="gcc_high")

    self.assertEqual(
        security_validators.validate_graph_url(commercial_graph, cloud="commercial"),
        commercial_graph,
    )
    with self.assertRaises(ValueError):
      security_validators.validate_graph_url(gcc_high_graph, cloud="commercial")

    self.assertEqual(
        security_validators.validate_graph_url(gcc_high_graph, cloud="gcc_high"),
        gcc_high_graph,
    )
    with self.assertRaises(ValueError):
      security_validators.validate_graph_url(commercial_graph, cloud="gcc_high")

  def test_cloud_host_policy_reads_env_and_cloud_environment_module(self):
    env_policy = security_validators.get_cloud_host_policy(
        env={security_validators.CLOUD_ENVIRONMENT_ENV_VAR: "gcc_high"}
    )
    self.assertEqual(env_policy.cloud, "gcc_high")
    self.assertEqual(env_policy.login_host, "login.microsoftonline.us")
    self.assertEqual(env_policy.graph_host, "graph.microsoft.us")
    self.assertEqual(env_policy.sharepoint_suffix, ".sharepoint.us")

    # Verify automatic integration once util.cloud_environment is present.
    fake_profile = types.SimpleNamespace(
        login_host="https://login.microsoftonline.us",
        graph_root="https://graph.microsoft.us",
    )
    fake_mod = types.ModuleType("util.cloud_environment")
    fake_mod.get_cloud_profile = mock.Mock(return_value=fake_profile)
    with mock.patch.dict(sys.modules, {"util.cloud_environment": fake_mod}):
      policy = security_validators.get_cloud_host_policy()
    self.assertEqual(policy.cloud, "gcc_high")
    self.assertEqual(policy.login_host, "login.microsoftonline.us")
    self.assertEqual(policy.graph_host, "graph.microsoft.us")
    self.assertEqual(policy.sharepoint_suffix, ".sharepoint.us")

  def test_validate_graph_url_rejects_hostile_urls(self):
    bad_graph_urls = (
        "http://graph.microsoft.com/v1.0/users",
        "https://evil.com/v1.0/users",
        "https://graph.microsoft.com.evil.com/v1.0/users",
        "https://169.254.169.254/v1.0/users",
        "https://user:pass@graph.microsoft.com/v1.0/users",
        "https://graph.microsoft.com:8443/v1.0/users",
    )
    for url in bad_graph_urls:
      with self.subTest(url=url):
        with self.assertRaises(ValueError):
          security_validators.validate_graph_url(url, cloud="commercial")

  def test_validate_sharepoint_domain(self):
    self.assertEqual(
        security_validators.validate_sharepoint_domain(
            "Contoso-My.SharePoint.COM", cloud="commercial"
        ),
        "contoso-my.sharepoint.com",
    )
    for bad in (
        "http://contoso.sharepoint.com",
        "evil.com",
        "sharepoint.com.evil.com",
        "169.254.169.254",
        "user:pass@contoso.sharepoint.com",
        "contoso.sharepoint.com:8443",
        "contoso.sharepoint.com/sites/Finance",
        "contoso.sharepoint.us",
    ):
      with self.subTest(domain=bad):
        with self.assertRaises(ValueError):
          security_validators.validate_sharepoint_domain(bad, cloud="commercial")

  def test_validate_tenant_id_and_uuid(self):
    guid = "AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE"
    self.assertEqual(security_validators.validate_uuid(guid), guid.lower())
    self.assertEqual(security_validators.validate_tenant_id(guid), guid.lower())
    self.assertEqual(
        security_validators.validate_tenant_id("Contoso.OnMicrosoft.com"),
        "contoso.onmicrosoft.com",
    )
    for bad_uuid in ("", "not-a-uuid", "1234", "contoso.onmicrosoft.com"):
      with self.subTest(bad_uuid=bad_uuid):
        with self.assertRaises(ValueError):
          security_validators.validate_uuid(bad_uuid)
    for bad_tenant in ("", "common", "organizations", "../evil", "bad host"):
      with self.subTest(bad_tenant=bad_tenant):
        with self.assertRaises(ValueError):
          security_validators.validate_tenant_id(bad_tenant)


class TransportHostAllowlistTest(unittest.TestCase):

  def test_session_blocks_disallowed_urls_before_adapter_send(self):
    session = security_validators.AllowlistedSession(cloud="commercial")
    self.addCleanup(session.close)
    with mock.patch.object(HTTPAdapter, "send") as mock_send:
      for name, url in HOSTILE_SHAREPOINT_URLS + (
          ("cross_cloud_graph", "https://graph.microsoft.us/v1.0/users"),
          ("direct_reports_host", "https://reports.office.com/data/download/1"),
      ):
        with self.subTest(case=name, url=url):
          with self.assertRaises(security_validators.DisallowedHostError):
            session.get(url)
      mock_send.assert_not_called()

  def test_session_applies_default_timeout_and_preserves_explicit_timeout(self):
    session = security_validators.AllowlistedSession(cloud="commercial")
    self.addCleanup(session.close)
    captured_timeouts = []

    def fake_send(_adapter, request, **kwargs):
      captured_timeouts.append(kwargs.get("timeout"))
      resp = _make_response(200, request.url)
      resp.request = request
      return resp

    with mock.patch.object(HTTPAdapter, "send", new=fake_send):
      session.get("https://graph.microsoft.com/v1.0/users")
      session.get("https://graph.microsoft.com/v1.0/users", timeout=(10, 60))

    self.assertEqual(captured_timeouts, [(10, 30), (10, 60)])

  def test_graph_content_302_allows_same_cloud_sharepoint_and_strips_auth(self):
    session = security_validators.AllowlistedSession(cloud="commercial")
    self.addCleanup(session.close)
    seen_requests = []

    def fake_send(_adapter, request, **kwargs):
      del kwargs
      seen_requests.append((request.url, dict(request.headers)))
      if len(seen_requests) == 1:
        resp = _make_response(
            302,
            request.url,
            headers={
                "Location": (
                    "https://contoso.sharepoint.com/_layouts/15/download.aspx"
                    "?tempauth=abc"
                )
            },
        )
      else:
        resp = _make_response(200, request.url, body=b"file-bytes")
      resp.request = request
      return resp

    with mock.patch.object(HTTPAdapter, "send", new=fake_send):
      resp = session.get(
          "https://graph.microsoft.com/v1.0/drives/d1/items/i1/content",
          headers={"Authorization": "Bearer secret-token"},
      )

    self.assertEqual(resp.status_code, 200)
    self.assertEqual(len(seen_requests), 2)
    self.assertIn("Authorization", seen_requests[0][1])
    self.assertNotIn("Authorization", seen_requests[1][1])

  def test_graph_content_302_blocks_non_sharepoint_and_cross_cloud_targets(self):
    bad_targets = (
        "https://evil.com/download",
        "https://sharepoint.com.evil.com/download",
        "http://contoso.sharepoint.com/download",
        "https://contoso.sharepoint.us/download",
        "https://169.254.169.254/latest/meta-data",
        "https://user:pass@contoso.sharepoint.com/download",
        "https://contoso.sharepoint.com:8443/download",
        "https://graph.microsoft.com/v1.0/other",
    )
    for target in bad_targets:
      with self.subTest(target=target):
        session = security_validators.AllowlistedSession(cloud="commercial")
        self.addCleanup(session.close)
        seen_urls = []

        def fake_send(_adapter, request, _target=target, _seen=seen_urls, **kwargs):
          del kwargs
          _seen.append(request.url)
          resp = _make_response(302, request.url, headers={"Location": _target})
          resp.request = request
          return resp

        with mock.patch.object(HTTPAdapter, "send", new=fake_send):
          with self.assertRaises(security_validators.DisallowedHostError):
            session.get(
                "https://graph.microsoft.com/v1.0/drives/d1/items/i1/content",
                headers={"Authorization": "Bearer secret-token"},
            )
        self.assertEqual(len(seen_urls), 1)

  def test_graph_reports_302_allows_same_cloud_office_and_blocks_evil(self):
    session = security_validators.AllowlistedSession(cloud="commercial")
    self.addCleanup(session.close)
    seen_requests = []

    def fake_send(_adapter, request, **kwargs):
      del kwargs
      seen_requests.append((request.url, dict(request.headers)))
      if len(seen_requests) == 1:
        resp = _make_response(
            302,
            request.url,
            headers={"Location": "https://reportsweu.office.com/data/download/xyz"},
        )
      else:
        resp = _make_response(200, request.url, body=b"User,Count\n")
      resp.request = request
      return resp

    with mock.patch.object(HTTPAdapter, "send", new=fake_send):
      resp = session.get(
          "https://graph.microsoft.com/v1.0/reports/"
          "getTeamsUserActivityUserDetail(period='D180')",
          headers={"Authorization": "Bearer secret-token"},
      )

    self.assertEqual(resp.status_code, 200)
    self.assertEqual(len(seen_requests), 2)
    self.assertNotIn("Authorization", seen_requests[1][1])

    # Cross-cloud and evil report redirects must be blocked.
    for bad_location in (
        "https://evil.com/report.csv",
        "https://reports.office365.us/data/download/xyz",
        "http://reports.office.com/data/download/xyz",
    ):
      with self.subTest(bad_location=bad_location):
        seen_urls = []

        def bad_send(_adapter, request, _loc=bad_location, _seen=seen_urls, **kwargs):
          del kwargs
          _seen.append(request.url)
          resp = _make_response(302, request.url, headers={"Location": _loc})
          resp.request = request
          return resp

        with mock.patch.object(HTTPAdapter, "send", new=bad_send):
          with self.assertRaises(security_validators.DisallowedHostError):
            session.get(
                "https://graph.microsoft.com/v1.0/reports/"
                "getTeamsTeamActivityDetail(period='D180')",
                headers={"Authorization": "Bearer secret-token"},
            )
        self.assertEqual(len(seen_urls), 1)

  def test_graph_reports_302_multi_hop_and_gcc_high_isolation(self):
    # Multi-hop report redirect hopping out to evil.com must be blocked.
    session = security_validators.AllowlistedSession(cloud="commercial")
    self.addCleanup(session.close)
    hops = []

    def hop_send(_adapter, request, **kwargs):
      del kwargs
      hops.append(request.url)
      if len(hops) == 1:
        resp = _make_response(
            302,
            request.url,
            headers={"Location": "https://reports.office.com/step1"},
        )
      else:
        resp = _make_response(
            302,
            request.url,
            headers={"Location": "https://evil.com/steal"},
        )
      resp.request = request
      return resp

    with mock.patch.object(HTTPAdapter, "send", new=hop_send):
      with self.assertRaises(security_validators.DisallowedHostError):
        session.get(
            "https://graph.microsoft.com/v1.0/reports/"
            "getTeamsUserActivityUserDetail(period='D180')",
            headers={"Authorization": "Bearer secret-token"},
        )
    self.assertEqual(len(hops), 2)

    # GCC High allows .office365.us and blocks Commercial .office.com.
    gov_session = security_validators.AllowlistedSession(cloud="gcc_high")
    self.addCleanup(gov_session.close)
    gov_seen = []

    def gov_send(_adapter, request, **kwargs):
      del kwargs
      gov_seen.append((request.url, dict(request.headers)))
      if len(gov_seen) == 1:
        resp = _make_response(
            302,
            request.url,
            headers={"Location": "https://reports.office365.us/data/download/1"},
        )
      else:
        resp = _make_response(200, request.url, body=b"User,Count\n")
      resp.request = request
      return resp

    with mock.patch.object(HTTPAdapter, "send", new=gov_send):
      resp = gov_session.get(
          "https://graph.microsoft.us/beta/reports/"
          "getTeamsUserActivityUserDetail(period='D180')",
          headers={"Authorization": "Bearer gov-token"},
      )
    self.assertEqual(resp.status_code, 200)
    self.assertNotIn("Authorization", gov_seen[1][1])

  def test_adapter_enforces_host_allowlist_and_default_timeout_directly(self):
    adapter = security_validators.AllowlistedHTTPAdapter(cloud="commercial")
    self.addCleanup(adapter.close)

    bad_req = requests.Request("GET", "https://evil.com/v1.0/users").prepare()
    with mock.patch.object(HTTPAdapter, "send") as super_send:
      with self.assertRaises(security_validators.DisallowedHostError):
        adapter.send(bad_req)
      super_send.assert_not_called()

    good_req = requests.Request(
        "GET", "https://graph.microsoft.com/v1.0/users"
    ).prepare()
    with mock.patch.object(
        HTTPAdapter,
        "send",
        return_value=_make_response(200, good_req.url),
    ) as super_send:
      adapter.send(good_req)
    self.assertEqual(super_send.call_args.kwargs.get("timeout"), (10, 30))

  def test_token_manager_session_mounts_allowlisted_adapter_on_http_and_https(self):
    manager = auth_manager.TokenManager(
        tenant_id="contoso.onmicrosoft.com",
        client_ids=["11111111-2222-3333-4444-555555555555"],
        client_secrets=["secret-val"],
        concurrency=1,
        retries=0,
        backoff=1,
    )
    self.addCleanup(manager.close)
    self.assertIsInstance(manager.session, security_validators.AllowlistedSession)
    self.assertIsInstance(
        manager.session.get_adapter("https://graph.microsoft.com"),
        security_validators.AllowlistedHTTPAdapter,
    )
    self.assertIsInstance(
        manager.session.get_adapter("http://contoso.sharepoint.com"),
        security_validators.AllowlistedHTTPAdapter,
    )

  def test_preflight_retry_policy_preserves_allowlisted_adapter(self):
    session = security_validators.AllowlistedSession(cloud="commercial")
    self.addCleanup(session.close)
    shallow_ui_helpers._apply_preflight_retry_policy(session)  # pylint: disable=protected-access
    self.assertIsInstance(
        session.get_adapter("https://graph.microsoft.com"),
        security_validators.AllowlistedHTTPAdapter,
    )
    self.assertIsInstance(
        session.get_adapter("http://evil.com"),
        security_validators.AllowlistedHTTPAdapter,
    )
    with self.assertRaises(security_validators.DisallowedHostError):
      session.get("http://contoso.sharepoint.com/_api/web")


class AiohttpTraceConfigTest(unittest.TestCase):

  def test_aiohttp_trace_config_blocks_disallowed_urls_before_connect(self):
    async def _run():
      trace_config = security_validators.create_aiohttp_host_trace_config(
          cloud="commercial"
      )
      async with aiohttp.ClientSession(trace_configs=[trace_config]) as session:
        for url in (
            "http://graph.microsoft.com/v1.0/teams",
            "https://evil.com/v1.0/teams",
            "https://sharepoint.com.evil.com/v1.0/teams",
            "https://169.254.169.254/latest/meta-data",
            "https://user:pass@graph.microsoft.com/v1.0/teams",
            "https://graph.microsoft.com:8443/v1.0/teams",
            "https://graph.microsoft.us/v1.0/teams",
        ):
          with self.subTest(url=url):
            with self.assertRaises(security_validators.DisallowedHostError):
              async with session.get(url):
                pass

    asyncio.run(_run())

  def test_aiohttp_trace_config_redirect_hook_validates_targets(self):
    async def _run():
      trace_config = security_validators.create_aiohttp_host_trace_config(
          cloud="commercial"
      )
      on_redirect = trace_config.on_request_redirect[0]
      ctx = types.SimpleNamespace()

      # Allowed /content -> SharePoint redirect.
      params_ok = types.SimpleNamespace(
          url="https://graph.microsoft.com/v1.0/drives/d1/items/i1/content",
          response=types.SimpleNamespace(
              headers={"Location": "https://contoso.sharepoint.com/download"}
          ),
      )
      await on_redirect(None, ctx, params_ok)

      # Blocked /content -> evil.com redirect.
      params_bad = types.SimpleNamespace(
          url="https://graph.microsoft.com/v1.0/drives/d1/items/i1/content",
          response=types.SimpleNamespace(
              headers={"Location": "https://evil.com/download"}
          ),
      )
      with self.assertRaises(security_validators.DisallowedHostError):
        await on_redirect(None, ctx, params_bad)

    asyncio.run(_run())

  def test_chat_service_attaches_trace_config_and_timeout_to_aiohttp_session(self):
    captured = {}

    class _FakeClientSession:
      def __init__(self, **kwargs):
        captured.update(kwargs)

      async def __aenter__(self):
        return self

      async def __aexit__(self, *args):
        return False

    service = chat_service.ChatScannerService(
        client=mock.Mock(),
        metrics=mock.Mock(),
        stop_event=mock.Mock(is_set=mock.Mock(return_value=False)),
        log_func=lambda _m: None,
        ui_callback=lambda *_a, **_kw: None,
    )
    auth = mock.Mock()
    auth.get_valid_token_slot.return_value = {"token": "t"}
    auth.get_session.return_value = security_validators.AllowlistedSession(
        cloud="commercial"
    )
    self.addCleanup(auth.get_session.return_value.close)

    async def _run():
      with mock.patch.object(
          chat_service.aiohttp, "ClientSession", side_effect=_FakeClientSession
      ):
        await service._scan_sampled_channels_async(  # pylint: disable=protected-access
            auth, mock.Mock(), [], concurrency_val=1
        )

    asyncio.run(_run())
    self.assertEqual(len(captured.get("trace_configs", [])), 1)
    self.assertIsInstance(captured["trace_configs"][0], aiohttp.TraceConfig)
    timeout = captured.get("timeout")
    self.assertIsInstance(timeout, aiohttp.ClientTimeout)
    self.assertEqual(timeout.sock_connect, 10.0)
    self.assertEqual(timeout.sock_read, 30.0)


class AuthAndConnectorHardeningTest(unittest.TestCase):

  def test_token_manager_oauth_posts_disable_redirects_and_reject_307(self):
    manager = auth_manager.TokenManager(
        tenant_id="contoso.onmicrosoft.com",
        client_ids=["11111111-2222-3333-4444-555555555555"],
        client_secrets=["secret-val"],
        concurrency=1,
        retries=0,
        backoff=1,
    )
    self.addCleanup(manager.close)

    redirect_resp = _make_response(
        307,
        "https://login.microsoftonline.com/contoso.onmicrosoft.com/oauth2/v2.0/token",
        headers={"Location": "https://evil.com/steal"},
    )
    manager.session.post = mock.Mock(return_value=redirect_resp)

    with self.assertRaises(ConnectionError) as ctx:
      manager.authenticate_all()
    self.assertIn("307", str(ctx.exception))

    call_kwargs = manager.session.post.call_args.kwargs
    self.assertIs(call_kwargs.get("allow_redirects"), False)
    self.assertEqual(call_kwargs.get("timeout"), (10, 30))

    # Refresh POST must also disable redirects and reject 308.
    redirect_308 = _make_response(
        308,
        "https://login.microsoftonline.com/contoso.onmicrosoft.com/oauth2/v2.0/token",
        headers={"Location": "https://evil.com/steal"},
    )
    manager.session.post = mock.Mock(return_value=redirect_308)
    slot = {
        "token": "old",
        "expires_at": 0,
        "client_id": "11111111-2222-3333-4444-555555555555",
    }
    self.assertFalse(manager.refresh_token_data(slot))
    refresh_kwargs = manager.session.post.call_args.kwargs
    self.assertIs(refresh_kwargs.get("allow_redirects"), False)
    self.assertEqual(refresh_kwargs.get("timeout"), (10, 30))

  def test_token_manager_extracts_canonical_tid_from_jwt_and_uses_on_refresh(self):
    tid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    jwt_token = _make_jwt({"tid": tid.upper(), "roles": ["User.Read.All"]})
    manager = auth_manager.TokenManager(
        tenant_id="contoso.onmicrosoft.com",
        client_ids=["11111111-2222-3333-4444-555555555555"],
        client_secrets=["secret-val"],
        concurrency=1,
        retries=0,
        backoff=1,
    )
    self.addCleanup(manager.close)

    ok_resp = mock.Mock(status_code=200)
    ok_resp.raise_for_status.return_value = None
    ok_resp.json.return_value = {"access_token": jwt_token, "expires_in": 3600}
    manager.session.post = mock.Mock(return_value=ok_resp)

    manager.authenticate_all()
    self.assertEqual(manager.canonical_tenant_id, tid)
    self.assertEqual(manager.tokens[0]["tid"], tid)

    # Refresh uses canonical tenant GUID rather than domain-form tenant_id.
    self.assertTrue(manager.refresh_token_data(manager.tokens[0]))
    refresh_url = manager.session.post.call_args.args[0]
    self.assertIn(f"/{tid}/oauth2/v2.0/token", refresh_url)

    # Mismatched tid in a subsequent token is rejected.
    other_tid_jwt = _make_jwt(
        {"tid": "99999999-8888-7777-6666-555555555555", "roles": ["User.Read.All"]}
    )
    with self.assertRaises(ValueError):
      manager._record_token_tenant_id(other_tid_jwt)  # pylint: disable=protected-access

  def test_decode_jwt_tenant_id_handles_valid_missing_and_invalid(self):
    tid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    self.assertEqual(
        scope_validator.decode_jwt_tenant_id(_make_jwt({"tid": tid.upper()})),
        tid,
    )
    self.assertIsNone(scope_validator.decode_jwt_tenant_id(_make_jwt({"roles": []})))
    self.assertIsNone(
        scope_validator.decode_jwt_tenant_id(_make_jwt({"tid": "not-a-guid"}))
    )

  def test_cert_token_manager_validates_domain_and_disables_oauth_redirects(self):
    manager = cert_token_manager.CertTokenManager(
        tenant_id="contoso.onmicrosoft.com",
        client_ids=["11111111-2222-3333-4444-555555555555"],
        client_secrets=["secret-val"],
        concurrency=1,
        retries=1,
        backoff=1,
    )
    self.addCleanup(manager.close)

    for bad_domain in (
        "evil.com",
        "sharepoint.com.evil.com",
        "169.254.169.254",
        "user:pass@contoso.sharepoint.com",
        "contoso.sharepoint.com:8443",
        "http://contoso.sharepoint.com",
    ):
      with self.subTest(bad_domain=bad_domain):
        with self.assertRaises(ValueError):
          manager.ensure_domain_authenticated(bad_domain)

    redirect_resp = _make_response(
        307,
        "https://login.microsoftonline.com/contoso.onmicrosoft.com/oauth2/v2.0/token",
        headers={"Location": "https://evil.com/steal"},
    )
    manager.session.post = mock.Mock(return_value=redirect_resp)
    with mock.patch.object(
        manager, "_create_client_assertion", return_value="fake-assertion"
    ):
      with self.assertRaises(ConnectionError):
        manager._acquire_token_for_domain(  # pylint: disable=protected-access
            "11111111-2222-3333-4444-555555555555", "contoso.sharepoint.com"
        )
    call_kwargs = manager.session.post.call_args.kwargs
    self.assertIs(call_kwargs.get("allow_redirects"), False)
    self.assertEqual(call_kwargs.get("timeout"), (10, 30))

  def test_sp_rest_connector_disables_redirects_and_rejects_hostile_urls(self):
    session = mock.Mock()
    session.cloud_host_policy = security_validators.get_cloud_host_policy(
        cloud="commercial"
    )
    session.get.return_value = _make_response(
        302,
        "https://contoso.sharepoint.com/sites/Finance/_api/web",
        headers={"Location": "https://evil.com/steal"},
    )
    token_mgr = mock.Mock()
    token_mgr.get_session.return_value = session
    token_mgr.get_valid_token_slot.return_value = {
        "token": "sp-token",
        "client_id": "cid",
        "domain": "contoso.sharepoint.com",
    }
    connector = sp_rest_connector.SpRestConnector(token_mgr, max_retries=1)

    for name, url in HOSTILE_SHAREPOINT_URLS:
      with self.subTest(case=name, url=url):
        with self.assertRaises(ValueError):
          connector._split_library_endpoint(url, f"{url}/Shared Documents")  # pylint: disable=protected-access

    with self.assertRaises(RuntimeError):
      connector.get_item_counts(
          "https://contoso.sharepoint.com/sites/Finance",
          "https://contoso.sharepoint.com/sites/Finance/Shared Documents",
      )
    call_kwargs = session.get.call_args.kwargs
    self.assertIs(call_kwargs.get("allow_redirects"), False)
    self.assertEqual(call_kwargs.get("timeout"), (10, 30))

  def test_files_ui_is_valid_url_hardening(self):
    tool = object.__new__(files_ui.FileMigrationEstimatorTool)
    self.assertTrue(
        tool._is_valid_url("https://contoso.sharepoint.com/sites/Finance")  # pylint: disable=protected-access
    )
    self.assertTrue(
        tool._is_valid_url("https://contoso-my.sharepoint.com/personal/alice")  # pylint: disable=protected-access
    )
    for name, url in HOSTILE_SHAREPOINT_URLS:
      with self.subTest(case=name, url=url):
        self.assertFalse(tool._is_valid_url(url))  # pylint: disable=protected-access


if __name__ == "__main__":
  unittest.main()
