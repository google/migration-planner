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

"""Unit tests for JWT scope validation, least-privilege rules, and 401 caps."""

import base64
import json
import pathlib
import unittest
from unittest import mock

from util import auth_manager
from util import connectors
from util import scope_validator

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent


def _make_jwt(roles: list[str]) -> str:
  header = (
      base64.urlsafe_b64encode(json.dumps({"alg": "RS256"}).encode("utf-8"))
      .rstrip(b"=")
      .decode("ascii")
  )
  payload = (
      base64.urlsafe_b64encode(json.dumps({"roles": roles}).encode("utf-8"))
      .rstrip(b"=")
      .decode("ascii")
  )
  return f"{header}.{payload}.signature"


class ScopeValidatorTest(unittest.TestCase):

  def test_decode_jwt_roles(self):
    token = _make_jwt(["Sites.Read.All", "LicenseAssignment.Read.All"])
    self.assertEqual(
        scope_validator.decode_jwt_roles(token),
        {"Sites.Read.All", "LicenseAssignment.Read.All"},
    )

  def test_mail_readbasic_preferred_and_higher_role_warns(self):
    req = scope_validator.ScopeRequirement(
        "Mail.ReadBasic.All",
        alternatives=("Mail.Read", "Mail.ReadWrite"),
        rbac_fallback_allowed=True,
    )
    res_basic = scope_validator.validate_token_roles(
        ["User.Read.All", "Mail.ReadBasic.All"],
        required_scopes=["User.Read.All", req],
        allowed_roles={"User.Read.All", "Mail.ReadBasic.All", "Mail.Read"},
    )
    self.assertEqual(res_basic.missing_requirements, [])
    self.assertEqual(res_basic.higher_than_needed_warnings, [])
    self.assertEqual(res_basic.unexpected_roles, set())

    res_higher = scope_validator.validate_token_roles(
        ["User.Read.All", "Mail.Read"],
        required_scopes=["User.Read.All", req],
        allowed_roles={"User.Read.All", "Mail.ReadBasic.All", "Mail.Read"},
    )
    self.assertEqual(res_higher.missing_requirements, [])
    self.assertEqual(len(res_higher.higher_than_needed_warnings), 1)
    self.assertIn("Mail.Read", res_higher.higher_than_needed_warnings[0])

  def test_exchange_rbac_fallback_does_not_hard_fail(self):
    req = scope_validator.ScopeRequirement(
        "Mail.ReadBasic.All",
        alternatives=("Mail.Read", "Mail.ReadWrite"),
        rbac_fallback_allowed=True,
    )
    res = scope_validator.validate_token_roles(
        ["User.Read.All"],
        required_scopes=["User.Read.All", req],
        allowed_roles={"User.Read.All", "Mail.ReadBasic.All", "Mail.Read"},
    )
    self.assertEqual(res.missing_requirements, [])
    self.assertEqual(res.rbac_fallback_roles, ["Mail.ReadBasic.All"])

  def test_unexpected_and_high_privilege_roles_flagged(self):
    res = scope_validator.validate_token_roles(
        ["Reports.Read.All", "Mail.Send", "Group.Read.All", "Directory.Read.All"],
        required_scopes=["Reports.Read.All"],
        allowed_roles={"Reports.Read.All"},
    )
    self.assertEqual(res.missing_requirements, [])
    self.assertEqual(
        res.unexpected_roles,
        {"Mail.Send", "Group.Read.All", "Directory.Read.All"},
    )
    self.assertEqual(
        res.high_privilege_roles,
        {"Mail.Send", "Directory.Read.All"},
    )

  def test_sharepoint_token_overprivilege_detection(self):
    ok_token = _make_jwt(["Sites.Read.All"])
    ok_res = scope_validator.validate_sharepoint_token_roles(ok_token)
    self.assertEqual(ok_res.unexpected_roles, set())
    self.assertEqual(ok_res.high_privilege_roles, set())

    elevated_token = _make_jwt(["Sites.FullControl.All", "Sites.Manage.All"])
    elevated_res = scope_validator.validate_sharepoint_token_roles(
        elevated_token
    )
    self.assertEqual(
        elevated_res.high_privilege_roles,
        {"Sites.FullControl.All", "Sites.Manage.All"},
    )

  def test_authenticate_all_respects_overprivileged_confirmation(self):
    manager = auth_manager.TokenManager(
        tenant_id="tenant-1",
        client_ids=["client-12345"],
        client_secrets=["secret-1"],
        concurrency=1,
        retries=1,
        backoff=1,
    )
    fake_resp = mock.Mock()
    fake_resp.raise_for_status.return_value = None
    fake_resp.json.return_value = {
        "access_token": _make_jwt(["Reports.Read.All", "Mail.Send"]),
        "expires_in": 3600,
    }
    manager.session.post = mock.Mock(return_value=fake_resp)

    logs = []
    with self.assertRaises(ValueError):
      manager.authenticate_all(
          logs.append,
          required_scopes=["Reports.Read.All"],
          allowed_scopes={"Reports.Read.All"},
          confirm_overprivileged=lambda _cid, _roles: False,
      )
    self.assertTrue(any("Mail.Send" in line for line in logs))
    manager.close()

  def test_removed_unused_scopes_from_ui_modules(self):
    files_ui = (REPO_ROOT / "ui" / "files_ui.py").read_text(encoding="utf-8")
    chats_ui = (REPO_ROOT / "ui" / "chats_ui.py").read_text(encoding="utf-8")
    self.assertNotIn('"Files.Read.All"', files_ui)
    self.assertNotIn('"TeamsActivity.Read.All"', chats_ui)


class AuthRetryCapTest(unittest.TestCase):

  def _make_invoker(self):
    tm = mock.Mock()
    tm.retries = 5
    return connectors.UrlInvoker(tm, 1, 1, 0, 0.0), tm

  @mock.patch("util.connectors.time.sleep", return_value=None)
  def test_401_aborts_immediately_when_refresh_fails(self, _mock_sleep):
    invoker, tm = self._make_invoker()
    tm.refresh_token_data.return_value = False

    session = mock.Mock()
    resp_401 = mock.Mock(status_code=401, text="Unauthorized")
    session.post.return_value = resp_401

    logs = []
    invoker.execute_batch_request(
        session=session,
        batch_url="https://graph.microsoft.com/v1.0/$batch",
        token_manager=tm,
        token_data={"token": "expired", "client_id": "cid"},
        requests_payload=[{"id": "1", "method": "GET", "url": "/users"}],
        logger=logs.append,
        context="test_revoked",
    )
    self.assertEqual(session.post.call_count, 1)
    self.assertEqual(tm.refresh_token_data.call_count, 1)
    self.assertTrue(any("aborting batch" in msg.lower() for msg in logs))

  @mock.patch("util.connectors.time.sleep", return_value=None)
  def test_401_stops_after_max_auth_retries_even_if_refresh_succeeds(
      self, _mock_sleep
  ):
    invoker, tm = self._make_invoker()
    tm.refresh_token_data.return_value = True

    session = mock.Mock()
    resp_401 = mock.Mock(status_code=401, text="Unauthorized")
    session.post.return_value = resp_401

    logs = []
    invoker.execute_batch_request(
        session=session,
        batch_url="https://graph.microsoft.com/v1.0/$batch",
        token_manager=tm,
        token_data={"token": "still-rejected", "client_id": "cid"},
        requests_payload=[{"id": "1", "method": "GET", "url": "/users"}],
        logger=logs.append,
        context="test_persistent_401",
    )
    # Initial attempt + MAX_AUTH_RETRIES refreshed attempts = MAX_AUTH_RETRIES + 1.
    self.assertEqual(session.post.call_count, connectors.MAX_AUTH_RETRIES + 1)
    self.assertEqual(
        tm.refresh_token_data.call_count, connectors.MAX_AUTH_RETRIES
    )
    self.assertTrue(any("persisted after" in msg.lower() for msg in logs))


if __name__ == "__main__":
  unittest.main()
