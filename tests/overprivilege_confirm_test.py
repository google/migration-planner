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

"""Tests for the extra-permissions question asked at scan sign-in."""

import base64
import json
import threading
import time
import types
import unittest
from unittest import mock

from estimators import eo_in_place_archive_estimator
from estimators import factory as estimator_factory
from estimators.files_shallow import shallow_file_estimator
from tests.util import entra_fakes
from ui import chats_ui
from ui import exchange_online_ui
from ui import files_ui
from ui import utils as ui_utils
from util import auth_manager
from util import eo_utils
from util import scope_validator
from util.files_shallow import cert_token_manager

CLIENT_ID = "client-12345"
SHAREPOINT_DOMAIN = "contoso.sharepoint.com"


def _make_jwt(roles):
  def _segment(value):
    raw = json.dumps(value).encode("utf-8")
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")

  return f"{_segment({'alg': 'RS256'})}.{_segment({'roles': roles})}.signature"


def _signed_in_manager(test, roles):
  """Returns a TokenManager whose sign-in is answered with the given roles."""
  manager = auth_manager.TokenManager(
      tenant_id="tenant-1",
      client_ids=[CLIENT_ID],
      client_secrets=["secret-1"],
      concurrency=1,
      retries=1,
      backoff=1,
  )
  test.addCleanup(manager.close)
  manager.token_session.post = mock.Mock(
      return_value=entra_fakes.token_response(_make_jwt(roles))
  )
  entra_fakes.answer_metadata_requests(manager)
  return manager


class _Answer:
  """Stands in for the confirmer and records what it was asked."""

  def __init__(self, answer):
    self.answer = answer
    self.calls = []

  def __call__(self, client_id, roles):
    self.calls.append((client_id, set(roles)))
    return self.answer


class _FakeRoot:
  """Records after() calls; the test runs them as the Tk main loop would."""

  def __init__(self):
    self.scheduled = []

  def after(self, delay_ms, callback):
    self.scheduled.append((delay_ms, callback))

  def run_next(self, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not self.scheduled:
      if time.monotonic() > deadline:
        raise AssertionError("No dialog was scheduled with after().")
      time.sleep(0.005)
    _, callback = self.scheduled.pop(0)
    callback()


def _call_from_worker(confirm, client_id, roles):
  """Calls confirm on a worker thread, as a scan does; returns (thread, out)."""
  out = []
  thread = threading.Thread(
      target=lambda: out.append(confirm(client_id, roles)), daemon=True
  )
  thread.start()
  return thread, out


class ConfirmerTest(unittest.TestCase):

  def test_worker_thread_question_is_shown_through_after(self):
    root = _FakeRoot()
    dialog = mock.Mock(return_value=True)
    confirm = ui_utils.make_overprivilege_confirmer(root, ask=dialog)

    thread, out = _call_from_worker(
        confirm, "abcdefgh-1234", {"Sites.FullControl.All", "Mail.Send"}
    )
    root.run_next()
    thread.join(5)

    self.assertEqual(out, [True])
    dialog.assert_called_once()
    kwargs = dialog.call_args.kwargs
    self.assertIs(kwargs["parent"], root)
    self.assertEqual(kwargs["icon"], "warning")
    message = kwargs["message"]
    self.assertIn("App abcde...", message)
    self.assertNotIn("abcdefgh-1234", message)
    self.assertLess(
        message.index("Mail.Send"), message.index("Sites.FullControl.All")
    )
    self.assertIn("dedicated App Registration", message)
    self.assertIn("Continue the scan with these permissions?", message)

  def test_answer_is_remembered_per_application(self):
    dialog = mock.Mock(side_effect=[True, False])
    confirm = ui_utils.make_overprivilege_confirmer(mock.Mock(), ask=dialog)

    self.assertTrue(confirm("app-one", {"Mail.Send"}))
    self.assertTrue(confirm("app-one", {"Mail.Send"}))
    self.assertFalse(confirm("app-two", {"Mail.Send"}))
    self.assertFalse(confirm("app-two", {"Mail.Send", "Sites.Manage.All"}))

    self.assertEqual(dialog.call_count, 2)

  def test_new_permissions_for_an_approved_application_are_asked(self):
    dialog = mock.Mock(return_value=True)
    confirm = ui_utils.make_overprivilege_confirmer(mock.Mock(), ask=dialog)

    self.assertTrue(confirm("app-one", {"Mail.Send"}))
    self.assertTrue(confirm("app-one", {"Mail.Send", "Sites.FullControl.All"}))
    self.assertTrue(confirm("app-one", {"Sites.FullControl.All"}))

    self.assertEqual(dialog.call_count, 2)
    second_message = dialog.call_args_list[1].kwargs["message"]
    self.assertIn("Sites.FullControl.All", second_message)
    self.assertNotIn("Mail.Send", second_message)

  def test_no_permissions_means_no_question(self):
    dialog = mock.Mock()
    confirm = ui_utils.make_overprivilege_confirmer(mock.Mock(), ask=dialog)
    self.assertTrue(confirm("app-one", set()))
    dialog.assert_not_called()

  def test_stop_while_waiting_answers_no(self):
    root = _FakeRoot()
    stop_event = threading.Event()
    dialog = mock.Mock(return_value=True)
    confirm = ui_utils.make_overprivilege_confirmer(
        root, stop_event=stop_event, ask=dialog
    )

    thread, out = _call_from_worker(confirm, "app-one", {"Mail.Send"})
    deadline = time.monotonic() + 5
    while not root.scheduled and time.monotonic() < deadline:
      time.sleep(0.005)
    stop_event.set()
    thread.join(5)

    self.assertEqual(out, [False])
    dialog.assert_not_called()

  def test_stop_before_asking_answers_no(self):
    stop_event = threading.Event()
    stop_event.set()
    dialog = mock.Mock()
    confirm = ui_utils.make_overprivilege_confirmer(
        mock.Mock(), stop_event=stop_event, ask=dialog
    )
    self.assertFalse(confirm("app-one", {"Mail.Send"}))
    dialog.assert_not_called()

  def test_closed_window_answers_no(self):
    root = mock.Mock()
    root.after.side_effect = RuntimeError("main thread is not in main loop")
    dialog = mock.Mock()
    confirm = ui_utils.make_overprivilege_confirmer(root, ask=dialog)

    thread, out = _call_from_worker(confirm, "app-one", {"Mail.Send"})
    thread.join(5)

    self.assertEqual(out, [False])
    dialog.assert_not_called()

  def test_dialog_error_answers_no(self):
    root = _FakeRoot()
    dialog = mock.Mock(side_effect=RuntimeError("no display"))
    confirm = ui_utils.make_overprivilege_confirmer(root, ask=dialog)

    thread, out = _call_from_worker(confirm, "app-one", {"Mail.Send"})
    root.run_next()
    thread.join(5)

    self.assertEqual(out, [False])


class ChatSignInTest(unittest.TestCase):

  def _resolve(self, roles, answer):
    tool = object.__new__(chats_ui.ChatMigrationEstimatorTool)
    tool.log_msg = mock.Mock()
    tool.ui_update = mock.Mock()
    tool._confirm_overprivileged = answer
    config = types.SimpleNamespace(user_source="tenant", mode="heuristics")
    return tool._resolve_target_users(config, _signed_in_manager(self, roles))

  def test_extra_permission_is_asked_and_no_stops_the_scan(self):
    answer = _Answer(False)
    with self.assertRaises(scope_validator.PermissionsNotConfirmedError) as ctx:
      self._resolve(["Reports.Read.All", "Mail.Send"], answer)
    self.assertEqual(answer.calls, [(CLIENT_ID, {"Mail.Send"})])
    self.assertEqual(
        str(ctx.exception),
        "Scan cancelled: App clien... has extra permissions (Mail.Send)",
    )

  def test_yes_continues_the_scan(self):
    answer = _Answer(True)
    users, _ = self._resolve(["Reports.Read.All", "Mail.Send"], answer)
    self.assertEqual(users, [])
    self.assertEqual(len(answer.calls), 1)

  def test_app_with_only_required_permissions_is_not_asked(self):
    answer = _Answer(False)
    self._resolve(["Reports.Read.All"], answer)
    self.assertEqual(answer.calls, [])


class ExchangeSignInTest(unittest.TestCase):

  def _tool(self, answer):
    tool = object.__new__(exchange_online_ui.MigrationEstimatorTool)
    tool.logs = []
    tool.log_msg = tool.logs.append
    tool.ui_update = mock.Mock()
    tool._confirm_overprivileged = answer
    tool._get_all_users_graph = mock.Mock(
        return_value=[{"id": "user-1", "userPrincipalName": "a@example.com"}]
    )
    return tool

  def _config(self):
    return types.SimpleNamespace(
        user_source="tenant",
        csv_path=None,
        load_multiplier=1,
        recursive_email_scan=False,
        scan_calendar=False,
        scan_contact=False,
        scan_email=True,
        scan_encrypted_email=False,
        scan_group_mail_boxes=False,
        scan_in_place_archives=False,
        scan_shared_mail_boxes=False,
    )

  def _resolve(self, roles, answer, mailbox_status=200):
    tool = self._tool(answer)
    manager = _signed_in_manager(self, roles)
    session = mock.Mock()
    session.get.return_value = entra_fakes.FakeResponse(mailbox_status, {})
    manager.get_session = mock.Mock(return_value=session)
    result = tool._resolve_target_users(self._config(), manager)
    return tool, session, result

  def test_extra_permission_is_asked_and_no_stops_the_scan(self):
    answer = _Answer(False)
    with self.assertRaises(scope_validator.PermissionsNotConfirmedError):
      self._resolve(
          ["User.Read.All", "Mail.ReadBasic.All", "Mail.ReadWrite"], answer
      )
    self.assertEqual(answer.calls, [(CLIENT_ID, {"Mail.ReadWrite"})])

  def test_yes_continues_the_scan(self):
    answer = _Answer(True)
    tool, _, result = self._resolve(
        ["User.Read.All", "Mail.ReadBasic.All", "Mail.ReadWrite"], answer
    )
    self.assertEqual([user["id"] for user in result[0]], ["user-1"])
    self.assertEqual(len(answer.calls), 1)
    tool._get_all_users_graph.assert_called_once()

  def test_app_with_only_required_permissions_is_not_asked(self):
    answer = _Answer(False)
    _, session, _ = self._resolve(
        ["User.Read.All", "Mail.ReadBasic.All"], answer
    )
    self.assertEqual(answer.calls, [])
    session.get.assert_not_called()

  def test_token_without_mail_permission_checks_one_mailbox(self):
    tool, session, _ = self._resolve(["User.Read.All"], _Answer(True))
    session.get.assert_called_once()
    url = session.get.call_args.args[0]
    self.assertTrue(
        url.endswith("/users/user-1/mailFolders/inbox?$select=id"), url
    )
    self.assertIn(
        "App clien...: Exchange mailbox access confirmed.", tool.logs
    )

  def test_refused_mailbox_stops_the_scan_before_the_user_scan(self):
    with self.assertRaises(PermissionError) as ctx:
      self._resolve(["User.Read.All"], _Answer(True), mailbox_status=403)
    self.assertIn(
        "Exchange Online RBAC for Applications is not set up",
        str(ctx.exception),
    )

  def test_unclear_mailbox_answer_warns_and_continues(self):
    tool, session, result = self._resolve(
        ["User.Read.All"], _Answer(True), mailbox_status=503
    )
    session.get.assert_called_once()
    self.assertEqual(len(result[0]), 1)
    self.assertTrue(
        any("could not be confirmed" in line for line in tool.logs), tool.logs
    )

  def test_check_is_skipped_without_resolved_user_ids(self):
    tool = self._tool(_Answer(True))
    manager = mock.Mock()
    result = scope_validator.ScopeValidationResult(
        rbac_fallback_roles=["Mail.ReadBasic.All"]
    )
    tool._check_mailbox_access([(manager, [result])], [{"id": None}])
    manager.get_session.assert_not_called()


class FilesDeepScanSignInTest(unittest.TestCase):

  def _run_scan(self, roles, answer, user_source="tenant", csv_path=None):
    tool = object.__new__(files_ui.FileMigrationEstimatorTool)
    tool.logs = []
    tool.log_msg = tool.logs.append
    tool.ui_update = mock.Mock()
    tool.stop_scan_event = threading.Event()
    tool._try_get_metrics_from_csv_report = mock.Mock(return_value=None)
    manager = _signed_in_manager(self, roles)
    fake_factory = mock.Mock()
    fake_factory.get_manager.return_value = manager
    fake_factory.get_files_estimator.side_effect = RuntimeError(
        "estimator reached"
    )
    config = types.SimpleNamespace(
        shallow_scan=False, user_source=user_source, csv_path=csv_path
    )
    with mock.patch.object(
        files_ui, "EstimatorFactory", return_value=fake_factory
    ) as factory_cls, mock.patch.object(
        files_ui, "ResourceMonitor"
    ), mock.patch.object(
        files_ui.dependency_guard, "check_dependencies"
    ), mock.patch.object(
        files_ui.dependency_guard, "format_run_log_line", return_value="deps ok"
    ), mock.patch.object(
        files_ui.shallow_ui_helpers, "close_scan_certificate_manager"
    ), mock.patch.object(
        files_ui.ui_utils, "make_overprivilege_confirmer", return_value=answer
    ):
      tool.execute_migration_scan(config)
    return tool, fake_factory, factory_cls

  def _error_messages(self, tool):
    return [
        call.kwargs["message"]
        for call in tool.ui_update.call_args_list
        if call.args and call.args[0] == "error"
    ]

  def test_extra_permission_is_asked_and_no_ends_the_scan_cleanly(self):
    answer = _Answer(False)
    tool, fake_factory, factory_cls = self._run_scan(
        ["Sites.Read.All", "Sites.FullControl.All"], answer
    )
    self.assertEqual(answer.calls, [(CLIENT_ID, {"Sites.FullControl.All"})])
    self.assertEqual(
        self._error_messages(tool),
        [
            "Scan cancelled: App clien... has extra permissions"
            " (Sites.FullControl.All)"
        ],
    )
    fake_factory.get_files_estimator.assert_not_called()
    self.assertFalse(any("Process failed" in line for line in tool.logs))
    self.assertIs(factory_cls.call_args.kwargs["confirm_overprivileged"], answer)

  def test_yes_continues_to_the_scan(self):
    answer = _Answer(True)
    tool, fake_factory, _ = self._run_scan(
        ["Sites.Read.All", "Sites.FullControl.All"], answer
    )
    fake_factory.get_files_estimator.assert_called_once()
    self.assertEqual(self._error_messages(tool), ["estimator reached"])

  def test_app_with_only_required_permissions_is_not_asked(self):
    answer = _Answer(False)
    _, fake_factory, _ = self._run_scan(
        ["Sites.Read.All", "LicenseAssignment.Read.All"], answer
    )
    self.assertEqual(answer.calls, [])
    fake_factory.get_files_estimator.assert_called_once()

  def test_tenant_scan_with_leftover_csv_path_needs_sites_read_all(self):
    tool, fake_factory, _ = self._run_scan(
        ["Sites.Selected"], _Answer(True), csv_path="/tmp/sites.csv"
    )
    fake_factory.get_files_estimator.assert_not_called()
    messages = self._error_messages(tool)
    self.assertEqual(len(messages), 1)
    self.assertIn("Missing required permissions", messages[0])
    self.assertIn("Sites.Read.All", messages[0])

  def test_csv_scan_accepts_sites_selected(self):
    _, fake_factory, _ = self._run_scan(
        ["Sites.Selected"],
        _Answer(True),
        user_source="csv",
        csv_path="/tmp/sites.csv",
    )
    fake_factory.get_files_estimator.assert_called_once()


class FilesUploadedReportSignInTest(unittest.TestCase):
  """An uploaded site report signs in once, for the license lookup."""

  def _run_scan(self, roles, answer):
    tool = object.__new__(files_ui.FileMigrationEstimatorTool)
    tool.logs = []
    tool.log_msg = tool.logs.append
    tool.ui_update = mock.Mock()
    tool.stop_scan_event = threading.Event()
    tool._try_get_metrics_from_csv_report = mock.Mock(
        return_value={"siteCount": 1}
    )
    # The tool is built without Tk initialisation, so attributes that the
    # scan reads with getattr() have to exist on the instance.
    tool.scan_runtime_start = None
    manager = _signed_in_manager(self, roles)
    fake_factory = mock.Mock()
    fake_factory.get_manager.return_value = manager
    fake_factory.get_files_estimator.side_effect = RuntimeError(
        "estimator reached"
    )
    config = types.SimpleNamespace(
        shallow_scan=False,
        user_source="csv",
        csv_path="/tmp/site_report.csv",
        tenant_id="tenant-1",
        client_ids=[CLIENT_ID],
        client_secrets=["secret-1"],
    )
    with mock.patch.object(
        files_ui, "EstimatorFactory", return_value=fake_factory
    ), mock.patch.object(files_ui, "ResourceMonitor"), mock.patch.object(
        files_ui.dependency_guard, "check_dependencies"
    ), mock.patch.object(
        files_ui.dependency_guard, "format_run_log_line", return_value="deps ok"
    ), mock.patch.object(
        files_ui.shallow_ui_helpers, "close_scan_certificate_manager"
    ), mock.patch.object(
        files_ui.ui_utils, "make_overprivilege_confirmer", return_value=answer
    ):
      tool.execute_migration_scan(config)
    errors = [
        call.kwargs["message"]
        for call in tool.ui_update.call_args_list
        if call.args and call.args[0] == "error"
    ]
    return tool, fake_factory, errors

  def test_extra_permission_is_asked_and_no_ends_the_run_cleanly(self):
    answer = _Answer(False)
    tool, fake_factory, errors = self._run_scan(
        ["LicenseAssignment.Read.All", "Sites.FullControl.All"], answer
    )
    self.assertEqual(answer.calls, [(CLIENT_ID, {"Sites.FullControl.All"})])
    self.assertEqual(
        errors,
        [
            "Scan cancelled: App clien... has extra permissions"
            " (Sites.FullControl.All)"
        ],
    )
    fake_factory.get_files_estimator.assert_not_called()
    self.assertFalse(
        any("License fetch skipped" in line for line in tool.logs), tool.logs
    )

  def test_yes_continues_with_the_license_lookup(self):
    answer = _Answer(True)
    _, fake_factory, errors = self._run_scan(
        ["LicenseAssignment.Read.All", "Sites.FullControl.All"], answer
    )
    self.assertEqual(len(answer.calls), 1)
    fake_factory.get_files_estimator.assert_called_once()
    self.assertEqual(errors, ["estimator reached"])

  def test_app_with_only_files_permissions_is_not_asked(self):
    answer = _Answer(False)
    _, fake_factory, _ = self._run_scan(
        ["LicenseAssignment.Read.All", "Sites.Read.All"], answer
    )
    self.assertEqual(answer.calls, [])
    fake_factory.get_files_estimator.assert_called_once()

  def test_missing_license_permission_still_falls_back_without_stopping(self):
    tool = object.__new__(files_ui.FileMigrationEstimatorTool)
    tool.log_msg = mock.Mock()
    tool._confirm_overprivileged = _Answer(True)
    tool.factory = mock.Mock()
    tool.factory.get_manager.return_value = _signed_in_manager(
        self, ["Sites.Read.All"]
    )
    config = types.SimpleNamespace(
        tenant_id="tenant-1", client_ids=[CLIENT_ID], client_secrets=["secret-1"]
    )
    self.assertEqual(
        tool._get_license_metrics_for_report_upload(config, []),
        {"fetchError": "app is missing the LicenseAssignment.Read.All permission"},
    )


class InPlaceArchiveSignInTest(unittest.TestCase):

  def _config(self, **options):
    values = dict(
        tenant_id="tenant-1",
        client_ids=[CLIENT_ID],
        client_secrets=["secret-1"],
        concurrency=1,
        retries=1,
        backoff=1,
        hierarchial_crawl_batch_limit=1,
        scan_email=True,
        scan_in_place_archives=True,
    )
    values.update(options)
    return types.SimpleNamespace(**values)

  def _build(self, roles, answer, manager=None):
    self.logs = []
    self.stop_event = threading.Event()
    manager = manager or _signed_in_manager(self, roles)
    with mock.patch.object(
        eo_in_place_archive_estimator, "TokenManager", return_value=manager
    ), mock.patch.object(eo_in_place_archive_estimator, "UrlInvoker"):
      estimator = eo_in_place_archive_estimator.EOInPlaceArchiveEstimator(
          self._config(),
          None,
          None,
          logger=self.logs.append,
          stop_event=self.stop_event,
          use_delta_api=True,
          confirm_overprivileged=answer,
      )
    self.addCleanup(estimator.aux_executor.shutdown)
    self.addCleanup(estimator.archive_executor.shutdown)
    return estimator

  def test_extra_permission_is_asked_and_no_stops_the_scan(self):
    answer = _Answer(False)
    with self.assertRaises(scope_validator.PermissionsNotConfirmedError):
      self._build(
          ["User.Read.All", "MailboxFolder.Read.All", "Mail.Send"], answer
      )
    self.assertEqual(answer.calls, [(CLIENT_ID, {"Mail.Send"})])
    self.assertTrue(self.stop_event.is_set())
    self.assertFalse(
        any("Failed to authenticate" in line for line in self.logs), self.logs
    )

  def test_yes_continues(self):
    answer = _Answer(True)
    self._build(
        ["User.Read.All", "MailboxFolder.Read.All", "Mail.Send"], answer
    )
    self.assertEqual(len(answer.calls), 1)
    self.assertFalse(self.stop_event.is_set())

  def test_app_scoped_for_the_selected_exchange_options_is_not_asked(self):
    answer = _Answer(False)
    self._build(
        ["User.Read.All", "MailboxFolder.Read.All", "Mail.ReadBasic.All"],
        answer,
    )
    self.assertEqual(answer.calls, [])
    self.assertFalse(self.stop_event.is_set())

  def test_other_sign_in_failures_are_logged_and_set_stop_as_before(self):
    manager = mock.Mock()
    manager.authenticate_all.side_effect = ConnectionError("offline")
    self._build([], _Answer(True), manager=manager)
    self.assertTrue(self.stop_event.is_set())
    self.assertTrue(
        any("Failed to authenticate aux manager" in line for line in self.logs)
    )


class ExchangeAllowedRolesTest(unittest.TestCase):

  def test_roles_follow_the_selected_scan_options(self):
    self.assertEqual(
        eo_utils.exchange_allowed_roles(types.SimpleNamespace()),
        {"User.Read.All"},
    )
    self.assertEqual(
        eo_utils.exchange_allowed_roles(
            types.SimpleNamespace(scan_email=True, scan_in_place_archives=True)
        ),
        {
            "User.Read.All",
            "Mail.ReadBasic.All",
            "Mail.Read",
            "MailboxFolder.Read.All",
        },
    )
    self.assertEqual(
        eo_utils.exchange_allowed_roles(
            types.SimpleNamespace(
                scan_contact=True,
                scan_calendar=True,
                scan_shared_mail_boxes=True,
                scan_group_mail_boxes=True,
            )
        ),
        {
            "User.Read.All",
            "Mail.ReadBasic.All",
            "Mail.Read",
            "Contacts.Read",
            "Calendars.Read",
            "MailboxSettings.Read",
            "Group.Read.All",
        },
    )

  def test_write_and_send_roles_are_never_allowed(self):
    everything = types.SimpleNamespace(
        scan_email=True,
        scan_encrypted_email=True,
        scan_contact=True,
        scan_calendar=True,
        scan_shared_mail_boxes=True,
        scan_in_place_archives=True,
        scan_group_mail_boxes=True,
    )
    allowed = eo_utils.exchange_allowed_roles(everything)
    for role in ("Mail.ReadWrite", "Mail.Send", "Directory.Read.All"):
      self.assertNotIn(role, allowed)


class RequiredSiteScopeTest(unittest.TestCase):

  def test_tenant_source_needs_sites_read_all_even_with_a_csv_path(self):
    for csv_path in (None, "", "/tmp/sites.csv"):
      with self.subTest(csv_path=csv_path):
        config = types.SimpleNamespace(user_source="tenant", csv_path=csv_path)
        self.assertEqual(files_ui.required_site_scope(config), "Sites.Read.All")

  def test_csv_source_with_a_path_accepts_sites_selected(self):
    config = types.SimpleNamespace(user_source="csv", csv_path="/tmp/s.csv")
    self.assertEqual(
        files_ui.required_site_scope(config),
        scope_validator.ScopeRequirement(
            "Sites.Selected", alternatives=("Sites.Read.All",)
        ),
    )

  def test_csv_source_without_a_path_needs_sites_read_all(self):
    config = types.SimpleNamespace(user_source="csv", csv_path="")
    self.assertEqual(files_ui.required_site_scope(config), "Sites.Read.All")


class SharePointSignInTest(unittest.TestCase):

  def _manager(self, high_privilege_roles):
    manager = cert_token_manager.CertTokenManager(
        "tenant-1",
        [CLIENT_ID],
        ["secret-1"],
        concurrency=1,
        retries=1,
        backoff=1,
    )
    self.addCleanup(manager.close)
    manager._acquire_token_for_domain = mock.Mock(
        return_value={
            "token": "sharepoint-token",
            "expires_at": time.time() + 3000,
            "client_id": CLIENT_ID,
            "domain": SHAREPOINT_DOMAIN,
            "roles": {"Sites.Read.All"} | set(high_privilege_roles),
            "unexpected_roles": set(high_privilege_roles),
            "high_privilege_roles": set(high_privilege_roles),
        }
    )
    return manager

  def test_extra_permission_is_asked_and_no_stops_the_scan(self):
    manager = self._manager({"Sites.FullControl.All"})
    answer = _Answer(False)
    with self.assertRaises(scope_validator.PermissionsNotConfirmedError) as ctx:
      manager.ensure_domain_authenticated(
          SHAREPOINT_DOMAIN, None, confirm_overprivileged=answer
      )
    self.assertEqual(answer.calls, [(CLIENT_ID, {"Sites.FullControl.All"})])
    self.assertEqual(ctx.exception.roles, {"Sites.FullControl.All"})
    self.assertNotIn(SHAREPOINT_DOMAIN, manager._domain_queues)

  def test_yes_continues(self):
    manager = self._manager({"Sites.FullControl.All"})
    answer = _Answer(True)
    manager.ensure_domain_authenticated(
        SHAREPOINT_DOMAIN, None, confirm_overprivileged=answer
    )
    self.assertIn(SHAREPOINT_DOMAIN, manager._domain_queues)
    self.assertEqual(len(answer.calls), 1)

  def test_app_with_only_required_permissions_is_not_asked(self):
    manager = self._manager(set())
    answer = _Answer(False)
    manager.ensure_domain_authenticated(
        SHAREPOINT_DOMAIN, None, confirm_overprivileged=answer
    )
    self.assertEqual(answer.calls, [])
    self.assertIn(SHAREPOINT_DOMAIN, manager._domain_queues)

  def _estimator(self, answer):
    estimator = object.__new__(shallow_file_estimator.ShallowFileEstimator)
    estimator.confirm_overprivileged = answer
    estimator.logger = mock.Mock()
    estimator.is_hard_stop_requested = mock.Mock(return_value=False)
    return estimator

  def test_shallow_scan_passes_the_confirmer_to_the_sharepoint_sign_in(self):
    answer = _Answer(True)
    estimator = self._estimator(answer)
    connector = mock.Mock()
    target = types.SimpleNamespace(
        web_base_url=f"https://{SHAREPOINT_DOMAIN}/sites/a"
    )
    with mock.patch.object(
        shallow_file_estimator.ShallowFileEstimator, "_host_policy"
    ), mock.patch.object(
        shallow_file_estimator.security_validators,
        "validate_sharepoint_url",
        side_effect=lambda url, policy=None: url,
    ):
      estimator._pre_authenticate_domains([target], connector)
    connector.cert_token_manager.ensure_domain_authenticated.assert_called_once_with(
        SHAREPOINT_DOMAIN, estimator.logger, confirm_overprivileged=answer
    )

  def test_shallow_scan_ends_without_metrics_when_the_answer_is_no(self):
    estimator = self._estimator(_Answer(False))
    declined = scope_validator.PermissionsNotConfirmedError(
        CLIENT_ID, {"Sites.FullControl.All"}
    )
    failures = []
    with mock.patch.object(
        shallow_file_estimator.ShallowFileEstimator,
        "_initialize_metrics_structure",
        side_effect=declined,
    ):
      with self.assertRaises(scope_validator.PermissionsNotConfirmedError):
        estimator.calculate_resource_metrics({}, failures)
    self.assertEqual(failures, [])

  def test_shallow_scan_still_records_other_errors_as_failures(self):
    estimator = self._estimator(_Answer(True))
    failures = []
    with mock.patch.object(
        shallow_file_estimator.ShallowFileEstimator,
        "_initialize_metrics_structure",
        side_effect=RuntimeError("boom"),
    ):
      self.assertEqual(estimator.calculate_resource_metrics({}, failures), {})
    self.assertEqual(len(failures), 1)


class EstimatorFactoryTest(unittest.TestCase):

  def _factory(self, answer):
    config = types.SimpleNamespace()
    return estimator_factory.EstimatorFactory(
        config,
        logger=mock.Mock(),
        stop_event=threading.Event(),
        id_to_display_name={},
        confirm_overprivileged=answer,
    )

  def test_shallow_files_estimator_receives_the_confirmer(self):
    answer = _Answer(True)
    factory = self._factory(answer)
    factory.get_url_invoker = mock.Mock()
    factory.get_cert_token_manager = mock.Mock()
    with mock.patch.object(
        estimator_factory, "ShallowFileEstimator"
    ) as estimator_cls:
      factory.get_shallow_files_estimator()
    self.assertIs(
        estimator_cls.call_args.kwargs["confirm_overprivileged"], answer
    )

  def test_in_place_archive_estimator_receives_the_confirmer(self):
    answer = _Answer(True)
    factory = self._factory(answer)
    factory.get_url_invoker = mock.Mock()
    with mock.patch.object(
        estimator_factory, "EOInPlaceArchiveEstimator"
    ) as estimator_cls:
      factory.get_in_place_archive_estimator()
      factory.get_in_place_archive_estimator(
          hard_reset=True, use_for_eta_calc=True
      )
    for call in estimator_cls.call_args_list:
      self.assertIs(call.kwargs["confirm_overprivileged"], answer)

  def test_confirmer_is_optional(self):
    factory = estimator_factory.EstimatorFactory(types.SimpleNamespace())
    self.assertIsNone(factory.confirm_overprivileged)


if __name__ == "__main__":
  unittest.main()
