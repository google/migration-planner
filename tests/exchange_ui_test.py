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

"""Tests for Exchange Online cloud banner and GCC High feature gating.

Run with:
  python3 -m unittest tests.exchange_ui_test -v
"""

import os
import types
import unittest
from unittest import mock

import pandas as pd
from ui import exchange_online_ui
from ui import utils as ui_utils
from util.cloud_environment import (
    CLOUD_ENVIRONMENT_ENV_VAR,
    CLOUD_PROFILES,
    CloudEnvironment,
)


class _StubVar:
  """Minimal stand-in for CTk StringVar / BooleanVar / IntVar."""

  def __init__(self, value=None):
    self._value = value

  def get(self):
    return self._value

  def set(self, value):
    self._value = value


class _RecordingWidget:
  """Records widget constructor kwargs and ignores Tk layout calls."""

  def __init__(self, kind, parent, **kwargs):
    self.kind = kind
    self.parent = parent
    self.kwargs = kwargs

  def pack(self, **kwargs):
    return self

  def grid(self, **kwargs):
    return self


class _FakeCtk:
  """Lightweight headless substitute for customtkinter."""

  def __init__(self):
    self.widgets = []

  def _make(self, kind, parent, **kwargs):
    w = _RecordingWidget(kind, parent, **kwargs)
    self.widgets.append(w)
    return w

  def CTkFrame(self, parent, **kwargs):
    return self._make("CTkFrame", parent, **kwargs)

  def CTkScrollableFrame(self, parent, **kwargs):
    return self._make("CTkScrollableFrame", parent, **kwargs)

  def CTkLabel(self, parent, **kwargs):
    return self._make("CTkLabel", parent, **kwargs)

  def CTkCheckBox(self, parent, **kwargs):
    return self._make("CTkCheckBox", parent, **kwargs)

  def StringVar(self, value=""):
    return _StubVar(value)

  def BooleanVar(self, value=False):
    return _StubVar(value)

  def IntVar(self, value=0):
    return _StubVar(value)


class CloudInfoRowTest(unittest.TestCase):
  """Covers the shared read-only Cloud row helper."""

  def test_build_cloud_info_row_displays_active_cloud_and_hint(self):
    for cloud_env in CloudEnvironment:
      with self.subTest(cloud=cloud_env.value):
        fake_ctk = _FakeCtk()
        with mock.patch.dict(
            os.environ, {CLOUD_ENVIRONMENT_ENV_VAR: cloud_env.value}, clear=True
        ):
          ui_utils.build_cloud_info_row(object(), fake_ctk)

        label_texts = [
            w.kwargs.get("text")
            for w in fake_ctk.widgets
            if w.kind == "CTkLabel"
        ]
        self.assertIn("Cloud", label_texts)
        self.assertIn(CLOUD_PROFILES[cloud_env].summary_text, label_texts)
        self.assertIn(ui_utils.CLOUD_CHANGE_HINT, label_texts)

  def test_mail_input_frame_renders_cloud_row_before_credentials(self):
    fake_ctk = _FakeCtk()
    created_entries = []
    stub_tool = types.SimpleNamespace(
        view_config=object(),
        tenant_id=_StubVar(""),
        client_ids=_StubVar(""),
        client_secrets=_StubVar(""),
        create_entry=lambda parent, label, var, show=None: created_entries.append(
            label
        ),
    )

    with mock.patch.dict(
        os.environ,
        {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
        clear=True,
    ):
      ui_utils.build_mail_input_frame(stub_tool, fake_ctk)

    label_texts = [
        w.kwargs.get("text") for w in fake_ctk.widgets if w.kind == "CTkLabel"
    ]
    self.assertIn("Cloud", label_texts)
    self.assertIn(
        CLOUD_PROFILES[CloudEnvironment.GCC_HIGH].summary_text, label_texts
    )
    self.assertEqual(created_entries, ["Tenant ID", "Client ID", "Client Secret"])


class ExchangeFeatureGatingTest(unittest.TestCase):
  """Covers disabling Contacts, In-Place Archives, and Group Mailboxes under GCC High."""

  def _make_checkbox_tool(self):
    return types.SimpleNamespace(
        adv_frame=object(),
        scan_contact=_StubVar(True),
        scan_calendar=_StubVar(True),
        scan_email=_StubVar(True),
        scan_encrypted_email=_StubVar(False),
        scan_in_place_archives=_StubVar(True),
        scan_shared_mail_boxes=_StubVar(True),
        scan_group_mail_boxes=_StubVar(True),
    )

  def test_commercial_keeps_contacts_and_archives_enabled_without_note(self):
    fake_ctk = _FakeCtk()
    with mock.patch.dict(
        os.environ,
        {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.COMMERCIAL.value},
        clear=True,
    ):
      ui_utils.build_eo_resource_checkbox_list(
          self._make_checkbox_tool(), fake_ctk
      )

    checkboxes = {
        w.kwargs["text"]: w.kwargs.get("state", "normal")
        for w in fake_ctk.widgets
        if w.kind == "CTkCheckBox"
    }
    self.assertEqual(checkboxes["Contacts"], "normal")
    self.assertEqual(checkboxes["In-Place Archives"], "normal")
    self.assertEqual(checkboxes["Group Mailboxes"], "normal")
    self.assertEqual(checkboxes["Emails"], "disabled")

    label_texts = [
        w.kwargs.get("text") for w in fake_ctk.widgets if w.kind == "CTkLabel"
    ]
    self.assertNotIn(
        CLOUD_PROFILES[CloudEnvironment.GCC_HIGH].unavailable_data_note,
        label_texts,
    )

  def test_gcc_high_disables_contacts_and_archives_and_shows_note(self):
    fake_ctk = _FakeCtk()
    with mock.patch.dict(
        os.environ,
        {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
        clear=True,
    ):
      ui_utils.build_eo_resource_checkbox_list(
          self._make_checkbox_tool(), fake_ctk
      )

    checkboxes = {
        w.kwargs["text"]: w.kwargs.get("state", "normal")
        for w in fake_ctk.widgets
        if w.kind == "CTkCheckBox"
    }
    self.assertEqual(checkboxes["Contacts"], "disabled")
    self.assertEqual(checkboxes["In-Place Archives"], "disabled")
    self.assertEqual(checkboxes["Calendars"], "normal")
    self.assertEqual(checkboxes["Encrypted Emails"], "normal")
    self.assertEqual(checkboxes["Shared Mails"], "normal")
    self.assertEqual(checkboxes["Group Mailboxes"], "disabled")

    label_texts = [
        w.kwargs.get("text") for w in fake_ctk.widgets if w.kind == "CTkLabel"
    ]
    self.assertIn(
        CLOUD_PROFILES[CloudEnvironment.GCC_HIGH].unavailable_data_note,
        label_texts,
    )

  def test_setup_variables_defaults_follow_cloud_capabilities(self):
    fake_ctk = _FakeCtk()
    with (
        mock.patch.object(exchange_online_ui, "ctk", fake_ctk),
        mock.patch.object(ui_utils, "ctk", fake_ctk),
        mock.patch.dict(
            os.environ,
            {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
            clear=True,
        ),
    ):
      tool = exchange_online_ui.MigrationEstimatorTool.__new__(
          exchange_online_ui.MigrationEstimatorTool
      )
      tool.setup_variables()

    self.assertFalse(tool.scan_contact.get())
    self.assertFalse(tool.scan_in_place_archives.get())
    self.assertFalse(tool.scan_group_mail_boxes.get())
    self.assertTrue(tool.scan_shared_mail_boxes.get())
    self.assertTrue(tool.scan_email.get())
    self.assertTrue(tool.scan_calendar.get())

  def test_get_scan_configuration_forces_unsupported_options_off(self):
    fake_ctk = _FakeCtk()
    tool = exchange_online_ui.MigrationEstimatorTool.__new__(
        exchange_online_ui.MigrationEstimatorTool
    )
    with (
        mock.patch.object(exchange_online_ui, "ctk", fake_ctk),
        mock.patch.object(ui_utils, "ctk", fake_ctk),
        mock.patch.dict(
            os.environ,
            {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.COMMERCIAL.value},
            clear=True,
        ),
    ):
      tool.setup_variables()
      tool.tenant_id.set("tid")
      tool.client_ids.set("cid")
      tool.client_secrets.set("secret")
      commercial_cfg = tool._get_scan_configuration()

    self.assertTrue(commercial_cfg.scan_contact)
    self.assertTrue(commercial_cfg.scan_in_place_archives)
    self.assertTrue(commercial_cfg.scan_group_mail_boxes)

    # Even if UI vars were True, GCC High forces unsupported flags to False.
    tool.scan_contact.set(True)
    tool.scan_in_place_archives.set(True)
    tool.scan_group_mail_boxes.set(True)
    with mock.patch.dict(
        os.environ,
        {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
        clear=True,
    ):
      gcc_cfg = tool._get_scan_configuration()

    self.assertFalse(gcc_cfg.scan_contact)
    self.assertFalse(gcc_cfg.scan_in_place_archives)
    self.assertFalse(gcc_cfg.scan_group_mail_boxes)
    self.assertTrue(gcc_cfg.scan_shared_mail_boxes)
    self.assertTrue(gcc_cfg.scan_email)
    self.assertTrue(gcc_cfg.scan_calendar)

  def test_calculate_migration_batches_respects_scan_group_mail_boxes(self):
    for enabled in (False, True):
      with self.subTest(scan_group_mail_boxes=enabled):
        tool = exchange_online_ui.MigrationEstimatorTool.__new__(
            exchange_online_ui.MigrationEstimatorTool
        )
        tool.eta_min_users = _StubVar(1)
        tool.eta_max_users = _StubVar(10)
        tool.parallel_batches = _StubVar(1)
        tool.eta_max_batches = _StubVar(5)
        tool.log_msg = mock.Mock()
        tool.format_eta = lambda hours: f"{hours:.1f}h"
        tool._get_scan_configuration = mock.Mock(
            return_value=types.SimpleNamespace(
                scan_in_place_archives=False,
                scan_group_mail_boxes=enabled,
            )
        )
        factory = mock.Mock()
        for getter in (
            factory.get_in_place_archive_estimator,
            factory.get_shared_mailbox_estimator,
            factory.get_group_mailbox_estimator,
        ):
          getter.return_value = mock.Mock(
              calculate_migration_eta=mock.Mock(return_value=0.0)
          )
        tool.factory = factory

        df = pd.DataFrame([
            {
                "User": "alice@contoso.us",
                "Email Count": 100,
                "Encrypted Email Count": 0,
                "Contact Count": 0,
                "Event Count": 10,
                "In Place Archive Count": 0,
                "Shared Mail Count": 0,
                "Group Post Count": 50,
                "Group Thread Count": 5,
            }
        ])
        _, batches, _, _ = tool.calculate_migration_batches(df)

        self.assertEqual(len(batches), 1)
        if enabled:
          factory.get_group_mailbox_estimator.assert_called_once_with(
              hard_reset=True
          )
        else:
          factory.get_group_mailbox_estimator.assert_not_called()

  def test_execute_migration_scan_logs_active_cloud_environment(self):
    logs = []
    tool = exchange_online_ui.MigrationEstimatorTool.__new__(
        exchange_online_ui.MigrationEstimatorTool
    )
    tool.log_msg = logs.append
    tool.ui_update = mock.Mock()

    with (
        mock.patch.dict(
            os.environ,
            {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
            clear=True,
        ),
        mock.patch.object(
            exchange_online_ui,
            "ResourceMonitor",
            side_effect=RuntimeError("stop-early"),
        ),
    ):
      tool.execute_migration_scan()

    self.assertIn(
        f"Cloud Environment: {CLOUD_PROFILES[CloudEnvironment.GCC_HIGH].summary_text}",
        logs,
    )


class ExchangeIpaEtaGuardTest(unittest.TestCase):
  """Verifies In-Place Archive estimator is skipped when disabled in config."""

  def _make_tool(self, scan_in_place_archives: bool):
    tool = exchange_online_ui.MigrationEstimatorTool.__new__(
        exchange_online_ui.MigrationEstimatorTool
    )
    tool.eta_min_users = _StubVar(1)
    tool.eta_max_users = _StubVar(10)
    tool.parallel_batches = _StubVar(1)
    tool.eta_max_batches = _StubVar(5)
    tool.log_msg = mock.Mock()
    tool.format_eta = lambda hours: f"{hours:.1f}h"
    tool._get_scan_configuration = mock.Mock(
        return_value=mock.Mock(scan_in_place_archives=scan_in_place_archives)
    )

    factory = mock.Mock()
    ipa_estimator = mock.Mock()
    ipa_estimator.calculate_migration_eta.return_value = 4.0
    shared_estimator = mock.Mock()
    shared_estimator.calculate_migration_eta.return_value = 0.0
    group_estimator = mock.Mock()
    group_estimator.calculate_migration_eta.return_value = 0.0
    factory.get_in_place_archive_estimator.return_value = ipa_estimator
    factory.get_shared_mailbox_estimator.return_value = shared_estimator
    factory.get_group_mailbox_estimator.return_value = group_estimator
    tool.factory = factory
    return tool, factory, ipa_estimator

  def _make_sample_df(self):
    return pd.DataFrame([
        {
            "User": "alice@contoso.us",
            "Email Count": 100,
            "Encrypted Email Count": 0,
            "Contact Count": 0,
            "Event Count": 10,
            "In Place Archive Count": 0,
            "Shared Mail Count": 0,
            "Group Post Count": 0,
            "Group Thread Count": 0,
        }
    ])

  def test_skips_ipa_estimator_when_scan_in_place_archives_disabled(self):
    tool, factory, ipa_estimator = self._make_tool(scan_in_place_archives=False)

    _, batches, _, _ = tool.calculate_migration_batches(self._make_sample_df())

    self.assertEqual(len(batches), 1)
    factory.get_in_place_archive_estimator.assert_not_called()
    ipa_estimator.calculate_migration_eta.assert_not_called()

  def test_uses_ipa_estimator_when_scan_in_place_archives_enabled(self):
    tool, factory, ipa_estimator = self._make_tool(scan_in_place_archives=True)

    _, batches, _, _ = tool.calculate_migration_batches(self._make_sample_df())

    self.assertEqual(len(batches), 1)
    factory.get_in_place_archive_estimator.assert_called_once_with(
        use_delta_api=True,
        hard_reset=False,
        use_for_eta_calc=True,
    )
    self.assertGreater(ipa_estimator.calculate_migration_eta.call_count, 0)


if __name__ == "__main__":
  unittest.main()
