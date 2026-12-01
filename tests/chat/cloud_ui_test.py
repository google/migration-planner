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

"""Tests for Chat & Teams UI cloud banner and scan startup logging.

Run with:
  python3 -m unittest tests.chat.cloud_ui_test -v
"""

import os
import unittest
from unittest import mock

from ui import chats_ui
from ui import utils as ui_utils
from util.cloud_environment import (
    CLOUD_ENVIRONMENT_ENV_VAR,
    CLOUD_PROFILES,
    CloudEnvironment,
)


class _StubVar:
  """Minimal stand-in for CTk StringVar."""

  def __init__(self, value=""):
    self._value = value

  def get(self):
    return self._value


class _RecordingWidget:
  """Records widget constructor kwargs and ignores Tk layout calls."""

  def __init__(self, kind, parent, **kwargs):
    self.kind = kind
    self.parent = parent
    self.kwargs = kwargs

  def pack(self, **kwargs):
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

  def CTkLabel(self, parent, **kwargs):
    return self._make("CTkLabel", parent, **kwargs)


class ChatCloudUiTest(unittest.TestCase):
  """Covers the Cloud row and active cloud logging in the Chat planner."""

  def test_auth_inputs_renders_cloud_row_before_credentials(self):
    for cloud_env in CloudEnvironment:
      with self.subTest(cloud=cloud_env.value):
        fake_ctk = _FakeCtk()
        created_entries = []
        chat_tool = chats_ui.ChatMigrationEstimatorTool.__new__(
            chats_ui.ChatMigrationEstimatorTool
        )
        chat_tool.tenant_id = _StubVar("")
        chat_tool.client_ids = _StubVar("")
        chat_tool.client_secrets = _StubVar("")
        chat_tool.create_entry = (
            lambda parent, label, var, show=None: created_entries.append(label)
        )

        with (
            mock.patch.object(chats_ui, "ctk", fake_ctk),
            mock.patch.dict(
                os.environ,
                {CLOUD_ENVIRONMENT_ENV_VAR: cloud_env.value},
                clear=True,
            ),
        ):
          chat_tool._build_auth_inputs(object())

        label_texts = [
            w.kwargs.get("text")
            for w in fake_ctk.widgets
            if w.kind == "CTkLabel"
        ]
        self.assertIn("Cloud", label_texts)
        self.assertIn(CLOUD_PROFILES[cloud_env].summary_text, label_texts)
        self.assertIn(ui_utils.CLOUD_CHANGE_HINT, label_texts)
        self.assertEqual(
            created_entries, ["Tenant ID", "Client ID", "Client Secret"]
        )

  def test_execute_migration_scan_logs_active_cloud_environment(self):
    logs = []
    chat_tool = chats_ui.ChatMigrationEstimatorTool.__new__(
        chats_ui.ChatMigrationEstimatorTool
    )
    chat_tool.log_msg = logs.append
    chat_tool.ui_update = mock.Mock()

    with (
        mock.patch.dict(
            os.environ,
            {CLOUD_ENVIRONMENT_ENV_VAR: CloudEnvironment.GCC_HIGH.value},
            clear=True,
        ),
        mock.patch.object(
            chats_ui,
            "ResourceMonitor",
            side_effect=RuntimeError("stop-early"),
        ),
    ):
      chat_tool.execute_migration_scan()

    self.assertIn(
        f"Cloud Environment: {CLOUD_PROFILES[CloudEnvironment.GCC_HIGH].summary_text}",
        logs,
    )


if __name__ == "__main__":
  unittest.main()
