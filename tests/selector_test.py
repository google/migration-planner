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

"""Tests for the Migration Planner front-page selector.

Run with:
  python3 -m unittest tests.selector_test -v
"""

import sys
import unittest
from unittest import mock

import migration_planner
from util.cloud_environment import CLOUD_ENVIRONMENT_ENV_VAR, CloudEnvironment


class _StubVar:
  """Minimal stand-in for CTk StringVar / ComboBox in headless tests."""

  def __init__(self, value: str):
    self._value = value

  def get(self) -> str:
    return self._value


class BuildLaunchEnvTest(unittest.TestCase):
  """Covers building the child process environment for the chosen cloud."""

  def test_sets_cloud_env_without_mutating_base_env(self):
    base_env = {"PATH": "/usr/bin", "EXISTING": "keep"}
    launch_env = migration_planner.build_launch_env(
        CloudEnvironment.GCC_HIGH.value, base_env=base_env
    )

    self.assertEqual(launch_env["EXISTING"], "keep")
    self.assertEqual(
        launch_env[CLOUD_ENVIRONMENT_ENV_VAR],
        CloudEnvironment.GCC_HIGH.value,
    )
    self.assertNotIn(CLOUD_ENVIRONMENT_ENV_VAR, base_env)

  def test_normalizes_and_overwrites_existing_cloud_env(self):
    base_env = {CLOUD_ENVIRONMENT_ENV_VAR: "gcc_high"}
    launch_env = migration_planner.build_launch_env(
        "COMMERCIAL", base_env=base_env
    )

    self.assertEqual(
        launch_env[CLOUD_ENVIRONMENT_ENV_VAR],
        CloudEnvironment.COMMERCIAL.value,
    )
    self.assertEqual(base_env[CLOUD_ENVIRONMENT_ENV_VAR], "gcc_high")

  def test_unknown_value_falls_back_to_commercial(self):
    with self.assertLogs("util.cloud_environment", level="WARNING"):
      launch_env = migration_planner.build_launch_env("invalid", base_env={})

    self.assertEqual(
        launch_env[CLOUD_ENVIRONMENT_ENV_VAR],
        CloudEnvironment.COMMERCIAL.value,
    )


class SelectorLaunchTest(unittest.TestCase):
  """Covers workload module dispatch and cloud env propagation on Launch."""

  def _make_stub_app(self, workload: str, cloud: str):
    app = migration_planner.SelectorApp.__new__(migration_planner.SelectorApp)
    app.combobox = _StubVar(workload)
    app.cloud_environment = _StubVar(cloud)
    app.destroy = mock.Mock()
    return app

  def test_launches_each_workload_with_selected_cloud_env(self):
    cases = [
        ("Exchange", "scripts.exchange_online", CloudEnvironment.GCC_HIGH.value),
        ("Chat", "scripts.chats", CloudEnvironment.GCC_HIGH.value),
        ("Files", "scripts.files", CloudEnvironment.COMMERCIAL.value),
    ]
    for workload, expected_module, cloud in cases:
      with self.subTest(workload=workload, cloud=cloud):
        app = self._make_stub_app(workload, cloud)
        with mock.patch("migration_planner.subprocess.Popen") as mock_popen:
          app.launch_selected()

        mock_popen.assert_called_once()
        cmd, kwargs = mock_popen.call_args.args[0], mock_popen.call_args.kwargs
        self.assertEqual(cmd, [sys.executable, "-m", expected_module])
        self.assertEqual(kwargs["env"][CLOUD_ENVIRONMENT_ENV_VAR], cloud)
        app.destroy.assert_called_once_with()

  def test_unknown_workload_does_not_launch_or_destroy(self):
    app = self._make_stub_app("Unknown", CloudEnvironment.GCC_HIGH.value)
    with mock.patch("migration_planner.subprocess.Popen") as mock_popen:
      app.launch_selected()

    mock_popen.assert_not_called()
    app.destroy.assert_not_called()


if __name__ == "__main__":
  unittest.main()
