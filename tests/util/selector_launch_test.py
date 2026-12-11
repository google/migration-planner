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

"""Unit and security tests for migration_planner.launch_workload cwd pinning."""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import migration_planner
from ui.chats_ui import ChatMigrationEstimatorTool
from ui.exchange_online_ui import MigrationEstimatorTool


class SelectorLaunchTest(unittest.TestCase):

  def test_go_back_to_selector_pins_cwd_to_repo_root(self):
    repo_root = os.path.dirname(os.path.abspath(migration_planner.__file__))
    expected_selector = os.path.join(repo_root, "migration_planner.py")

    for cls in (MigrationEstimatorTool, ChatMigrationEstimatorTool):
      stub = cls.__new__(cls)
      stub.destroy = mock.Mock()
      with mock.patch.object(subprocess, "Popen") as mock_popen:
        stub.go_back_to_selector()
        mock_popen.assert_called_once()
        args, kwargs = mock_popen.call_args
        self.assertEqual(args[0], [sys.executable, expected_selector])
        self.assertEqual(kwargs.get("cwd"), repo_root)
        stub.destroy.assert_called_once()

  def test_allowlisted_workloads_pass_cwd_current_dir(self):
    expected_dir = os.path.dirname(os.path.abspath(migration_planner.__file__))
    expected_map = {
        "Exchange": "scripts.exchange_online",
        "Chat": "scripts.chats",
        "Files": "scripts.files",
    }
    for selection, module_name in expected_map.items():
      with mock.patch.object(subprocess, "Popen") as mock_popen:
        migration_planner.launch_workload(selection)
        mock_popen.assert_called_once_with(
            [sys.executable, "-m", module_name],
            cwd=expected_dir,
        )

  def test_unknown_selection_is_rejected(self):
    with mock.patch.object(subprocess, "Popen") as mock_popen:
      res = migration_planner.launch_workload("Exchange; rm -rf /")
      self.assertIsNone(res)
      mock_popen.assert_not_called()

  def test_planted_scripts_in_alternate_cwd_cannot_shadow_repo(self):
    """A decoy scripts/ package in the caller's cwd shadows the repo unless cwd is pinned.

    Runs `python -m`-equivalent module resolution twice: with the decoy folder
    as cwd (the pre-fix behaviour, proving the attack is real), then with the
    cwd that launch_workload() actually passes to subprocess.Popen.
    """
    repo_root = Path(migration_planner.__file__).resolve().parent
    probe = (
        "import importlib.util, pathlib; "
        "spec = importlib.util.find_spec('scripts.files'); "
        "print(pathlib.Path(spec.origin).resolve())"
    )

    def resolved_origin(cwd):
      proc = subprocess.run(
          [sys.executable, "-c", probe],
          cwd=str(cwd),
          capture_output=True,
          text=True,
          check=True,
      )
      return Path(proc.stdout.strip())

    with tempfile.TemporaryDirectory() as decoy_dir:
      decoy_scripts = Path(decoy_dir) / "scripts"
      decoy_scripts.mkdir()
      (decoy_scripts / "__init__.py").write_text("", encoding="utf-8")
      (decoy_scripts / "files.py").write_text(
          "raise RuntimeError('DECOY_EXECUTED')\n", encoding="utf-8"
      )

      # Negative control: without the fix, the decoy wins.
      self.assertEqual(
          resolved_origin(decoy_dir), (decoy_scripts / "files.py").resolve()
      )

      # With the fix: the cwd launch_workload() passes resolves the repo module.
      with mock.patch.object(subprocess, "Popen") as mock_popen:
        migration_planner.launch_workload("Files")
      pinned_cwd = mock_popen.call_args.kwargs["cwd"]
      self.assertEqual(
          resolved_origin(pinned_cwd), (repo_root / "scripts" / "files.py").resolve()
      )


class WorkloadStartupOrderTest(unittest.TestCase):
  """The lockfile check runs before a workload imports third-party packages."""

  _THIRD_PARTY = (
      "aiohttp",
      "certifi",
      "customtkinter",
      "pandas",
      "requests",
      "truststore",
      "urllib3",
  )

  def test_blocked_startup_imports_no_third_party_packages(self):
    repo_root = Path(migration_planner.__file__).resolve().parent
    for module_name in migration_planner._WORKLOAD_MODULES.values():
      with self.subTest(module=module_name):
        # Stands in for a failed check: run_startup_check() exits with 2.
        probe = (
            "import importlib, sys\n"
            "from util import dependency_guard\n"
            "def blocked():\n"
            "  raise SystemExit(2)\n"
            "dependency_guard.run_startup_check = blocked\n"
            f"module = importlib.import_module({module_name!r})\n"
            "try:\n"
            "  module.main()\n"
            "except SystemExit as exc:\n"
            "  print('exit', exc.code)\n"
            f"loaded = [n for n in {self._THIRD_PARTY!r} if n in sys.modules]\n"
            "loaded += [n for n in sys.modules if n == 'ui' or n.startswith('ui.')]\n"
            "print('loaded', sorted(loaded))\n"
        )
        proc = subprocess.run(
            [sys.executable, "-c", probe],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertEqual(proc.stdout.splitlines(), ["exit 2", "loaded []"])


if __name__ == "__main__":
  unittest.main()
