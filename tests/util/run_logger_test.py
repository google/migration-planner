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
"""Unit tests for util.run_logger."""

import io
import logging
import os
import stat
import tempfile
import unittest
from unittest import mock

from util import redactor
from util import run_logger


class RunLoggerTest(unittest.TestCase):

  def setUp(self):
    redactor.clear_registered()
    run_logger.end_run()

  def tearDown(self):
    run_logger.end_run()
    redactor.clear_registered()

  def test_default_logs_dir_is_outside_cwd_and_user_scoped(self):
    path = run_logger.get_default_logs_dir()
    self.assertTrue(path.endswith(os.path.join("MigrationPlanner", "logs")))
    self.assertTrue(os.path.isabs(path))

  def test_file_and_module_logger_redacts_secrets_and_sets_posix_permissions(self):
    redactor.register_secret("super-secret-token-xyz")
    with tempfile.TemporaryDirectory() as tmpdir:
      logs_dir = os.path.join(tmpdir, "nested", "logs")
      with mock.patch.object(run_logger, "LOGS_DIR", logs_dir):
        log_path = run_logger.start_run("files")
        self.assertIsNotNone(log_path)

        run_logger.log("Using token super-secret-token-xyz")
        comp_logger = logging.getLogger("util.auth_manager")
        comp_logger.info("Component secret Bearer abc.def.ghi")

        export_pii_path = os.path.join(tmpdir, "exported_pii.log")
        export_raw_path = os.path.join(tmpdir, "exported_raw.log")
        run_logger.log("Scanning alice@contoso.onmicrosoft.com")
        run_logger.export_to(export_pii_path, redact_pii=True)
        run_logger.export_to(export_raw_path, redact_pii=False)
        run_logger.end_run()

        with open(log_path, "r", encoding="utf-8") as f:
          file_contents = f.read()
        self.assertNotIn("super-secret-token-xyz", file_contents)
        self.assertNotIn("abc.def.ghi", file_contents)
        self.assertIn("Using token <SECRET>", file_contents)
        self.assertIn("Component secret Bearer <SECRET>", file_contents)

        with open(export_pii_path, "r", encoding="utf-8") as f:
          pii_contents = f.read()
        self.assertNotIn("alice@contoso.onmicrosoft.com", pii_contents)
        self.assertIn("<USER>", pii_contents)

        with open(export_raw_path, "r", encoding="utf-8") as f:
          raw_contents = f.read()
        self.assertNotIn("super-secret-token-xyz", raw_contents)
        self.assertIn("alice@contoso.onmicrosoft.com", raw_contents)

        if os.name == "posix":
          self.assertEqual(stat.S_IMODE(os.stat(logs_dir).st_mode), 0o700)
          self.assertEqual(stat.S_IMODE(os.stat(log_path).st_mode), 0o600)

  def test_stderr_fallback_also_redacts_secrets(self):
    redactor.register_secret("fallback-secret-999")
    stderr_buf = io.StringIO()
    with (
        mock.patch.object(run_logger, "LOGS_DIR", "/nonexistent_root/logs"),
        mock.patch.object(
            run_logger, "_open_file_handler", side_effect=OSError("no perms")
        ),
        mock.patch("sys.stderr", stderr_buf),
    ):
      log_path = run_logger.start_run("chat")
      self.assertIsNone(log_path)
      run_logger.log("Leaked fallback-secret-999")
      run_logger.end_run()

    output = stderr_buf.getvalue()
    self.assertNotIn("fallback-secret-999", output)
    self.assertIn("<SECRET>", output)

  def test_cleanup_local_data_removes_logs_and_cache_dirs(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      logs_dir = os.path.join(tmpdir, "logs")
      cert_cache = os.path.join(tmpdir, "certificate")
      os.makedirs(cert_cache)
      with open(os.path.join(cert_cache, "passkey.pfx"), "wb") as f:
        f.write(b"dummy")

      with mock.patch.object(run_logger, "LOGS_DIR", logs_dir):
        log_path = run_logger.start_run("exchange")
        run_logger.log("line 1")
        counts = run_logger.cleanup_local_data(
            logs_dir=logs_dir,
            include_legacy_logs=False,
            cache_dirs=(cert_cache,),
        )

      self.assertEqual(counts["log_files"], 1)
      self.assertEqual(counts["cache_dirs"], 1)
      self.assertFalse(os.path.exists(log_path))
      self.assertFalse(os.path.exists(cert_cache))


if __name__ == "__main__":
  unittest.main()
