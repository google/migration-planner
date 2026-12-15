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

import ui.utils as ui_utils
from util import provenance
from util import redactor
from util import run_logger


class RunLoggerTest(unittest.TestCase):

  def setUp(self):
    redactor.clear_registered()
    run_logger.end_run()
    self._reset_startup_capture()

  def tearDown(self):
    run_logger.end_run()
    self._reset_startup_capture()
    redactor.clear_registered()

  def _reset_startup_capture(self):
    for name in run_logger.COMPONENT_LOGGER_NAMES:
      logging.getLogger(name).removeFilter(run_logger._startup_recorder)
    run_logger._startup_records.clear()
    run_logger._startup_capture_active = False
    run_logger._startup_capture_finished = False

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

  def test_cleanup_local_data_only_removes_planner_logs_and_extra_files(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      logs_dir = os.path.join(tmpdir, "appdata_logs")
      legacy_dir = os.path.join(tmpdir, "logs")
      cert_cache = os.path.join(tmpdir, "certificate")
      outputs_dir = os.path.join(tmpdir, "outputs")
      os.makedirs(logs_dir)
      os.makedirs(legacy_dir)
      os.makedirs(cert_cache)
      os.makedirs(outputs_dir)

      planner_legacy = os.path.join(legacy_dir, "files_20260501_120000.log")
      unrelated_log = os.path.join(legacy_dir, "other.log")
      unrelated_txt = os.path.join(legacy_dir, "readme.txt")
      audit_file = os.path.join(outputs_dir, "audit_events.jsonl")
      cert_pfx = os.path.join(cert_cache, "passkey.pfx")
      for path, payload in (
          (planner_legacy, b"legacy"),
          (unrelated_log, b"keep"),
          (unrelated_txt, b"keep"),
          (audit_file, b"{}\n"),
          (cert_pfx, b"pfx"),
      ):
        with open(path, "wb") as f:
          f.write(payload)

      redactor.register_secret("cleanup-secret-123")
      redactor.register_context(users=["cleanup@contoso.onmicrosoft.com"])

      with (
          mock.patch.object(run_logger, "LOGS_DIR", logs_dir),
          mock.patch("os.path.abspath", side_effect=lambda p: legacy_dir if p == "logs" else os.path.normpath(os.path.join(tmpdir, p))),
      ):
        log_path = run_logger.start_run("exchange")
        run_logger.log("line 1")
        counts = run_logger.cleanup_local_data(
            logs_dir=logs_dir,
            include_legacy_logs=True,
            extra_files=(audit_file,),
        )

      self.assertEqual(counts["log_files"], 3)
      self.assertEqual(counts["cache_dirs"], 0)
      self.assertEqual(redactor.sanitize_secrets("cleanup-secret-123"), "cleanup-secret-123")
      self.assertEqual(
          redactor.sanitize_pii("cleanup@contoso.onmicrosoft.com cleanup"),
          "<USER> cleanup",
      )
      self.assertFalse(os.path.exists(log_path))
      self.assertFalse(os.path.exists(planner_legacy))
      self.assertFalse(os.path.exists(audit_file))
      self.assertTrue(os.path.exists(unrelated_log))
      self.assertTrue(os.path.exists(unrelated_txt))
      self.assertTrue(os.path.exists(cert_pfx))

  def test_export_to_streams_and_preserves_windows_crlf_without_doubling(self):
    redactor.register_context(users=["alice@contoso.onmicrosoft.com"])
    with tempfile.TemporaryDirectory() as tmpdir:
      logs_dir = os.path.join(tmpdir, "logs")
      with (
          mock.patch.object(run_logger, "LOGS_DIR", logs_dir),
          mock.patch.object(run_logger, "_EXPORT_CHUNK_BYTES", 7),
      ):
        log_path = run_logger.start_run("files")
        # Force explicit CRLF bytes with multi-byte UTF-8 across small chunk boundaries.
        run_logger._active_handler.acquire()
        try:
          os.write(
              run_logger._active_handler.stream.fileno(),
              "Line one café alice@contoso.onmicrosoft.com\r\nLine two ✓\r\n".encode("utf-8"),
          )
        finally:
          run_logger._active_handler.release()

        pii_path = os.path.join(tmpdir, "export_pii.log")
        raw_path = os.path.join(tmpdir, "export_raw.log")
        run_logger.export_to(pii_path, redact_pii=True)
        run_logger.export_to(raw_path, redact_pii=False)
        run_logger.end_run()
        self.assertTrue(os.path.exists(log_path))

      with open(pii_path, "rb") as f:
        pii_bytes = f.read()
      with open(raw_path, "rb") as f:
        raw_bytes = f.read()

      self.assertNotIn(b"\r\r\n", pii_bytes)
      self.assertNotIn(b"\r\r\n", raw_bytes)
      self.assertIn(b"\r\n", pii_bytes)
      self.assertIn("café <USER>\r\nLine two ✓\r\n".encode("utf-8"), pii_bytes)
      self.assertIn("café alice@contoso.onmicrosoft.com\r\n".encode("utf-8"), raw_bytes)

  def test_storage_tls_and_cleanup_warnings_reach_the_run_log(self):
    for name in ("util.local_storage", "util.tls", "util.legacy_cleanup"):
      self.assertIn(name, run_logger.COMPONENT_LOGGER_NAMES)
    with tempfile.TemporaryDirectory() as tmpdir:
      with mock.patch.object(run_logger, "LOGS_DIR", os.path.join(tmpdir, "logs")):
        path = run_logger.start_run("files")
        try:
          logging.getLogger("util.local_storage").warning("storage-warning-marker")
          logging.getLogger("util.tls").warning("tls-warning-marker")
          logging.getLogger("util.legacy_cleanup").warning("cleanup-warning-marker")
        finally:
          run_logger.end_run()
        with open(path, encoding="utf-8") as handle:
          content = handle.read()
    for marker in ("storage-warning-marker", "tls-warning-marker", "cleanup-warning-marker"):
      self.assertIn(marker, content)

  def test_startup_warnings_are_written_into_each_run_log(self):
    tls_logger = logging.getLogger("util.tls")
    cleanup_logger = logging.getLogger("util.legacy_cleanup")
    handlers_before = list(tls_logger.handlers)
    with tempfile.TemporaryDirectory() as tmpdir:
      with mock.patch.object(run_logger, "LOGS_DIR", os.path.join(tmpdir, "logs")):
        tls_logger.warning("before-capture-marker")
        run_logger.capture_startup_logs()
        run_logger.capture_startup_logs()
        # No handler is added, so start-up warnings still reach the terminal.
        self.assertEqual(tls_logger.handlers, handlers_before)
        tls_logger.warning("startup-tls-marker client_secret=hunter2hunter2")
        cleanup_logger.warning("startup-cleanup-marker")
        cleanup_logger.info("startup-info-marker")

        first = run_logger.start_run("chat")
        tls_logger.warning("during-first-run-marker")
        second = run_logger.start_run("chat")
        run_logger.end_run()
        with open(first, encoding="utf-8") as handle:
          first_log = handle.read()
        with open(second, encoding="utf-8") as handle:
          second_log = handle.read()

    for content in (first_log, second_log):
      self.assertEqual(content.count("startup-tls-marker"), 1)
      self.assertEqual(content.count("startup-cleanup-marker"), 1)
      self.assertNotIn("hunter2hunter2", content)
      self.assertNotIn("before-capture-marker", content)
      self.assertNotIn("startup-info-marker", content)
    self.assertEqual(first_log.count("during-first-run-marker"), 1)
    self.assertNotIn("during-first-run-marker", second_log)
    self.assertNotIn(run_logger._startup_recorder, tls_logger.filters)

  def test_startup_capture_is_bounded_and_ignored_after_first_run(self):
    tls_logger = logging.getLogger("util.tls")
    with tempfile.TemporaryDirectory() as tmpdir:
      with mock.patch.object(run_logger, "LOGS_DIR", os.path.join(tmpdir, "logs")):
        run_logger.capture_startup_logs()
        for index in range(run_logger._MAX_STARTUP_RECORDS + 5):
          tls_logger.warning("bulk-marker-%04d", index)
        self.assertEqual(
            len(run_logger._startup_records), run_logger._MAX_STARTUP_RECORDS
        )
        path = run_logger.start_run("files")
        run_logger.end_run()
        run_logger.capture_startup_logs()
        self.assertNotIn(run_logger._startup_recorder, tls_logger.filters)
        with open(path, encoding="utf-8") as handle:
          content = handle.read()
    self.assertNotIn("bulk-marker-0004", content)
    self.assertIn("bulk-marker-0005", content)
    self.assertIn(f"bulk-marker-{run_logger._MAX_STARTUP_RECORDS + 4:04d}", content)

  def test_entry_points_start_capture_before_trust_store_setup(self):
    repo_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    for rel_path in (
        os.path.join("scripts", "chats.py"),
        os.path.join("scripts", "files.py"),
        os.path.join("scripts", "exchange_online.py"),
    ):
      with self.subTest(path=rel_path):
        with open(os.path.join(repo_root, rel_path), encoding="utf-8") as handle:
          source = handle.read()
        check = source.index("dependency_guard.run_startup_check()")
        capture = source.index("run_logger.capture_startup_logs()")
        trust_store = source.index("configure_os_truststore()")
        self.assertLess(check, capture)
        self.assertLess(capture, trust_store)

  def test_component_loggers_keep_propagate_and_restore_level_on_end_run(self):
    comp_logger = logging.getLogger("util.auth_manager")
    orig_level = comp_logger.level
    orig_propagate = comp_logger.propagate
    root_logger = logging.getLogger()
    orig_root_level = root_logger.level

    captured = []

    class _CaptureHandler(logging.Handler):

      def emit(self, record):
        captured.append((record.name, record.levelno, record.getMessage()))

    root_handler = _CaptureHandler()
    root_logger.addHandler(root_handler)
    root_logger.setLevel(logging.DEBUG)
    comp_logger.setLevel(logging.DEBUG)
    comp_logger.propagate = True

    try:
      with tempfile.TemporaryDirectory() as tmpdir:
        with mock.patch.object(run_logger, "LOGS_DIR", tmpdir):
          log_path = run_logger.start_run("chat")
          self.assertTrue(comp_logger.propagate)
          self.assertEqual(comp_logger.level, logging.DEBUG)
          comp_logger.debug("debug detail")
          comp_logger.info("info detail")
          run_logger.end_run()

          with open(log_path, "r", encoding="utf-8") as f:
            run_text = f.read()

      self.assertIn(("util.auth_manager", logging.DEBUG, "debug detail"), captured)
      self.assertEqual(
          captured.count(("util.auth_manager", logging.INFO, "info detail")), 1
      )
      self.assertIn("info detail", run_text)
      self.assertEqual(comp_logger.level, logging.DEBUG)
      self.assertNotIn(run_logger._forwarding_handler, comp_logger.handlers)
    finally:
      root_logger.removeHandler(root_handler)
      root_logger.setLevel(orig_root_level)
      comp_logger.setLevel(orig_level)
      comp_logger.propagate = orig_propagate

  def test_component_loggers_capture_info_at_default_notset_and_warning_root(self):
    comp_logger = logging.getLogger("util.auth_manager")
    orig_level = comp_logger.level
    orig_propagate = comp_logger.propagate
    root_logger = logging.getLogger()
    orig_root_level = root_logger.level

    root_captured = []

    class _RootCapture(logging.Handler):

      def emit(self, record):
        root_captured.append((record.name, record.levelno, record.getMessage()))

    root_handler = _RootCapture()
    root_logger.addHandler(root_handler)
    root_logger.setLevel(logging.WARNING)
    comp_logger.setLevel(logging.NOTSET)
    comp_logger.propagate = True

    try:
      with tempfile.TemporaryDirectory() as tmpdir:
        with mock.patch.object(run_logger, "LOGS_DIR", tmpdir):
          log_path = run_logger.start_run("files")
          self.assertEqual(comp_logger.level, logging.INFO)
          comp_logger.info("auth token acquired")
          comp_logger.warning("transient warning")
          run_logger.end_run()

          with open(log_path, "r", encoding="utf-8") as f:
            run_text = f.read()

      self.assertIn("auth token acquired", run_text)
      self.assertIn("transient warning", run_text)
      self.assertEqual(comp_logger.level, logging.NOTSET)
      # Root handler (WARNING) must only receive the warning once, never duplicated by run_logger.
      self.assertEqual(
          root_captured.count(("util.auth_manager", logging.WARNING, "transient warning")),
          1,
      )
    finally:
      root_logger.removeHandler(root_handler)
      root_logger.setLevel(orig_root_level)
      comp_logger.setLevel(orig_level)
      comp_logger.propagate = orig_propagate

  def test_ui_log_controls_mixin_and_setup_variables_wiring(self):
    from ui import chats_ui, exchange_online_ui, files_ui

    class _FakeBoolVar:

      def __init__(self, value=False):
        self._val = value

      def get(self):
        return self._val

    class _FakeWidget:

      def __init__(self, *args, **kwargs):
        self.args = args
        self.kwargs = kwargs
        self.destroyed = False

      def pack(self, **kwargs):
        pass

      def destroy(self):
        self.destroyed = True

    class _DummyThread:

      def __init__(self, target=None, daemon=None):
        self._target = target

      def start(self):
        if self._target:
          self._target()

    fake_ctk = mock.Mock()
    fake_ctk.BooleanVar.side_effect = lambda value=False: _FakeBoolVar(value=value)
    fake_ctk.StringVar.side_effect = lambda value="": mock.Mock(get=lambda: value)
    fake_ctk.IntVar.side_effect = lambda value=0: mock.Mock(get=lambda: value)
    fake_ctk.DoubleVar.side_effect = lambda value=0.0: mock.Mock(get=lambda: value)
    fake_ctk.CTkButton.side_effect = lambda *a, **kw: _FakeWidget(*a, **kw)
    fake_ctk.CTkCheckBox.side_effect = lambda *a, **kw: _FakeWidget(*a, **kw)

    for ui_cls in (
        exchange_online_ui.MigrationEstimatorTool,
        files_ui.FileMigrationEstimatorTool,
        chats_ui.ChatMigrationEstimatorTool,
    ):
      self.assertTrue(issubclass(ui_cls, ui_utils.LogControlsMixin))
      inst = ui_cls.__new__(ui_cls)
      inst.footer = mock.Mock()
      inst.log_msg = mock.Mock()
      with mock.patch.multiple(
          ui_utils,
          ctk=fake_ctk,
          threading=mock.Mock(Thread=_DummyThread),
      ), mock.patch.object(exchange_online_ui, "ctk", fake_ctk), mock.patch.object(
          files_ui, "ctk", fake_ctk
      ), mock.patch.object(
          chats_ui, "ctk", fake_ctk
      ):
        ui_cls.setup_variables(inst)
        self.assertTrue(inst.redact_pii_on_export.get())
        inst._mount_export_log_controls()
        inst._mount_cleanup_button()
        self.assertIsNotNone(inst.btn_export_logs)
        self.assertIsNotNone(inst.chk_redact_pii)
        self.assertIsNotNone(inst.btn_cleanup_data)

        with (
            mock.patch.object(
                ui_utils.filedialog,
                "asksaveasfilename",
                return_value="/tmp/support_bundle.zip",
            ),
            mock.patch.object(provenance, "export_support_bundle") as mock_export,
        ):
          inst.export_support_bundle()
          mock_export.assert_called_once_with(
              "/tmp/support_bundle.zip",
              manifest_path=None,
              redact_pii=True,
              workload="unknown",
              execution_mode="unknown",
              source="unknown",
              scan_mode=provenance.SCAN_MODE_LIVE,
              watermark=None,
          )

        with (
            mock.patch.object(ui_utils.messagebox, "askyesno", return_value=True),
            mock.patch.object(ui_utils.messagebox, "showinfo"),
            mock.patch.object(run_logger, "cleanup_local_data", return_value={"log_files": 2, "cache_dirs": 0}) as mock_cleanup,
        ):
          inst.cleanup_local_data()
          mock_cleanup.assert_called_once_with()

        inst._clear_log_footer_controls()
        self.assertIsNone(inst.btn_export_logs)
        self.assertIsNone(inst.chk_redact_pii)
        self.assertIsNone(inst.btn_cleanup_data)

  def test_atomic_log_creation_retries_on_existing_file_and_dangling_symlink(self):
    fixed_dt = mock.Mock()
    fixed_dt.strftime.return_value = "20261210_120000"
    with tempfile.TemporaryDirectory() as tmpdir:
      first_path = os.path.join(tmpdir, "files_20261210_120000.log")
      second_path = os.path.join(tmpdir, "files_20261210_120000_1.log")
      expected_path = os.path.join(tmpdir, "files_20261210_120000_2.log")

      with open(first_path, "w", encoding="utf-8") as f:
        f.write("existing run log\n")

      dangling_target = os.path.join(tmpdir, "should_never_be_created.txt")
      if os.name == "posix":
        os.symlink(dangling_target, second_path)
      else:
        with open(second_path, "w", encoding="utf-8") as f:
          f.write("existing second run log\n")

      with (
          mock.patch.object(run_logger, "LOGS_DIR", tmpdir),
          mock.patch.object(run_logger, "datetime") as mock_datetime,
      ):
        mock_datetime.now.return_value = fixed_dt
        log_path = run_logger.start_run("files")
        run_logger.log("fresh run entry")
        run_logger.end_run()

      self.assertEqual(log_path, expected_path)
      self.assertFalse(os.path.exists(dangling_target))
      with open(first_path, "r", encoding="utf-8") as f:
        self.assertEqual(f.read(), "existing run log\n")
      with open(expected_path, "r", encoding="utf-8") as f:
        self.assertIn("fresh run entry", f.read())
      if os.name == "posix":
        self.assertEqual(stat.S_IMODE(os.stat(expected_path).st_mode), 0o600)

  def test_start_run_falls_back_to_stderr_when_logs_dir_is_symlink(self):
    if os.name != "posix":
      self.skipTest("Symlink directory test requires POSIX")
    stderr_buf = io.StringIO()
    with tempfile.TemporaryDirectory() as tmpdir:
      real_dir = os.path.join(tmpdir, "real_logs")
      os.makedirs(real_dir)
      link_dir = os.path.join(tmpdir, "link_logs")
      os.symlink(real_dir, link_dir)

      with (
          mock.patch.object(run_logger, "LOGS_DIR", link_dir),
          mock.patch("sys.stderr", stderr_buf),
      ):
        log_path = run_logger.start_run("files")
        run_logger.end_run()

      self.assertIsNone(log_path)
      self.assertEqual(os.listdir(real_dir), [])
      self.assertIn("symbolic link", stderr_buf.getvalue())

  def test_start_run_falls_back_to_stderr_when_logs_dir_is_junction(self):
    stderr_buf = io.StringIO()
    with tempfile.TemporaryDirectory() as tmpdir:
      junction_dir = os.path.join(tmpdir, "junction_logs")
      os.makedirs(junction_dir)
      with (
          mock.patch.object(run_logger, "LOGS_DIR", junction_dir),
          mock.patch.object(
              run_logger.file_security.os.path,
              "isjunction",
              side_effect=lambda p: os.fspath(p) == junction_dir,
              create=True,
          ),
          mock.patch("sys.stderr", stderr_buf),
      ):
        log_path = run_logger.start_run("files")
        run_logger.end_run()

      self.assertIsNone(log_path)
      self.assertEqual(os.listdir(junction_dir), [])
      self.assertIn("symbolic link", stderr_buf.getvalue())

  def test_cleanup_local_data_skips_junction_logs_dir(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      junction_dir = os.path.join(tmpdir, "junction_logs")
      os.makedirs(junction_dir)
      log_file = os.path.join(junction_dir, "files_20261215_120000.log")
      with open(log_file, "w", encoding="utf-8") as f:
        f.write("keep me\n")
      with mock.patch.object(
          run_logger.file_security.os.path,
          "isjunction",
          side_effect=lambda p: os.fspath(p) == junction_dir,
          create=True,
      ):
        counts = run_logger.cleanup_local_data(
            logs_dir=junction_dir, include_legacy_logs=False
        )
      self.assertEqual(counts["log_files"], 0)
      self.assertTrue(os.path.exists(log_file))

  def test_export_to_rejects_symlinks_and_enforces_0600_permissions(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      with mock.patch.object(run_logger, "LOGS_DIR", tmpdir):
        run_logger.start_run("files")
        run_logger.log("hello exported log")

        if os.name == "posix":
          real_target = os.path.join(tmpdir, "real_target.log")
          with open(real_target, "w", encoding="utf-8") as f:
            f.write("original content")
          live_link = os.path.join(tmpdir, "live_link.log")
          os.symlink(real_target, live_link)
          with self.assertRaises(OSError):
            run_logger.export_to(live_link)
          with open(real_target, "r", encoding="utf-8") as f:
            self.assertEqual(f.read(), "original content")

          dangling_target = os.path.join(tmpdir, "dangling_target.log")
          dangling_link = os.path.join(tmpdir, "dangling_link.log")
          os.symlink(dangling_target, dangling_link)
          with self.assertRaises(OSError):
            run_logger.export_to(dangling_link)
          self.assertFalse(os.path.exists(dangling_target))

        export_path = os.path.join(tmpdir, "safe_export.log")
        run_logger.export_to(export_path)
        if os.name == "posix":
          self.assertEqual(stat.S_IMODE(os.stat(export_path).st_mode), 0o600)
          # Overwriting an existing file with looser permissions tightens it back to 0600.
          os.chmod(export_path, 0o644)
          run_logger.export_to(export_path)
          self.assertEqual(stat.S_IMODE(os.stat(export_path).st_mode), 0o600)

        run_logger.end_run()


if __name__ == "__main__":
  unittest.main()
