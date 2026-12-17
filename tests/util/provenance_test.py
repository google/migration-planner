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

"""Unit and security tests for util.provenance and CSV re-import safety."""

from __future__ import annotations

import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import tarfile
import tempfile
import types
import unittest
from unittest import mock
import zipfile

import pandas as pd

from ui import utils as ui_utils
from ui.exchange_online_ui import MigrationEstimatorTool
from ui.files_ui import FileMigrationEstimatorTool
from util import dependency_guard
from util import provenance
from util import redactor
from util import run_logger
from util.utils import ScanConfig


class ProvenanceTest(unittest.TestCase):

  def _ok_dep_result(self) -> dependency_guard.DependencyCheckResult:
    return dependency_guard.DependencyCheckResult(
        status="ok",
        environment_key="linux:3.12",
        in_venv=True,
        expected_count=30,
        matched_count=30,
        missing_packages=(),
        mismatched_packages=(),
        duplicate_packages=(),
        lockfile_sha256="a" * 64,
        manifest_sha256="b" * 64,
        elapsed_ms=42.5,
        record_verification="skipped",
        record_mismatches=(),
        record_elapsed_ms=None,
    )

  def _archival_file(self, td: str, node: str, ref_names: str) -> Path:
    path = Path(td) / "build_archival.txt"
    path.write_text(
        f"# test fixture\nnode: {node}\nref-names: {ref_names}\n", encoding="utf-8"
    )
    return path

  def test_export_subst_commit_sha_and_tag_take_precedence(self):
    fake_sha = "1234567890abcdef" * 2 + "12345678"
    mod = types.SimpleNamespace(TOOL_NAME="migration-planner", TOOL_VERSION="4.3.3")
    with tempfile.TemporaryDirectory() as td:
      archival = self._archival_file(td, fake_sha, "HEAD -> main, tag: v4.4.0")
      info = provenance.resolve_build_info(
          repo_root=Path(td), build_info_module=mod, archival_path=archival
      )
      self.assertEqual(info["commit_sha"], fake_sha)
      self.assertEqual(info["commit_source"], "git_archive_export_subst")
      self.assertEqual(info["version"], "4.4.0")

  def test_hostile_ref_names_are_inert_text(self):
    """Git allows quotes, ';' and '(' in ref names; they must never run as code."""
    fake_sha = "ab" * 20
    hostile = 'HEAD -> x";__import__(\'os\').system(\'calc\');x="'
    mod = types.SimpleNamespace(TOOL_NAME="migration-planner", TOOL_VERSION="4.3.3")
    with tempfile.TemporaryDirectory() as td:
      archival = self._archival_file(td, fake_sha, hostile)
      info = provenance.resolve_build_info(
          repo_root=Path(td), build_info_module=mod, archival_path=archival
      )
      self.assertEqual(info["commit_sha"], fake_sha)
      self.assertEqual(info["version"], "4.3.3")  # No 'tag:' entry, so unchanged.
    # The export-subst placeholders must stay out of importable Python modules.
    repo_root = Path(os.path.abspath(provenance.__file__)).parent.parent
    build_info_src = (repo_root / "util" / "_build_info.py").read_text(encoding="utf-8")
    self.assertNotIn("$Format:", build_info_src)
    gitattributes = (repo_root / ".gitattributes").read_text(encoding="utf-8")
    for line in gitattributes.splitlines():
      if "export-subst" in line and not line.lstrip().startswith("#"):
        self.assertFalse(line.split()[0].endswith(".py"), line)

  @unittest.skipUnless(shutil.which("git"), "git is not installed")
  def test_git_archive_expands_archival_file(self):
    """End to end: `git archive` fills in build_archival.txt via .gitattributes."""
    repo_root = Path(os.path.abspath(provenance.__file__)).parent.parent
    git = [
        "git", "-c", "user.name=Test", "-c", "user.email=test@example.com",
        "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false",
    ]
    with tempfile.TemporaryDirectory() as td:
      work = Path(td) / "repo"
      (work / "util").mkdir(parents=True)
      shutil.copy(repo_root / ".gitattributes", work / ".gitattributes")
      shutil.copy(repo_root / "util" / "build_archival.txt", work / "util" / "build_archival.txt")
      subprocess.run(git + ["init", "-q"], cwd=work, check=True)
      subprocess.run(git + ["add", "-A"], cwd=work, check=True)
      subprocess.run(git + ["commit", "-q", "--no-verify", "-m", "t"], cwd=work, check=True)
      subprocess.run(git + ["tag", "v9.8.7"], cwd=work, check=True)
      head = subprocess.run(
          git + ["rev-parse", "HEAD"], cwd=work, check=True, capture_output=True, text=True
      ).stdout.strip()
      tar_bytes = subprocess.run(
          git + ["archive", "--format=tar", "HEAD", "util/build_archival.txt"],
          cwd=work, check=True, capture_output=True,
      ).stdout
      with tarfile.open(fileobj=io.BytesIO(tar_bytes)) as tf:
        expanded = tf.extractfile("util/build_archival.txt").read()
      archival = Path(td) / "expanded.txt"
      archival.write_bytes(expanded)
      info = provenance.resolve_build_info(repo_root=Path(td), archival_path=archival)
      self.assertEqual(info["commit_sha"], head)
      self.assertEqual(info["commit_source"], "git_archive_export_subst")
      self.assertEqual(info["version"], "9.8.7")

  def test_git_head_loose_ref_packed_refs_detached_and_missing(self):
    unexpanded = types.SimpleNamespace(TOOL_NAME="migration-planner", TOOL_VERSION="4.3.3")
    sha_a = "a" * 40
    sha_b = "b" * 40
    sha_c = "c" * 40

    def resolve(root):
      return provenance.resolve_build_info(
          repo_root=root,
          build_info_module=unexpanded,
          archival_path=self._archival_file(str(root), "$Format:%H$", "$Format:%D$"),
      )

    # Missing .git -> unknown
    with tempfile.TemporaryDirectory() as td:
      info = resolve(Path(td))
      self.assertIsNone(info["commit_sha"])
      self.assertEqual(info["commit_source"], "unknown")

    # Loose ref
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      (root / ".git" / "refs" / "heads").mkdir(parents=True)
      (root / ".git" / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
      (root / ".git" / "refs" / "heads" / "main").write_text(sha_a + "\n", encoding="utf-8")
      info = resolve(root)
      self.assertEqual(info["commit_sha"], sha_a)
      self.assertEqual(info["commit_source"], "git_head")

    # Packed ref fallback
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      (root / ".git").mkdir()
      (root / ".git" / "HEAD").write_text("ref: refs/heads/release\n", encoding="utf-8")
      (root / ".git" / "packed-refs").write_text(
          f"# pack-refs\n{sha_b} refs/heads/release\n", encoding="utf-8"
      )
      info = resolve(root)
      self.assertEqual(info["commit_sha"], sha_b)
      self.assertEqual(info["commit_source"], "git_head")

    # Detached HEAD
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      (root / ".git").mkdir()
      (root / ".git" / "HEAD").write_text(sha_c + "\n", encoding="utf-8")
      info = resolve(root)
      self.assertEqual(info["commit_sha"], sha_c)
      self.assertEqual(info["commit_source"], "git_head")

    # Linked worktree (.git pointer file + commondir)
    with tempfile.TemporaryDirectory() as td:
      base = Path(td)
      common_git = base / "main_repo" / ".git"
      wt_git = common_git / "worktrees" / "wt1"
      (common_git / "refs" / "heads").mkdir(parents=True)
      wt_git.mkdir(parents=True)
      (wt_git / "commondir").write_text("../..\n", encoding="utf-8")
      (wt_git / "HEAD").write_text("ref: refs/heads/feat\n", encoding="utf-8")
      (common_git / "refs" / "heads" / "feat").write_text(sha_a + "\n", encoding="utf-8")
      wt_root = base / "wt_checkout"
      wt_root.mkdir()
      (wt_root / ".git").write_text(f"gitdir: {wt_git}\n", encoding="utf-8")
      info = resolve(wt_root)
      self.assertEqual(info["commit_sha"], sha_a)
      self.assertEqual(info["commit_source"], "git_head")

  def test_git_head_blocks_ref_path_traversal(self):
    unexpanded = types.SimpleNamespace(TOOL_NAME="migration-planner", TOOL_VERSION="4.3.3")
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      secret_outside = root / "outside_sha"
      secret_outside.write_text("f" * 40 + "\n", encoding="utf-8")
      (root / ".git").mkdir()
      (root / ".git" / "HEAD").write_text("ref: ../outside_sha\n", encoding="utf-8")
      info = provenance.resolve_build_info(
          repo_root=root,
          build_info_module=unexpanded,
          archival_path=self._archival_file(td, "$Format:%H$", "$Format:%D$"),
      )
      self.assertIsNone(info["commit_sha"])
      self.assertEqual(info["commit_source"], "unknown")

  def test_hash_output_directory_skips_symlinks_and_manifest(self):
    with tempfile.TemporaryDirectory() as td:
      base = Path(td)
      out_dir = base / "out"
      batches = out_dir / "suggested_batches"
      batches.mkdir(parents=True)

      outside = base / "secret.txt"
      outside.write_text("sensitive", encoding="utf-8")

      report = out_dir / "site_report_20261209_180000.csv"
      report.write_bytes(b"Site URL/Name,File Count\nhttps://x,10\n")
      batch1 = batches / "Batch1.csv"
      batch1.write_bytes(b"Entity\nhttps://x\n")
      # Existing manifest.json must not hash itself.
      (out_dir / "manifest.json").write_text("{}", encoding="utf-8")

      symlink_file = out_dir / "leak.csv"
      try:
        os.symlink(outside, symlink_file)
      except (OSError, NotImplementedError):
        pass  # Windows without symlink privilege; the remaining checks still apply.

      entries = provenance.hash_output_directory(out_dir)
      paths = [e["path"] for e in entries]
      self.assertEqual(
          paths,
          ["site_report_20261209_180000.csv", "suggested_batches/Batch1.csv"],
      )
      self.assertEqual(
          entries[0]["sha256"],
          hashlib.sha256(report.read_bytes()).hexdigest(),
      )
      self.assertEqual(entries[0]["size_bytes"], len(report.read_bytes()))

  def test_write_manifest_schema_support_signal_and_no_local_paths(self):
    with tempfile.TemporaryDirectory() as td:
      out_dir = Path(td) / "outputs" / "20261209_180000"
      out_dir.mkdir(parents=True)
      csv_path = out_dir / "user_report_20261209_180000.csv"
      csv_path.write_text("Email Id,Email Count\nu@example.com,5\n", encoding="utf-8")

      manifest_path = provenance.write_provenance_manifest(
          out_dir,
          workload="exchange_online",
          execution_mode="live_scan",
          source="tenant",
          dependency_check=self._ok_dep_result(),
      )
      self.assertEqual(manifest_path, out_dir.resolve() / "manifest.json")
      raw_text = manifest_path.read_text(encoding="utf-8")
      data = json.loads(raw_text)

      self.assertEqual(data["schema_version"], 1)
      self.assertIn("support signal", data["provenance_notice"].lower())
      self.assertIn("not cryptographic proof", data["provenance_notice"].lower())
      self.assertEqual(data["execution"], {
          "workload": "exchange_online",
          "mode": "live_scan",
          "source": "tenant",
      })
      self.assertEqual(data["scan_mode"], provenance.SCAN_MODE_LIVE)
      self.assertNotIn("watermark", data)
      self.assertEqual(data["dependency_check"]["status"], "ok")
      self.assertEqual(len(data["outputs"]), 1)
      self.assertEqual(data["outputs"][0]["path"], "user_report_20261209_180000.csv")
      # Ensure no local absolute temp path leaked into manifest.
      self.assertNotIn(str(Path(td)), raw_text)

  def test_files_csv_reimports_unchanged_with_manifest_present(self):
    """Ensures site_report & Entity CSV re-imports work cleanly alongside manifest.json."""
    with tempfile.TemporaryDirectory() as td:
      out_dir = Path(td)
      site_report = out_dir / "site_report_20261209_180000.csv"
      pd.DataFrame([{
          "Site URL/Name": "https://contoso.sharepoint.com/sites/eng",
          "Subsite Count": 1,
          "DL Count": 2,
          "Failed DL Count": 0,
          "List Count": 3,
          "Folder Count": 10,
          "File Count": 50,
          "Shortcut Count": "N/A",
          "Folder Count > Depth Limit 100": "N/A",
          "File Count > Depth Limit 100": "N/A",
          "Entities with > 500k item count": 0,
          "Corpus Size": "10.00 MB",
          "Suggested Batch": "Batch 1",
      }]).to_csv(site_report, index=False)

      entity_csv = out_dir / "DeepScanRecommended.csv"
      pd.DataFrame([
          {"Entity": "alice@contoso.com"},
          {"Entity": "https://contoso.sharepoint.com/sites/eng"},
      ]).to_csv(entity_csv, index=False)

      provenance.write_provenance_manifest(
          out_dir,
          workload="files",
          execution_mode="shallow_scan",
          source="tenant",
          dependency_check=self._ok_dep_result(),
      )
      self.assertTrue((out_dir / "manifest.json").is_file())

      # Instantiate minimal stub without creating a Tk window.
      stub = FileMigrationEstimatorTool.__new__(FileMigrationEstimatorTool)

      class _Var:
        def __init__(self, val):
          self._val = val

        def get(self):
          return self._val

      stub.user_source = _Var("csv")
      stub.include_personal_sites = _Var(True)
      stub.include_team_sites = _Var(True)
      stub.id_to_display_name = {}

      # 1. Site report re-import (ui/files_ui.py L483-508)
      report_cfg = ScanConfig(
          tenant_id="",
          client_ids=[],
          client_secrets=[],
          user_source="csv",
          csv_path=str(site_report),
      )
      metrics = stub._try_get_metrics_from_csv_report(report_cfg)
      self.assertIsNotNone(metrics)
      self.assertEqual(metrics["fileCount"], 50)
      self.assertEqual(metrics["siteCount"], 1)

      # 2. Entity CSV re-import (ui/files_ui.py L706, L725)
      entity_cfg = ScanConfig(
          tenant_id="",
          client_ids=[],
          client_secrets=[],
          user_source="csv",
          csv_path=str(entity_csv),
      )
      parsed = stub._get_input_from_csv_if_uploaded(entity_cfg)
      self.assertEqual(parsed["emailIds"], ["alice@contoso.com"])
      self.assertEqual(
          parsed["siteUrls"], ["https://contoso.sharepoint.com/sites/eng"]
      )

  def test_write_manifest_stamps_prefilled_csv_bypass_and_watermark(self):
    with tempfile.TemporaryDirectory() as td:
      out_dir = Path(td) / "outputs" / "20261210_120000"
      out_dir.mkdir(parents=True)
      (out_dir / "user_report.csv").write_text(
          "Email Id,Email Count\nalice@contoso.com,10\n", encoding="utf-8"
      )

      manifest_path = provenance.write_provenance_manifest(
          out_dir,
          workload="exchange_online",
          execution_mode="csv_recalculate",
          source="csv",
          scan_mode=provenance.SCAN_MODE_PREFILLED_CSV_BYPASS,
          dependency_check=self._ok_dep_result(),
      )
      data = json.loads(manifest_path.read_text(encoding="utf-8"))
      self.assertEqual(
          data["scan_mode"], provenance.SCAN_MODE_PREFILLED_CSV_BYPASS
      )
      self.assertIn("unverified manual input", data["watermark"].lower())

      # Custom uploaded-report wording for Files site-report recalculation.
      files_manifest = provenance.write_provenance_manifest(
          out_dir,
          workload="files",
          execution_mode="csv_recalculate",
          source="csv",
          scan_mode=provenance.SCAN_MODE_PREFILLED_CSV_BYPASS,
          watermark=provenance.UPLOADED_REPORT_WATERMARK,
          dependency_check=self._ok_dep_result(),
      )
      files_data = json.loads(files_manifest.read_text(encoding="utf-8"))
      self.assertEqual(
          files_data["scan_mode"], provenance.SCAN_MODE_PREFILLED_CSV_BYPASS
      )
      self.assertEqual(
          files_data["watermark"], provenance.UPLOADED_REPORT_WATERMARK
      )
      self.assertIn("uploaded report", files_data["watermark"].lower())

  def test_export_support_bundle_packages_redacted_logs_and_existing_manifest(self):
    redactor.clear_registered()
    run_logger.end_run()
    redactor.register_secret("top-secret-client-val")
    try:
      with tempfile.TemporaryDirectory() as td:
        base = Path(td)
        logs_dir = base / "logs"
        out_dir = base / "outputs"
        out_dir.mkdir()
        (out_dir / "user_report.csv").write_text(
            "Email Id,Email Count\nalice@contoso.com,42\n", encoding="utf-8"
        )
        manifest_path = provenance.write_provenance_manifest(
            out_dir,
            workload="exchange_online",
            execution_mode="csv_recalculate",
            source="csv",
            scan_mode=provenance.SCAN_MODE_PREFILLED_CSV_BYPASS,
            dependency_check=self._ok_dep_result(),
        )
        bundle_path = base / "support_bundle_20261210_120000.zip"
        with mock.patch.object(run_logger, "LOGS_DIR", str(logs_dir)):
          run_logger.start_run("exchange")
          run_logger.log(
              "Token top-secret-client-val for alice@contoso.onmicrosoft.com"
          )
          # Ensure no plain-text temp log file is written next to the zip.
          orig_export_stream = run_logger.export_to_stream
          seen_siblings_during_stream = []

          def _spy_export_stream(dest_stream, redact_pii=True):
            seen_siblings_during_stream.extend(p.name for p in base.iterdir())
            return orig_export_stream(dest_stream, redact_pii=redact_pii)

          with mock.patch.object(
              run_logger, "export_to_stream", side_effect=_spy_export_stream
          ):
            result_path = provenance.export_support_bundle(
                bundle_path,
                manifest_path=manifest_path,
                redact_pii=True,
            )
          run_logger.end_run()

        self.assertFalse(
            any("bundle_log" in name or name.endswith(".log") for name in seen_siblings_during_stream),
            seen_siblings_during_stream,
        )

        self.assertEqual(result_path, bundle_path.resolve())
        self.assertTrue(bundle_path.is_file())
        if os.name == "posix":
          self.assertEqual(stat.S_IMODE(bundle_path.stat().st_mode), 0o600)
        # No leftover temporary files.
        self.assertEqual(
            [p.name for p in base.iterdir() if p.name.endswith(".tmp")], []
        )

        with zipfile.ZipFile(bundle_path, "r") as zf:
          self.assertEqual(
              sorted(zf.namelist()),
              [provenance.SUPPORT_BUNDLE_LOG_NAME, provenance.MANIFEST_FILENAME],
          )
          log_text = zf.read(provenance.SUPPORT_BUNDLE_LOG_NAME).decode("utf-8")
          manifest_data = json.loads(
              zf.read(provenance.MANIFEST_FILENAME).decode("utf-8")
          )

        self.assertNotIn("top-secret-client-val", log_text)
        self.assertNotIn("alice@contoso.onmicrosoft.com", log_text)
        self.assertIn("<SECRET>", log_text)
        self.assertIn("<USER>", log_text)
        self.assertEqual(
            manifest_data["scan_mode"],
            provenance.SCAN_MODE_PREFILLED_CSV_BYPASS,
        )
        self.assertIn("unverified manual input", manifest_data["watermark"].lower())
        self.assertEqual(len(manifest_data["outputs"]), 1)
        self.assertEqual(manifest_data["outputs"][0]["path"], "user_report.csv")
    finally:
      run_logger.end_run()
      redactor.clear_registered()

  def test_export_support_bundle_synthesizes_manifest_and_blocks_symlink(self):
    run_logger.end_run()
    try:
      with tempfile.TemporaryDirectory() as td:
        base = Path(td)
        logs_dir = base / "logs"
        bundle_path = base / "support_bundle_midscan.zip"
        with mock.patch.object(run_logger, "LOGS_DIR", str(logs_dir)):
          run_logger.start_run("files")
          run_logger.log("Mid-scan diagnostic entry")
          provenance.export_support_bundle(
              bundle_path,
              manifest_path=None,
              redact_pii=True,
              workload="files",
              execution_mode="shallow_scan",
              source="tenant",
              scan_mode=provenance.SCAN_MODE_LIVE,
              dependency_check=self._ok_dep_result(),
          )

          # Symlink target must be rejected.
          outside = base / "outside.zip"
          outside.write_bytes(b"keep")
          sym_target = base / "link.zip"
          try:
            os.symlink(outside, sym_target)
          except (OSError, NotImplementedError):
            sym_target = None
          if sym_target is not None:
            with self.assertRaises(ValueError):
              provenance.export_support_bundle(
                  sym_target, dependency_check=self._ok_dep_result()
              )
            self.assertEqual(outside.read_bytes(), b"keep")

          run_logger.end_run()

        with zipfile.ZipFile(bundle_path, "r") as zf:
          manifest_data = json.loads(
              zf.read(provenance.MANIFEST_FILENAME).decode("utf-8")
          )
        self.assertEqual(manifest_data["execution"]["workload"], "files")
        self.assertEqual(manifest_data["scan_mode"], provenance.SCAN_MODE_LIVE)
        self.assertEqual(manifest_data["outputs"], [])
    finally:
      run_logger.end_run()

  def test_exchange_prefilled_csv_sets_bypass_scan_mode(self):
    with tempfile.TemporaryDirectory() as td:
      csv_path = Path(td) / "prefilled.csv"
      pd.DataFrame([
          {"Email Id": "alice@contoso.com", "Email Count": 120},
      ]).to_csv(csv_path, index=False)

      stub = MigrationEstimatorTool.__new__(MigrationEstimatorTool)
      logs: list[str] = []
      stub.log_msg = logs.append
      stub.ui_update = mock.Mock()

      cfg = ScanConfig(
          tenant_id="",
          client_ids=[],
          client_secrets=[],
          user_source="csv",
          csv_path=str(csv_path),
          scan_email=True,
          scan_contact=False,
          scan_calendar=False,
          scan_encrypted_email=False,
          scan_in_place_archives=False,
          scan_shared_mail_boxes=False,
          scan_group_mail_boxes=False,
      )
      stub._resolve_target_users(cfg, manager=None)
      self.assertEqual(
          stub._last_scan_mode, provenance.SCAN_MODE_PREFILLED_CSV_BYPASS
      )
      self.assertTrue(
          any(provenance.SCAN_MODE_PREFILLED_CSV_BYPASS in line for line in logs)
      )

  def test_render_unverified_input_banner_displays_watermark(self):
    fake_ctk = mock.Mock()
    ui_utils.render_unverified_input_banner(mock.Mock(), fake_ctk)
    fake_ctk.CTkFrame.assert_called_once()
    fake_ctk.CTkLabel.assert_called_once()
    label_text = fake_ctk.CTkLabel.call_args.kwargs["text"]
    self.assertIn("Unverified manual input", label_text)

    fake_ctk_files = mock.Mock()
    ui_utils.render_unverified_input_banner(
        mock.Mock(), fake_ctk_files, watermark_text=provenance.UPLOADED_REPORT_WATERMARK
    )
    files_label = fake_ctk_files.CTkLabel.call_args.kwargs["text"]
    self.assertIn("uploaded report", files_label.lower())


if __name__ == "__main__":
  unittest.main()
