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
import subprocess
import tarfile
import tempfile
import types
import unittest

import pandas as pd

from ui.files_ui import FileMigrationEstimatorTool
from util import dependency_guard
from util import provenance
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
    repo_root = Path(provenance.__file__).resolve().parent.parent
    build_info_src = (repo_root / "util" / "_build_info.py").read_text(encoding="utf-8")
    self.assertNotIn("$Format:", build_info_src)
    gitattributes = (repo_root / ".gitattributes").read_text(encoding="utf-8")
    for line in gitattributes.splitlines():
      if "export-subst" in line and not line.lstrip().startswith("#"):
        self.assertFalse(line.split()[0].endswith(".py"), line)

  @unittest.skipUnless(shutil.which("git"), "git is not installed")
  def test_git_archive_expands_archival_file(self):
    """End to end: `git archive` fills in build_archival.txt via .gitattributes."""
    repo_root = Path(provenance.__file__).resolve().parent.parent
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


if __name__ == "__main__":
  unittest.main()
