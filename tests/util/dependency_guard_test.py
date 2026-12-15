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

"""Unit tests for util.dependency_guard and tools.generate_lock_manifest."""

from __future__ import annotations

import base64
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import re
import tempfile
import types
import unittest
from unittest import mock

from tools import generate_lock_manifest
from util import dependency_guard

# Mirror of tests/integration/constants.py LOG_PROBLEM_PATTERN to guarantee
# healthy dependency check log lines never fail live integration tests.
_INTEGRATION_LOG_PROBLEM_RE = re.compile(
    r"\b(error|exception|fatal|warning)\b|\bfailed\b(?!\s*(:|DLs))",
    re.IGNORECASE,
)


class _FakeFileHash:
  def __init__(self, mode: str, value: str):
    self.mode = mode
    self.value = value


class _FakePackagePath:
  def __init__(self, rel: str, located: Path, file_hash: _FakeFileHash | None):
    self._rel = rel
    self._located = located
    self.hash = file_hash

  def locate(self) -> Path:
    return self._located

  def __str__(self) -> str:
    return self._rel


class _FakeDist:
  def __init__(
      self,
      name: str,
      version: str,
      files: list[_FakePackagePath] | None = None,
      dist_path: str | None = None,
  ):
    self.metadata = {"Name": name}
    self.version = version
    self.files = files or []
    if dist_path is not None:
      self._path = dist_path


def _b64_sha256(data: bytes) -> str:
  return base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode("ascii")


class DependencyGuardTest(unittest.TestCase):

  def setUp(self):
    dependency_guard.clear_cache()

  def tearDown(self):
    dependency_guard.clear_cache()

  def _create_repo_fixture(
      self,
      tmp_dir: Path,
      env_key: str = "linux:3.12",
      packages: dict[str, str] | None = None,
      lock_content: str = "requests==2.33.1 \\\n    --hash=sha256:" + "a" * 64 + "\n",
      override_lock_sha: str | None = None,
  ) -> Path:
    pkgs = packages if packages is not None else {"requests": "2.33.1", "urllib3": "2.6.3"}
    lock_path = tmp_dir / "requirements.lock"
    lock_path.write_bytes(lock_content.encode("utf-8"))
    lock_sha = (
        override_lock_sha
        if override_lock_sha is not None
        else hashlib.sha256(lock_content.replace("\r\n", "\n").encode("utf-8")).hexdigest()
    )
    manifest = {
        "schema_version": 1,
        "lockfile": "requirements.lock",
        "lockfile_sha256": lock_sha,
        "environments": {env_key: pkgs},
    }
    (tmp_dir / "requirements.manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )
    return tmp_dir

  def test_clean_match_returns_ok_and_safe_log_line(self):
    with tempfile.TemporaryDirectory() as td:
      repo = self._create_repo_fixture(Path(td))
      installed = {
          "requests": [_FakeDist("Requests", "2.33.1")],
          "urllib3": [_FakeDist("urllib3", "2.6.3")],
      }
      result = dependency_guard.check_dependencies(
          repo_root=repo,
          env_key="linux:3.12",
          use_cache=False,
          installed_distributions=installed,
      )
      self.assertEqual(result.status, "ok")
      self.assertEqual(result.expected_count, 2)
      self.assertEqual(result.matched_count, 2)
      self.assertEqual(result.missing_packages, ())
      self.assertEqual(result.mismatched_packages, ())
      self.assertEqual(result.duplicate_packages, ())

      log_line = dependency_guard.format_run_log_line(result)
      self.assertIn("Dependency lock check: ok", log_line)
      self.assertIsNone(
          _INTEGRATION_LOG_PROBLEM_RE.search(log_line),
          f"Healthy log line must not match integration LOG_PROBLEM_PATTERN: {log_line!r}",
      )

  def test_detects_missing_mismatched_and_duplicate_packages(self):
    with tempfile.TemporaryDirectory() as td:
      repo = self._create_repo_fixture(
          Path(td),
          packages={
              "requests": "2.33.1",
              "urllib3": "2.6.3",
              "certifi": "2026.2.25",
          },
      )
      installed = {
          "requests": [_FakeDist("requests", "2.32.0")],  # mismatched
          "urllib3": [
              _FakeDist("urllib3", "2.6.3"),
              _FakeDist("urllib3", "2.5.0"),
          ],  # duplicate
          # certifi missing
      }
      result = dependency_guard.check_dependencies(
          repo_root=repo,
          env_key="linux:3.12",
          use_cache=False,
          installed_distributions=installed,
      )
      self.assertEqual(result.status, "drift")
      self.assertEqual(result.missing_packages, ("certifi",))
      self.assertEqual(
          result.mismatched_packages,
          ({"package": "requests", "expected": "2.33.1", "installed": "2.32.0"},),
      )
      self.assertEqual(
          result.duplicate_packages,
          ({"package": "urllib3", "versions": ["2.6.3", "2.5.0"]},),
      )
      log_line = dependency_guard.format_run_log_line(result)
      self.assertIn("[WARNING]", log_line)
      self.assertIn("pip install --require-hashes -r requirements.lock", log_line)

  def test_crlf_lockfile_matches_lf_manifest_hash(self):
    with tempfile.TemporaryDirectory() as td:
      lf_content = "requests==2.33.1 \\\n    --hash=sha256:" + "a" * 64 + "\n"
      crlf_content = lf_content.replace("\n", "\r\n")
      expected_sha = hashlib.sha256(lf_content.encode("utf-8")).hexdigest()
      repo = self._create_repo_fixture(
          Path(td),
          packages={"requests": "2.33.1"},
          lock_content=crlf_content,
          override_lock_sha=expected_sha,
      )
      result = dependency_guard.check_dependencies(
          repo_root=repo,
          env_key="linux:3.12",
          use_cache=False,
          installed_distributions={"requests": [_FakeDist("requests", "2.33.1")]},
      )
      self.assertEqual(result.status, "ok")

  def test_stale_manifest_detected(self):
    with tempfile.TemporaryDirectory() as td:
      repo = self._create_repo_fixture(
          Path(td),
          override_lock_sha="0" * 64,
      )
      result = dependency_guard.check_dependencies(
          repo_root=repo,
          env_key="linux:3.12",
          use_cache=False,
          installed_distributions={},
      )
      self.assertEqual(result.status, "manifest_stale")

  def test_missing_manifest_and_unsupported_environment(self):
    with tempfile.TemporaryDirectory() as td:
      res_missing = dependency_guard.check_dependencies(
          repo_root=Path(td),
          env_key="linux:3.12",
          use_cache=False,
          installed_distributions={},
      )
      self.assertEqual(res_missing.status, "manifest_missing")
      missing_line = dependency_guard.format_run_log_line(res_missing)
      self.assertIn("re-download the release", missing_line)
      self.assertNotIn("Dependency drift detected", missing_line)

      repo = self._create_repo_fixture(Path(td), env_key="linux:3.12")
      res_unsup = dependency_guard.check_dependencies(
          repo_root=repo,
          env_key="linux:3.14",
          use_cache=False,
          installed_distributions={},
      )
      self.assertEqual(res_unsup.status, "unsupported_environment")
      unsup_line = dependency_guard.format_run_log_line(res_unsup)
      # Reinstalling alone cannot fix an unsupported Python; the hint must say so.
      self.assertIn("not covered by requirements.lock", unsup_line)
      self.assertIn("README > Python Version", unsup_line)
      self.assertTrue(unsup_line.startswith("[WARNING]"))

  def test_rejects_manifest_path_traversal(self):
    with tempfile.TemporaryDirectory() as td:
      result = dependency_guard.check_dependencies(
          repo_root=Path(td),
          manifest_name="../outside.json",
          env_key="linux:3.12",
          use_cache=False,
          installed_distributions={},
      )
      self.assertEqual(result.status, "manifest_invalid")

  def test_record_verification_passes_and_detects_tamper(self):
    with tempfile.TemporaryDirectory() as td:
      base = Path(td)
      repo = self._create_repo_fixture(base, packages={"demo": "1.0.0"})
      good_file = base / "mod.py"
      good_bytes = b"print('ok')\n"
      good_file.write_bytes(good_bytes)
      pyc_file = base / "mod.pyc"
      pyc_file.write_bytes(b"unhashed-bytecode")

      dist = _FakeDist(
          "demo",
          "1.0.0",
          files=[
              _FakePackagePath("demo/mod.py", good_file, _FakeFileHash("sha256", _b64_sha256(good_bytes))),
              _FakePackagePath("demo/__pycache__/mod.pyc", pyc_file, None),
              _FakePackagePath("demo-1.0.0.dist-info/RECORD", base / "RECORD", None),
          ],
      )
      ok_res = dependency_guard.check_dependencies(
          repo_root=repo,
          env_key="linux:3.12",
          verify_record=True,
          use_cache=False,
          installed_distributions={"demo": [dist]},
      )
      self.assertEqual(ok_res.status, "ok")
      self.assertEqual(ok_res.record_verification, "ok")
      self.assertEqual(ok_res.record_mismatches, ())
      self.assertIsNotNone(ok_res.record_elapsed_ms)

      # Mutate the hashed file to verify mismatch detection.
      good_file.write_bytes(b"print('changed')\n")
      bad_res = dependency_guard.check_dependencies(
          repo_root=repo,
          env_key="linux:3.12",
          verify_record=True,
          use_cache=False,
          installed_distributions={"demo": [dist]},
      )
      self.assertEqual(bad_res.status, "drift")
      self.assertEqual(bad_res.record_verification, "mismatch")
      self.assertEqual(len(bad_res.record_mismatches), 1)
      self.assertEqual(bad_res.record_mismatches[0]["reason"], "hash_mismatch")

  def test_works_when_cwd_is_outside_repo(self):
    import shutil

    prev_cwd = os.getcwd()
    runfiles_root = Path(os.path.abspath(__file__)).parent.parent.parent
    with tempfile.TemporaryDirectory() as td:
      try:
        os.chdir(td)
        default_root = dependency_guard._default_repo_root()
        manifest_in_default = default_root / "requirements.manifest.json"
        if (
            not manifest_in_default.is_file()
            or manifest_in_default.is_symlink()
        ):
          # Under hermetic Blaze .par runfiles, __file__.resolve() points into
          # /build/cas and data files are CAS symlinks. Materialize real files
          # in a separate temp root so symlink-escape checks remain strict.
          with tempfile.TemporaryDirectory() as repo_td:
            real_root = Path(repo_td) / "repo"
            real_root.mkdir()
            shutil.copy2(
                runfiles_root / "requirements.lock",
                real_root / "requirements.lock",
            )
            shutil.copy2(
                runfiles_root / "requirements.manifest.json",
                real_root / "requirements.manifest.json",
            )
            with mock.patch.object(
                dependency_guard, "_default_repo_root", return_value=real_root
            ):
              result = dependency_guard.check_dependencies(use_cache=False)
        else:
          result = dependency_guard.check_dependencies(use_cache=False)
        self.assertNotIn(
            result.status,
            ("manifest_missing", "manifest_invalid", "manifest_stale"),
            "Guard failed to find repo-root manifest from alternate cwd:"
            f" {result}",
        )
      finally:
        os.chdir(prev_cwd)

  def test_startup_fails_closed_by_default_and_respects_allow_drift_opt_out(self):
    drift_result = dependency_guard.DependencyCheckResult(
        status="drift",
        environment_key="linux:3.12",
        in_venv=True,
        expected_count=1,
        matched_count=0,
        missing_packages=("requests",),
        mismatched_packages=(),
        duplicate_packages=(),
        lockfile_sha256="a" * 64,
        manifest_sha256="b" * 64,
        elapsed_ms=1.0,
        record_verification="skipped",
        record_mismatches=(),
        record_elapsed_ms=None,
    )
    with mock.patch.object(
        dependency_guard, "check_dependencies", return_value=drift_result
    ):
      # Default behavior fails closed with exit code 2.
      with mock.patch.dict(os.environ, {}, clear=False):
        os.environ.pop(dependency_guard.ALLOW_DRIFT_ENV_VAR, None)
        err_buf = io.StringIO()
        with contextlib.redirect_stderr(err_buf):
          with self.assertRaises(SystemExit) as ctx:
            dependency_guard.run_startup_check()
        self.assertEqual(ctx.exception.code, 2)
        self.assertIn("Startup blocked", err_buf.getvalue())

      # Explicit opt-out allows startup with a warning.
      with mock.patch.dict(
          os.environ, {dependency_guard.ALLOW_DRIFT_ENV_VAR: "1"}, clear=False
      ):
        err_buf = io.StringIO()
        with contextlib.redirect_stderr(err_buf):
          res = dependency_guard.run_startup_check()
        self.assertEqual(res.status, "drift")
        self.assertIn("MIGRATION_PLANNER_ALLOW_DRIFT", err_buf.getvalue())

      # CLI exits 2 by default on drift and 0 with --allow-drift.
      with contextlib.redirect_stdout(io.StringIO()):
        self.assertEqual(dependency_guard.main([]), 2)
        self.assertEqual(dependency_guard.main(["--allow-drift"]), 0)

  def test_checked_in_manifest_matches_checked_in_lockfile(self):
    repo_root = Path(os.path.abspath(__file__)).parent.parent.parent
    lock_path = repo_root / "requirements.lock"
    manifest_path = repo_root / "requirements.manifest.json"
    self.assertTrue(lock_path.is_file(), "requirements.lock must exist")
    self.assertTrue(manifest_path.is_file(), "requirements.manifest.json must exist")

    expected = generate_lock_manifest.serialize_manifest(
        generate_lock_manifest.build_manifest(lock_path)
    )
    actual = manifest_path.read_text(encoding="utf-8").replace("\r\n", "\n")
    self.assertEqual(
        actual,
        expected,
        "requirements.manifest.json is stale; run python3 tools/generate_lock_manifest.py",
    )


if __name__ == "__main__":
  unittest.main()
