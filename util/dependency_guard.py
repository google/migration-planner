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

"""Accidental-drift dependency check against the checked-in lockfile manifest.

Scope & Threat Model:
  This module provides fast, stdlib-only **accidental-drift detection** by
  comparing installed distribution versions against `requirements.manifest.json`
  (generated from the universal hash-pinned `requirements.lock`).

  A Python startup guard **cannot** defend against deliberate local tampering:
  `.pth` hooks execute before application code, `.pyc` bytecode is unhashed in
  PEP 376 `RECORD` files, and `RECORD` itself is mutable on disk. Supply-chain
  integrity relies on installing `requirements.lock` with
  `pip install --require-hashes` inside a fresh virtual environment paired with
  scheduled CI vulnerability scanning (`pip-audit`).

CLI usage:
  python -m util.dependency_guard [--verify-record] [--json] [--allow-drift]
"""

from __future__ import annotations

import argparse
import base64
from dataclasses import dataclass
import hashlib
import hmac
import importlib.metadata
import json
import os
from pathlib import Path
import re
import sys
import threading
import time
from typing import Any

SCHEMA_VERSION = 1
DEFAULT_LOCKFILE_NAME = "requirements.lock"
DEFAULT_MANIFEST_NAME = "requirements.manifest.json"
ALLOW_DRIFT_ENV_VAR = "MIGRATION_PLANNER_ALLOW_DRIFT"
VERIFY_RECORD_ENV_VAR = "MIGRATION_PLANNER_VERIFY_RECORD"
_HASH_CHUNK_BYTES = 65536
_PEP503_RE = re.compile(r"[-_.]+")
_TRUTHY_ENV_VALUES = frozenset({"1", "true", "yes", "on"})

SCOPE_NOTICE = (
    "Accidental-drift detection only; cannot stop deliberate local tampering "
    "(.pth files execute before user code, .pyc files are unhashed in RECORD, "
    "and RECORD is mutable on disk). Rely on hash-locked fresh-venv installs "
    "and scheduled CI vulnerability scanning."
)


@dataclass(frozen=True)
class DependencyCheckResult:
  """Structured outcome of an accidental-drift dependency check."""

  status: str
  environment_key: str
  in_venv: bool
  expected_count: int
  matched_count: int
  missing_packages: tuple[str, ...]
  mismatched_packages: tuple[dict[str, str], ...]
  duplicate_packages: tuple[dict[str, Any], ...]
  lockfile_sha256: str | None
  manifest_sha256: str | None
  elapsed_ms: float
  record_verification: str
  record_mismatches: tuple[dict[str, str], ...]
  record_elapsed_ms: float | None
  detail: str | None = None
  scope_notice: str = SCOPE_NOTICE

  def to_dict(self) -> dict[str, Any]:
    """Returns a JSON-serializable representation with no secrets or local paths."""
    data: dict[str, Any] = {
        "scope_notice": self.scope_notice,
        "status": self.status,
        "environment_key": self.environment_key,
        "in_venv": self.in_venv,
        "expected_packages": self.expected_count,
        "matched_packages": self.matched_count,
        "missing_packages": list(self.missing_packages),
        "mismatched_packages": [
            dict(item) for item in self.mismatched_packages
        ],
        "duplicate_packages": [dict(item) for item in self.duplicate_packages],
        "lockfile_sha256": self.lockfile_sha256,
        "manifest_sha256": self.manifest_sha256,
        "record_verification": self.record_verification,
        "record_mismatches": [dict(item) for item in self.record_mismatches],
        "elapsed_ms": round(self.elapsed_ms, 2),
    }
    if self.record_elapsed_ms is not None:
      data["record_elapsed_ms"] = round(self.record_elapsed_ms, 2)
    if self.detail:
      data["detail"] = self.detail
    return data


_cache_lock = threading.Lock()
_cached_result: DependencyCheckResult | None = None


def normalize_package_name(name: str) -> str:
  """Normalizes a distribution name according to PEP 503."""
  return _PEP503_RE.sub("-", name).lower()


def is_in_virtualenv() -> bool:
  """Returns True when running inside a Python virtual environment."""
  return sys.prefix != getattr(sys, "base_prefix", sys.prefix) or hasattr(
      sys, "real_prefix"
  )


def current_environment_key() -> str:
  """Returns '<sys_platform>:<major>.<minor>' for manifest lookup."""
  return f"{sys.platform}:{sys.version_info.major}.{sys.version_info.minor}"


def _default_repo_root() -> Path:
  return Path(__file__).resolve().parent.parent


def _resolve_within_root(root: Path, filename: str) -> Path:
  """Resolves a filename strictly inside root to prevent path traversal."""
  root_resolved = root.resolve()
  candidate = (root_resolved / filename).resolve()
  root_prefix = str(root_resolved) + os.sep
  if not str(candidate).startswith(root_prefix):
    raise ValueError(f"Path escapes repository root: {filename!r}")
  return candidate


def _compute_lf_sha256(path: Path) -> str:
  """Computes SHA-256 over LF-normalized bytes so CRLF checkouts match LF hashes."""
  raw = path.read_bytes().replace(b"\r\n", b"\n")
  return hashlib.sha256(raw).hexdigest()


def _collect_installed_distributions() -> (
    dict[str, list[importlib.metadata.Distribution]]
):
  """Single-pass scan of installed distributions, deduplicated by real path."""
  installed: dict[str, list[importlib.metadata.Distribution]] = {}
  seen_paths: set[str] = set()

  for dist in importlib.metadata.distributions():
    raw_path = getattr(dist, "_path", None)
    if raw_path is not None:
      real_dist_path = os.path.realpath(str(raw_path))
      if real_dist_path in seen_paths:
        continue
      seen_paths.add(real_dist_path)

    metadata = dist.metadata
    raw_name = metadata.get("Name") if metadata is not None else None
    if not raw_name:
      continue
    norm = normalize_package_name(raw_name)
    installed.setdefault(norm, []).append(dist)

  return installed


def _hash_file_urlsafe_b64_sha256(path: Path) -> str:
  """Computes PEP 376 unpadded urlsafe-base64 SHA-256 digest of a file."""
  digest = hashlib.sha256()
  with path.open("rb") as fh:
    while True:
      chunk = fh.read(_HASH_CHUNK_BYTES)
      if not chunk:
        break
      digest.update(chunk)
  return base64.urlsafe_b64encode(digest.digest()).rstrip(b"=").decode("ascii")


def _verify_distribution_records(
    expected_packages: dict[str, str],
    installed: dict[str, list[importlib.metadata.Distribution]],
) -> tuple[list[dict[str, str]], float]:
  """Verifies hashed PEP 376 RECORD entries for expected distributions.

  Note: RECORD itself and `.pyc` files have no hash per PEP 376 and are skipped.
  """
  t0 = time.perf_counter()
  mismatches: list[dict[str, str]] = []

  for pkg in sorted(expected_packages):
    dists = installed.get(pkg)
    if not dists:
      continue
    dist = dists[0]
    files = dist.files
    if not files:
      continue
    for pkg_path in files:
      file_hash = pkg_path.hash
      if file_hash is None:
        continue
      located = Path(pkg_path.locate())
      if not located.is_file():
        mismatches.append({
            "package": pkg,
            "file": str(pkg_path),
            "reason": "missing",
        })
        continue
      if file_hash.mode != "sha256":
        mismatches.append({
            "package": pkg,
            "file": str(pkg_path),
            "reason": f"unsupported_hash_mode:{file_hash.mode}",
        })
        continue
      try:
        actual = _hash_file_urlsafe_b64_sha256(located)
      except OSError:
        mismatches.append({
            "package": pkg,
            "file": str(pkg_path),
            "reason": "unreadable",
        })
        continue
      if not hmac.compare_digest(actual, file_hash.value):
        mismatches.append({
            "package": pkg,
            "file": str(pkg_path),
            "reason": "hash_mismatch",
        })

  elapsed_ms = (time.perf_counter() - t0) * 1000.0
  return mismatches, elapsed_ms


def clear_cache() -> None:
  """Clears the cached dependency check result (primarily for tests)."""
  global _cached_result
  with _cache_lock:
    _cached_result = None


def check_dependencies(
    *,
    repo_root: Path | None = None,
    manifest_name: str = DEFAULT_MANIFEST_NAME,
    lockfile_name: str = DEFAULT_LOCKFILE_NAME,
    env_key: str | None = None,
    verify_record: bool = False,
    use_cache: bool = True,
    installed_distributions: (
        dict[str, list[importlib.metadata.Distribution]] | None
    ) = None,
) -> DependencyCheckResult:
  """Checks installed packages against the per-OS/per-Python lockfile manifest.

  Args:
    repo_root: Repository root containing lockfile & manifest (defaults to the
      parent directory of `util/`, independent of `os.getcwd()`).
    manifest_name: Relative filename of the JSON manifest inside repo_root.
    lockfile_name: Relative filename of the lockfile inside repo_root.
    env_key: Override '<sys_platform>:<major>.<minor>' lookup key (for tests).
    verify_record: If True, also verify SHA-256 digests listed in each locked
      package's PEP 376 RECORD file (off by default for startup latency).
    use_cache: Reuse process-cached result when called with default parameters.
    installed_distributions: Optional pre-collected mapping for unit testing.

  Returns:
    DependencyCheckResult summarizing any accidental drift.
  """
  is_default_call = (
      repo_root is None
      and manifest_name == DEFAULT_MANIFEST_NAME
      and lockfile_name == DEFAULT_LOCKFILE_NAME
      and env_key is None
      and installed_distributions is None
  )

  if use_cache and is_default_call:
    with _cache_lock:
      if _cached_result is not None and (
          not verify_record or _cached_result.record_verification != "skipped"
      ):
        return _cached_result

  t_start = time.perf_counter()
  root = (repo_root or _default_repo_root()).resolve()
  resolved_env_key = env_key or current_environment_key()
  in_venv = is_in_virtualenv()

  def _finish(result: DependencyCheckResult) -> DependencyCheckResult:
    global _cached_result
    if is_default_call:
      with _cache_lock:
        _cached_result = result
    return result

  try:
    manifest_path = _resolve_within_root(root, manifest_name)
    lockfile_path = _resolve_within_root(root, lockfile_name)
  except ValueError as exc:
    return _finish(
        DependencyCheckResult(
            status="manifest_invalid",
            environment_key=resolved_env_key,
            in_venv=in_venv,
            expected_count=0,
            matched_count=0,
            missing_packages=(),
            mismatched_packages=(),
            duplicate_packages=(),
            lockfile_sha256=None,
            manifest_sha256=None,
            elapsed_ms=(time.perf_counter() - t_start) * 1000.0,
            record_verification="skipped",
            record_mismatches=(),
            record_elapsed_ms=None,
            detail=str(exc),
        )
    )

  if not manifest_path.is_file():
    return _finish(
        DependencyCheckResult(
            status="manifest_missing",
            environment_key=resolved_env_key,
            in_venv=in_venv,
            expected_count=0,
            matched_count=0,
            missing_packages=(),
            mismatched_packages=(),
            duplicate_packages=(),
            lockfile_sha256=None,
            manifest_sha256=None,
            elapsed_ms=(time.perf_counter() - t_start) * 1000.0,
            record_verification="skipped",
            record_mismatches=(),
            record_elapsed_ms=None,
            detail="Lockfile manifest file is missing.",
        )
    )

  try:
    manifest_sha256 = _compute_lf_sha256(manifest_path)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
  except (OSError, json.JSONDecodeError) as exc:
    return _finish(
        DependencyCheckResult(
            status="manifest_invalid",
            environment_key=resolved_env_key,
            in_venv=in_venv,
            expected_count=0,
            matched_count=0,
            missing_packages=(),
            mismatched_packages=(),
            duplicate_packages=(),
            lockfile_sha256=None,
            manifest_sha256=None,
            elapsed_ms=(time.perf_counter() - t_start) * 1000.0,
            record_verification="skipped",
            record_mismatches=(),
            record_elapsed_ms=None,
            detail=f"Could not parse dependency manifest: {type(exc).__name__}",
        )
    )

  if (
      not isinstance(manifest, dict)
      or manifest.get("schema_version") != SCHEMA_VERSION
      or not isinstance(manifest.get("environments"), dict)
      or not isinstance(manifest.get("lockfile_sha256"), str)
  ):
    return _finish(
        DependencyCheckResult(
            status="manifest_invalid",
            environment_key=resolved_env_key,
            in_venv=in_venv,
            expected_count=0,
            matched_count=0,
            missing_packages=(),
            mismatched_packages=(),
            duplicate_packages=(),
            lockfile_sha256=None,
            manifest_sha256=manifest_sha256,
            elapsed_ms=(time.perf_counter() - t_start) * 1000.0,
            record_verification="skipped",
            record_mismatches=(),
            record_elapsed_ms=None,
            detail="Dependency manifest schema is invalid or unsupported.",
        )
    )

  expected_lock_sha: str = manifest["lockfile_sha256"]
  actual_lock_sha: str | None = None
  if not lockfile_path.is_file():
    return _finish(
        DependencyCheckResult(
            status="manifest_stale",
            environment_key=resolved_env_key,
            in_venv=in_venv,
            expected_count=0,
            matched_count=0,
            missing_packages=(),
            mismatched_packages=(),
            duplicate_packages=(),
            lockfile_sha256=None,
            manifest_sha256=manifest_sha256,
            elapsed_ms=(time.perf_counter() - t_start) * 1000.0,
            record_verification="skipped",
            record_mismatches=(),
            record_elapsed_ms=None,
            detail="requirements.lock is missing.",
        )
    )

  try:
    actual_lock_sha = _compute_lf_sha256(lockfile_path)
  except OSError as exc:
    return _finish(
        DependencyCheckResult(
            status="manifest_stale",
            environment_key=resolved_env_key,
            in_venv=in_venv,
            expected_count=0,
            matched_count=0,
            missing_packages=(),
            mismatched_packages=(),
            duplicate_packages=(),
            lockfile_sha256=None,
            manifest_sha256=manifest_sha256,
            elapsed_ms=(time.perf_counter() - t_start) * 1000.0,
            record_verification="skipped",
            record_mismatches=(),
            record_elapsed_ms=None,
            detail=f"Could not read requirements.lock: {type(exc).__name__}",
        )
    )

  if not hmac.compare_digest(actual_lock_sha, expected_lock_sha):
    return _finish(
        DependencyCheckResult(
            status="manifest_stale",
            environment_key=resolved_env_key,
            in_venv=in_venv,
            expected_count=0,
            matched_count=0,
            missing_packages=(),
            mismatched_packages=(),
            duplicate_packages=(),
            lockfile_sha256=actual_lock_sha,
            manifest_sha256=manifest_sha256,
            elapsed_ms=(time.perf_counter() - t_start) * 1000.0,
            record_verification="skipped",
            record_mismatches=(),
            record_elapsed_ms=None,
            detail=(
                "requirements.manifest.json does not match requirements.lock."
            ),
        )
    )

  raw_expected = manifest["environments"].get(resolved_env_key)
  if not isinstance(raw_expected, dict):
    return _finish(
        DependencyCheckResult(
            status="unsupported_environment",
            environment_key=resolved_env_key,
            in_venv=in_venv,
            expected_count=0,
            matched_count=0,
            missing_packages=(),
            mismatched_packages=(),
            duplicate_packages=(),
            lockfile_sha256=actual_lock_sha,
            manifest_sha256=manifest_sha256,
            elapsed_ms=(time.perf_counter() - t_start) * 1000.0,
            record_verification="skipped",
            record_mismatches=(),
            record_elapsed_ms=None,
            detail=(
                f"Environment {resolved_env_key!r} is not listed in "
                "requirements.manifest.json."
            ),
        )
    )

  expected_packages: dict[str, str] = {
      normalize_package_name(str(k)): str(v) for k, v in raw_expected.items()
  }

  installed = (
      installed_distributions
      if installed_distributions is not None
      else _collect_installed_distributions()
  )

  missing: list[str] = []
  mismatched: list[dict[str, str]] = []
  duplicates: list[dict[str, Any]] = []
  matched_count = 0

  for pkg in sorted(expected_packages):
    expected_ver = expected_packages[pkg]
    dists = installed.get(pkg)
    if not dists:
      missing.append(pkg)
      continue
    if len(dists) > 1:
      duplicates.append({
          "package": pkg,
          "versions": [str(d.version) for d in dists],
      })
    installed_ver = str(dists[0].version)
    if installed_ver != expected_ver:
      mismatched.append({
          "package": pkg,
          "expected": expected_ver,
          "installed": installed_ver,
      })
    elif len(dists) == 1:
      matched_count += 1

  record_verification = "skipped"
  record_mismatches: list[dict[str, str]] = []
  record_elapsed_ms: float | None = None
  if verify_record:
    record_mismatches, record_elapsed_ms = _verify_distribution_records(
        expected_packages, installed
    )
    record_verification = "mismatch" if record_mismatches else "ok"

  has_drift = bool(missing or mismatched or duplicates or record_mismatches)
  status = "drift" if has_drift else "ok"
  elapsed_ms = (time.perf_counter() - t_start) * 1000.0

  return _finish(
      DependencyCheckResult(
          status=status,
          environment_key=resolved_env_key,
          in_venv=in_venv,
          expected_count=len(expected_packages),
          matched_count=matched_count,
          missing_packages=tuple(missing),
          mismatched_packages=tuple(mismatched),
          duplicate_packages=tuple(duplicates),
          lockfile_sha256=actual_lock_sha,
          manifest_sha256=manifest_sha256,
          elapsed_ms=elapsed_ms,
          record_verification=record_verification,
          record_mismatches=tuple(record_mismatches),
          record_elapsed_ms=record_elapsed_ms,
      )
  )


def _format_drift_summary(result: DependencyCheckResult) -> str:
  parts: list[str] = []
  if result.missing_packages:
    sample = ", ".join(result.missing_packages[:5])
    suffix = " ..." if len(result.missing_packages) > 5 else ""
    parts.append(f"missing({len(result.missing_packages)}): {sample}{suffix}")
  if result.mismatched_packages:
    sample = ", ".join(
        f"{m['package']}=={m['installed']} (expected {m['expected']})"
        for m in result.mismatched_packages[:5]
    )
    suffix = " ..." if len(result.mismatched_packages) > 5 else ""
    parts.append(
        f"mismatched({len(result.mismatched_packages)}): {sample}{suffix}"
    )
  if result.duplicate_packages:
    sample = ", ".join(d["package"] for d in result.duplicate_packages[:5])
    suffix = " ..." if len(result.duplicate_packages) > 5 else ""
    parts.append(
        f"duplicate({len(result.duplicate_packages)}): {sample}{suffix}"
    )
  if result.record_mismatches:
    parts.append(f"record_mismatches({len(result.record_mismatches)})")
  if result.detail:
    parts.append(result.detail)
  return "; ".join(parts) if parts else result.status


def format_run_log_line(result: DependencyCheckResult) -> str:
  """Formats a single run-log line for the dependency check outcome.

  On a passing check, intentionally avoids words matched by integration-test
  problem scanners (error/warning/failed/exception/fatal).
  """
  if result.status == "ok":
    return (
        "Dependency lock check: ok "
        f"({result.matched_count}/{result.expected_count} packages matched, "
        f"env={result.environment_key}, in_venv={result.in_venv}, "
        f"{result.elapsed_ms:.1f} ms)"
    )
  summary = _format_drift_summary(result)
  headline = (
      "Dependency drift detected"
      if result.status == "drift"
      else "Dependency lock check could not verify this environment"
  )
  remediation = _REMEDIATION_HINTS.get(
      result.status, _REMEDIATION_HINTS["drift"]
  )
  return (
      f"[WARNING] {headline} (status={result.status}, "
      f"env={result.environment_key}, in_venv={result.in_venv}): {summary}. "
      f"{remediation}"
  )


_REMEDIATION_HINTS = {
    "drift": (
        "Reinstall in a fresh venv with: "
        "pip install --require-hashes -r requirements.lock"
    ),
    "unsupported_environment": (
        "This Python version or OS is not covered by requirements.lock; use a "
        "supported Python (see README > Python Version), then install with: "
        "pip install --require-hashes -r requirements.lock"
    ),
    "manifest_stale": (
        "requirements.manifest.json does not match requirements.lock; "
        "re-download the release or regenerate it with: "
        "python3 tools/generate_lock_manifest.py"
    ),
    "manifest_missing": (
        "The checkout is incomplete; re-download the release so "
        "requirements.manifest.json is present"
    ),
    "manifest_invalid": (
        "requirements.manifest.json is unreadable or malformed; re-download "
        "the release or regenerate it with: "
        "python3 tools/generate_lock_manifest.py"
    ),
}


def _env_flag_enabled(name: str) -> bool:
  return os.environ.get(name, "").strip().lower() in _TRUTHY_ENV_VALUES


def run_startup_check(
    *,
    strict: bool | None = None,
    verify_record: bool | None = None,
) -> DependencyCheckResult:
  """Runs the cached accidental-drift check at application startup.

  Fails closed (exits with status code 2) by default whenever installed
  packages drift from requirements.lock. Set MIGRATION_PLANNER_ALLOW_DRIFT=1
  (or pass strict=False) to warn and continue during local development.
  Never opens blocking GUI dialogs.
  """
  use_strict = (
      not _env_flag_enabled(ALLOW_DRIFT_ENV_VAR) if strict is None else strict
  )
  use_record = (
      _env_flag_enabled(VERIFY_RECORD_ENV_VAR)
      if verify_record is None
      else verify_record
  )
  result = check_dependencies(verify_record=use_record, use_cache=True)

  if result.status != "ok":
    msg = format_run_log_line(result)
    if use_strict:
      print(
          f"{msg}\n"
          "Startup blocked because this environment does not match "
          "requirements.lock (set MIGRATION_PLANNER_ALLOW_DRIFT=1 to bypass "
          "for local development).",
          file=sys.stderr,
      )
      raise SystemExit(2)
    print(
        f"{msg} (continuing because {ALLOW_DRIFT_ENV_VAR} is set)",
        file=sys.stderr,
    )

  return result


def main(argv: list[str] | None = None) -> int:
  parser = argparse.ArgumentParser(
      description=(
          "Check installed Python packages for accidental drift against "
          "requirements.manifest.json (generated from requirements.lock)."
      )
  )
  parser.add_argument(
      "--strict",
      action="store_true",
      default=True,
      help=(
          "Exit with non-zero code if any drift or manifest issue is found "
          "(default behavior)."
      ),
  )
  parser.add_argument(
      "--allow-drift",
      action="store_true",
      help="Warn only and exit 0 even if dependency drift is detected.",
  )
  parser.add_argument(
      "--verify-record",
      action="store_true",
      help=(
          "Also verify PEP 376 RECORD SHA-256 digests for locked distributions "
          "(slower; useful for diagnostics and platform benchmarking)."
      ),
  )
  parser.add_argument(
      "--json",
      dest="as_json",
      action="store_true",
      help="Print structured JSON output.",
  )
  args = parser.parse_args(argv)

  result = check_dependencies(
      verify_record=args.verify_record,
      use_cache=False,
  )
  if args.as_json:
    print(json.dumps(result.to_dict(), indent=2))
  else:
    print(format_run_log_line(result))

  if not args.allow_drift and args.strict and result.status != "ok":
    return 2
  return 0


if __name__ == "__main__":
  raise SystemExit(main())
