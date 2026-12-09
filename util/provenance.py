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

"""Runtime provenance manifest writer for Migration Planner output folders.

Writes a separate `outputs/<timestamp>/manifest.json` containing tool version,
execution mode, accidental-drift lockfile check result, commit SHA (from
`.gitattributes` `export-subst` in GitHub source archives, falling back to
pure-Python `.git/HEAD` reading in live checkouts), and SHA-256 hashes of all
generated CSV outputs.

CSV report and batch files are never modified, preserving compatibility with
site-report and Entity CSV re-imports. The manifest is explicitly labeled as
an informational support signal, not cryptographic proof of integrity.
"""

from __future__ import annotations

from datetime import datetime
from datetime import timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import tempfile
from typing import Any

from util import _build_info
from util import dependency_guard

MANIFEST_SCHEMA_VERSION = 1
MANIFEST_FILENAME = "manifest.json"
PROVENANCE_NOTICE = (
    "Informational support signal only — not cryptographic proof of integrity "
    "or tamper resistance."
)

_SHA40_RE = re.compile(r"^[0-9a-fA-F]{40}$")
_TAG_RE = re.compile(r"\btag:\s*v?([0-9A-Za-z._+-]+)")
_SAFE_LABEL_RE = re.compile(r"^[a-zA-Z0-9_.-]{1,64}$")
_HASH_CHUNK_BYTES = 65536
ARCHIVAL_FILENAME = "build_archival.txt"
_ARCHIVAL_MAX_BYTES = 8192


def _default_repo_root() -> Path:
  return Path(__file__).resolve().parent.parent


def _default_archival_path() -> Path:
  return Path(__file__).resolve().parent / ARCHIVAL_FILENAME


def _read_archival_fields(archival_path: Path) -> dict[str, str]:
  """Parses 'key: value' lines from the export-subst archival text file.

  The file is only ever read as bounded text; unexpanded placeholders
  ("$Format:...$") are treated as absent.
  """
  fields: dict[str, str] = {}
  try:
    if not archival_path.is_file() or archival_path.is_symlink():
      return fields
    with archival_path.open("r", encoding="utf-8", errors="replace") as fh:
      text = fh.read(_ARCHIVAL_MAX_BYTES)
  except OSError:
    return fields
  for raw_line in text.splitlines():
    line = raw_line.strip()
    if not line or line.startswith("#") or ":" not in line:
      continue
    key, value = line.split(":", 1)
    value = value.strip()
    if value and not value.startswith("$Format:"):
      fields[key.strip().lower()] = value
  return fields


def _is_within_directory(candidate: Path, directory: Path) -> bool:
  """Returns True iff resolved candidate is strictly inside resolved directory."""
  dir_resolved = directory.resolve()
  cand_resolved = candidate.resolve()
  return str(cand_resolved).startswith(str(dir_resolved) + os.sep)


def _locate_git_dir(repo_root: Path) -> Path | None:
  """Locates the .git directory (or linked worktree gitdir) without subprocesses."""
  dot_git = repo_root / ".git"
  if dot_git.is_symlink():
    return None
  if dot_git.is_dir():
    return dot_git.resolve()
  if dot_git.is_file():
    try:
      first_line = dot_git.read_text(encoding="utf-8", errors="replace").splitlines()[0].strip()
    except (OSError, IndexError):
      return None
    if not first_line.startswith("gitdir:"):
      return None
    raw_gitdir = first_line[len("gitdir:"):].strip()
    if not raw_gitdir:
      return None
    candidate = Path(raw_gitdir)
    if not candidate.is_absolute():
      candidate = repo_root / candidate
    try:
      resolved = candidate.resolve()
    except OSError:
      return None
    if resolved.is_dir() and (resolved / "HEAD").is_file():
      return resolved
  return None


def _read_packed_ref(git_dir: Path, ref_name: str) -> str | None:
  """Looks up ref_name inside packed-refs (checking commondir for worktrees)."""
  search_dirs = [git_dir]
  commondir_file = git_dir / "commondir"
  if commondir_file.is_file() and not commondir_file.is_symlink():
    try:
      rel_common = commondir_file.read_text(encoding="utf-8").strip()
      if rel_common:
        common = (git_dir / rel_common).resolve()
        if common.is_dir() and common != git_dir:
          search_dirs.append(common)
    except OSError:
      pass

  for base_dir in search_dirs:
    packed = base_dir / "packed-refs"
    if not packed.is_file() or packed.is_symlink():
      continue
    try:
      for raw_line in packed.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or line.startswith("^"):
          continue
        parts = line.split(None, 1)
        if len(parts) == 2 and parts[1] == ref_name and _SHA40_RE.match(parts[0]):
          return parts[0].lower()
    except OSError:
      continue
  return None


def _read_git_head_sha(repo_root: Path) -> str | None:
  """Reads the current HEAD 40-char commit SHA from .git without spawning git."""
  git_dir = _locate_git_dir(repo_root)
  if git_dir is None:
    return None

  head_file = git_dir / "HEAD"
  if not head_file.is_file() or head_file.is_symlink():
    return None

  try:
    head_content = head_file.read_text(encoding="utf-8", errors="replace").strip()
  except OSError:
    return None

  if _SHA40_RE.match(head_content):
    return head_content.lower()

  if not head_content.startswith("ref:"):
    return None

  ref_name = head_content[len("ref:"):].strip()
  if not ref_name or "\\" in ref_name or ref_name.startswith("/"):
    return None
  ref_parts = ref_name.split("/")
  if any(part in ("", ".", "..") for part in ref_parts):
    return None

  ref_path = git_dir.joinpath(*ref_parts)
  if not _is_within_directory(ref_path, git_dir):
    return None

  if ref_path.is_file() and not ref_path.is_symlink():
    try:
      sha = ref_path.read_text(encoding="utf-8", errors="replace").strip()
      if _SHA40_RE.match(sha):
        return sha.lower()
    except OSError:
      return None

  # Worktrees store shared refs in commondir.
  commondir_file = git_dir / "commondir"
  if commondir_file.is_file() and not commondir_file.is_symlink():
    try:
      rel_common = commondir_file.read_text(encoding="utf-8").strip()
      if rel_common:
        common = (git_dir / rel_common).resolve()
        common_ref = common.joinpath(*ref_parts)
        if (
            _is_within_directory(common_ref, common)
            and common_ref.is_file()
            and not common_ref.is_symlink()
        ):
          sha = common_ref.read_text(encoding="utf-8", errors="replace").strip()
          if _SHA40_RE.match(sha):
            return sha.lower()
    except OSError:
      pass

  return _read_packed_ref(git_dir, ref_name)


def resolve_build_info(
    repo_root: Path | None = None,
    build_info_module: Any = _build_info,
    archival_path: Path | None = None,
) -> dict[str, Any]:
  """Resolves tool name, version, commit SHA, and commit SHA source.

  Order: export-subst values in util/build_archival.txt (source archives),
  then a pure-Python read of .git/HEAD (live checkouts), else unknown.
  """
  tool_name = str(getattr(build_info_module, "TOOL_NAME", "migration-planner"))
  tool_version = str(getattr(build_info_module, "TOOL_VERSION", "unknown"))
  archival = _read_archival_fields(archival_path or _default_archival_path())
  archive_sha = archival.get("node", "")
  archive_refs = archival.get("ref-names", "")

  if _SHA40_RE.match(archive_sha):
    if archive_refs:
      tag_match = _TAG_RE.search(archive_refs)
      if tag_match:
        tool_version = tag_match.group(1)
    return {
        "name": tool_name,
        "version": tool_version,
        "commit_sha": archive_sha.lower(),
        "commit_source": "git_archive_export_subst",
    }

  root = (repo_root or _default_repo_root()).resolve()
  git_sha = _read_git_head_sha(root)
  if git_sha is not None:
    return {
        "name": tool_name,
        "version": tool_version,
        "commit_sha": git_sha,
        "commit_source": "git_head",
    }

  return {
      "name": tool_name,
      "version": tool_version,
      "commit_sha": None,
      "commit_source": "unknown",
  }


def _hash_file_sha256(path: Path) -> tuple[str, int]:
  """Streams a file in fixed chunks and returns (hex_sha256, size_bytes)."""
  digest = hashlib.sha256()
  total_bytes = 0
  with path.open("rb") as fh:
    while True:
      chunk = fh.read(_HASH_CHUNK_BYTES)
      if not chunk:
        break
      digest.update(chunk)
      total_bytes += len(chunk)
  return digest.hexdigest(), total_bytes


def hash_output_directory(output_dir: str | Path) -> list[dict[str, Any]]:
  """Hashes all regular files inside output_dir, excluding manifest.json.

  Symlinks are skipped and every file path is verified to resolve strictly
  within output_dir.
  """
  root = Path(output_dir).resolve()
  if not root.is_dir():
    raise FileNotFoundError(f"Output directory does not exist: {output_dir!r}")

  entries: list[dict[str, Any]] = []
  for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
    current = Path(dirpath)
    # Prune symlinked subdirectories and keep traversal deterministic.
    dirnames[:] = sorted(
        d for d in dirnames if not (current / d).is_symlink()
    )
    for filename in sorted(filenames):
      if current == root and filename == MANIFEST_FILENAME:
        continue
      file_path = current / filename
      if file_path.is_symlink():
        continue
      if not _is_within_directory(file_path, root):
        continue
      if not file_path.is_file():
        continue
      sha256_hex, size_bytes = _hash_file_sha256(file_path)
      rel_posix = file_path.relative_to(root).as_posix()
      entries.append({
          "path": rel_posix,
          "size_bytes": size_bytes,
          "sha256": sha256_hex,
      })

  entries.sort(key=lambda item: item["path"])
  return entries


def _sanitize_label(value: str, fallback: str) -> str:
  cleaned = str(value or "").strip()
  if _SAFE_LABEL_RE.match(cleaned):
    return cleaned
  return fallback


def write_provenance_manifest(
    output_dir: str | Path,
    *,
    workload: str,
    execution_mode: str,
    source: str,
    dependency_check: dependency_guard.DependencyCheckResult | None = None,
    repo_root: Path | None = None,
    build_info_module: Any = _build_info,
    archival_path: Path | None = None,
) -> Path:
  """Writes outputs/<timestamp>/manifest.json atomically and returns its path.

  Never includes credentials, tenant identifiers, user emails, site URLs,
  uploaded CSV file paths, or local absolute filesystem paths.
  """
  root = Path(output_dir).resolve()
  if not root.is_dir():
    raise FileNotFoundError(f"Output directory does not exist: {output_dir!r}")

  dep_result = (
      dependency_check
      if dependency_check is not None
      else dependency_guard.check_dependencies(repo_root=repo_root, use_cache=True)
  )

  manifest: dict[str, Any] = {
      "schema_version": MANIFEST_SCHEMA_VERSION,
      "provenance_notice": PROVENANCE_NOTICE,
      "generated_at_utc": datetime.now(timezone.utc).strftime(
          "%Y-%m-%dT%H:%M:%SZ"
      ),
      "tool": resolve_build_info(
          repo_root=repo_root,
          build_info_module=build_info_module,
          archival_path=archival_path,
      ),
      "runtime": {
          "python_version": ".".join(str(part) for part in sys.version_info[:3]),
          "platform": sys.platform,
          "in_venv": dep_result.in_venv,
      },
      "execution": {
          "workload": _sanitize_label(workload, "unknown"),
          "mode": _sanitize_label(execution_mode, "unknown"),
          "source": _sanitize_label(source, "unknown"),
      },
      "dependency_check": dep_result.to_dict(),
      "outputs": hash_output_directory(root),
  }

  payload = json.dumps(manifest, indent=2) + "\n"
  target_path = root / MANIFEST_FILENAME

  tmp_path: Path | None = None
  try:
    with tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        dir=root,
        prefix=".manifest_",
        suffix=".tmp",
        delete=False,
    ) as tmp_file:
      tmp_file.write(payload)
      tmp_file.flush()
      tmp_path = Path(tmp_file.name)
    os.replace(tmp_path, target_path)
  except Exception:
    if tmp_path is not None:
      try:
        tmp_path.unlink(missing_ok=True)
      except OSError:
        pass
    raise

  return target_path
