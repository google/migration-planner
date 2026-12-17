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

"""Generate or verify the per-OS/per-Python dependency manifest from requirements.lock.

Reads a universal hash-pinned `requirements.lock` (compiled with
`uv pip compile --universal --generate-hashes --python-version 3.11`) and
produces `requirements.manifest.json`, mapping each supported
`<sys_platform>:<major>.<minor>` environment to its expected normalized package
versions so `util/dependency_guard.py` can perform fast stdlib-only drift checks
at startup.

Usage:
  python3 tools/generate_lock_manifest.py           # Write
  requirements.manifest.json
  python3 tools/generate_lock_manifest.py --check   # Fail if manifest is stale
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys
from typing import Any

from packaging.markers import Marker
from packaging.markers import Variable

SCHEMA_VERSION = 1
DEFAULT_LOCKFILE_NAME = "requirements.lock"
DEFAULT_MANIFEST_NAME = "requirements.manifest.json"

SUPPORTED_PLATFORMS: dict[str, dict[str, str]] = {
    "linux": {
        "os_name": "posix",
        "sys_platform": "linux",
        "platform_system": "Linux",
    },
    "darwin": {
        "os_name": "posix",
        "sys_platform": "darwin",
        "platform_system": "Darwin",
    },
    "win32": {
        "os_name": "nt",
        "sys_platform": "win32",
        "platform_system": "Windows",
    },
}

SUPPORTED_PYTHON_MINORS: tuple[str, ...] = ("3.11", "3.12", "3.13")

SUPPORTED_MARKER_VARS: frozenset[str] = frozenset({
    "os_name",
    "sys_platform",
    "platform_system",
    "python_version",
    "python_full_version",
    "implementation_name",
    "platform_python_implementation",
})

_PIN_PATTERN = re.compile(
    r"^(?P<name>[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?)"
    r"==(?P<version>[^\s;]+)"
    r"(?:\s*;\s*(?P<marker>[^\\]+?))?$"
)
_HASH_PATTERN = re.compile(r"^--hash=sha256:[0-9a-fA-F]{64}$")
_PEP503_PATTERN = re.compile(r"[-_.]+")


def normalize_package_name(name: str) -> str:
  """Normalizes a Python distribution name per PEP 503."""
  return _PEP503_PATTERN.sub("-", name).lower()


def compute_lf_sha256(path: Path) -> str:
  """Computes SHA-256 over LF-normalized file bytes for cross-platform stability."""
  raw = path.read_bytes().replace(b"\r\n", b"\n")
  return hashlib.sha256(raw).hexdigest()


def _logical_lines(text: str) -> list[str]:
  """Joins backslash-continued lines and strips comments and blanks."""
  entries: list[str] = []
  buffer = ""
  for raw_line in text.splitlines():
    # Strip inline comments only outside hashes/markers (lockfile comments are
    # preceded by whitespace or at start of line).
    stripped = raw_line.strip()
    if not stripped or stripped.startswith("#"):
      if buffer:
        entries.append(buffer.strip())
        buffer = ""
      continue

    if "#" in stripped:
      stripped = re.sub(r"\s+#.*$", "", stripped).strip()

    if stripped.endswith("\\"):
      buffer += " " + stripped[:-1].strip()
    else:
      buffer += " " + stripped
      entries.append(buffer.strip())
      buffer = ""

  if buffer.strip():
    entries.append(buffer.strip())
  return entries


def _collect_marker_variables(node: Any, out: set[str]) -> None:
  """Recursively extracts Variable names from a parsed packaging Marker tree."""
  if isinstance(node, Variable):
    out.add(str(node))
  elif isinstance(node, (list, tuple)):
    for item in node:
      _collect_marker_variables(item, out)


def parse_lockfile(lock_text: str) -> list[dict[str, Any]]:
  """Parses a hash-pinned requirements.lock into validated pin records.

  Raises:
    ValueError: If any entry is unpinned, lacks valid SHA-256 hashes, uses
      unsupported pip options, or references an unsupported marker variable.
  """
  pins: list[dict[str, Any]] = []
  for entry in _logical_lines(lock_text):
    if entry.startswith(("-r ", "--requirement", "-e ", "--editable", "--")):
      raise ValueError(f"Unsupported directive in lockfile: {entry!r}")

    # Split requirement + optional marker from trailing --hash= tokens.
    parts = entry.split("--hash=")
    spec_part = parts[0].strip()
    hash_tokens = [f"--hash={p.strip()}" for p in parts[1:]]

    if not hash_tokens:
      raise ValueError(
          f"Lockfile entry is missing --hash=sha256: {spec_part!r}"
      )
    for token in hash_tokens:
      if not _HASH_PATTERN.match(token):
        raise ValueError(f"Invalid hash token in lockfile: {token!r}")

    match = _PIN_PATTERN.match(spec_part)
    if not match:
      raise ValueError(
          f"Lockfile entry is not an exact 'pkg==version' pin: {spec_part!r}"
      )

    pkg_name = normalize_package_name(match.group("name"))
    version = match.group("version")
    marker_str = (match.group("marker") or "").strip()

    marker: Marker | None = None
    if marker_str:
      marker = Marker(marker_str)
      used_vars: set[str] = set()
      _collect_marker_variables(marker._markers, used_vars)
      unknown_vars = used_vars - SUPPORTED_MARKER_VARS
      if unknown_vars:
        raise ValueError(
            f"Lockfile marker for {pkg_name}=={version} uses unsupported "
            f"variable(s) {sorted(unknown_vars)}: {marker_str!r}. "
            "Extend SUPPORTED_MARKER_VARS and environment matrix."
        )

    pins.append({
        "package": pkg_name,
        "version": version,
        "marker": marker,
        "marker_str": marker_str,
        "hash_count": len(hash_tokens),
    })

  if not pins:
    raise ValueError("Lockfile contains no pinned packages.")
  return pins


def _make_marker_env(
    sys_platform: str, py_minor: str, patch: int
) -> dict[str, str]:
  base = SUPPORTED_PLATFORMS[sys_platform]
  return {
      **base,
      "python_version": py_minor,
      "python_full_version": f"{py_minor}.{patch}",
      "implementation_name": "cpython",
      "platform_python_implementation": "CPython",
  }


def build_manifest(lockfile_path: Path) -> dict[str, Any]:
  """Builds the per-OS/per-Python manifest dictionary from a lockfile."""
  lock_text = lockfile_path.read_text(encoding="utf-8")
  pins = parse_lockfile(lock_text)
  lockfile_sha256 = compute_lf_sha256(lockfile_path)

  environments: dict[str, dict[str, str]] = {}
  for sys_platform in sorted(SUPPORTED_PLATFORMS):
    for py_minor in SUPPORTED_PYTHON_MINORS:
      env_key = f"{sys_platform}:{py_minor}"
      low_env = _make_marker_env(sys_platform, py_minor, 0)
      high_env = _make_marker_env(sys_platform, py_minor, 99)

      env_packages: dict[str, str] = {}
      for pin in pins:
        marker: Marker | None = pin["marker"]
        if marker is None:
          applies = True
        else:
          applies_low = bool(marker.evaluate(low_env))
          applies_high = bool(marker.evaluate(high_env))
          if applies_low != applies_high:
            raise ValueError(
                f"Marker for {pin['package']}=={pin['version']} depends on "
                f"Python patch version within {py_minor}: {pin['marker_str']!r}"
            )
          applies = applies_low

        if not applies:
          continue

        pkg = pin["package"]
        ver = pin["version"]
        if pkg in env_packages and env_packages[pkg] != ver:
          raise ValueError(
              f"Conflicting versions for {pkg} in {env_key}: "
              f"{env_packages[pkg]} vs {ver}"
          )
        env_packages[pkg] = ver

      environments[env_key] = dict(sorted(env_packages.items()))

  return {
      "schema_version": SCHEMA_VERSION,
      "lockfile": lockfile_path.name,
      "lockfile_sha256": lockfile_sha256,
      "environments": environments,
  }


def serialize_manifest(manifest: dict[str, Any]) -> str:
  """Serializes a manifest deterministically with LF line endings."""
  return json.dumps(manifest, indent=2, sort_keys=False) + "\n"


def main(argv: list[str] | None = None) -> int:
  repo_root = Path(__file__).resolve().parent.parent
  parser = argparse.ArgumentParser(
      description=(
          "Generate or verify requirements.manifest.json from"
          " requirements.lock."
      )
  )
  parser.add_argument(
      "--lockfile",
      type=Path,
      default=repo_root / DEFAULT_LOCKFILE_NAME,
      help="Path to universal hash-pinned requirements.lock.",
  )
  parser.add_argument(
      "--output",
      type=Path,
      default=repo_root / DEFAULT_MANIFEST_NAME,
      help="Path to output requirements.manifest.json.",
  )
  parser.add_argument(
      "--check",
      action="store_true",
      help=(
          "Verify that the existing manifest matches the lockfile without"
          " modifying it."
      ),
  )
  args = parser.parse_args(argv)

  manifest = build_manifest(args.lockfile)
  rendered = serialize_manifest(manifest)

  if args.check:
    if not args.output.is_file():
      print(f"Manifest missing: {args.output}", file=sys.stderr)
      return 1
    existing = args.output.read_text(encoding="utf-8").replace("\r\n", "\n")
    if existing != rendered:
      print(
          f"Manifest out of date: {args.output} does not match {args.lockfile}."
          " Re-run: python3 tools/generate_lock_manifest.py",
          file=sys.stderr,
      )
      return 1
    print(
        f"OK: {args.output.name} matches {args.lockfile.name}"
        f" ({len(manifest['environments'])} environments)."
    )
    return 0

  args.output.write_bytes(rendered.encode("utf-8"))
  print(
      f"Wrote {args.output} ({len(manifest['environments'])} environments, "
      f"lockfile sha256={manifest['lockfile_sha256'][:12]}...)."
  )
  return 0


if __name__ == "__main__":
  raise SystemExit(main())
