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

"""Cleanup helpers for legacy local Chat scan artifacts."""

import logging
import os
from typing import List, Optional

from util import file_security

logger = logging.getLogger(__name__)

LEGACY_CHAT_ARTIFACT_REL_PATHS = (
    os.path.join("data", "chat_migration_v2.db"),
    os.path.join("data", "chat_migration_v2.db-wal"),
    os.path.join("data", "chat_migration_v2.db-shm"),
    os.path.join("outputs", "audit_events.jsonl"),
)


def _remove_file_if_regular(base_real: str, rel_path: str) -> Optional[str]:
  """Removes a single legacy regular file inside base_real if present."""
  candidate = os.path.normpath(os.path.join(base_real, rel_path))
  if not os.path.lexists(candidate):
    return None
  if file_security.is_link_or_junction(candidate):
    logger.warning("Skipping symlinked legacy artifact: %s", candidate)
    return None
  parent_dir = os.path.dirname(candidate)
  if file_security.is_link_or_junction(parent_dir):
    logger.warning(
        "Skipping legacy artifact under symlinked directory: %s", candidate
    )
    return None
  resolved = os.path.normpath(os.path.realpath(candidate))
  if not resolved.startswith(base_real + os.sep):
    logger.warning(
        "Skipping legacy artifact outside base directory: %s", candidate
    )
    return None
  if not os.path.isfile(candidate):
    return None
  try:
    os.remove(candidate)
    logger.info("Removed legacy local artifact: %s", candidate)
    return candidate
  except OSError as err:
    logger.warning("Failed to remove legacy artifact %s: %s", candidate, err)
    return None


def cleanup_legacy_chat_artifacts(base_dir: Optional[str] = None) -> List[str]:
  """Removes legacy local Chat cache and audit files from previous versions.

  Args:
    base_dir: Optional root directory to inspect. Defaults to the current
      working directory (and the repository root if different).

  Returns:
    List of file paths that were removed.
  """
  if base_dir is not None:
    search_roots = [os.path.normpath(os.path.realpath(base_dir))]
  else:
    cwd_real = os.path.normpath(os.path.realpath(os.getcwd()))
    repo_root = os.path.normpath(
        os.path.realpath(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        )
    )
    search_roots = [cwd_real]
    if repo_root != cwd_real:
      search_roots.append(repo_root)

  removed: List[str] = []
  for root in search_roots:
    if not os.path.isdir(root):
      continue
    for rel_path in LEGACY_CHAT_ARTIFACT_REL_PATHS:
      deleted = _remove_file_if_regular(root, rel_path)
      if deleted:
        removed.append(deleted)

    legacy_data_dir = os.path.join(root, "data")
    if os.path.isdir(legacy_data_dir) and not file_security.is_link_or_junction(
        legacy_data_dir
    ):
      try:
        if not os.listdir(legacy_data_dir):
          os.rmdir(legacy_data_dir)
      except OSError as err:
        logger.warning(
            "Failed to remove empty legacy data directory %s: %s",
            legacy_data_dir,
            err,
        )

  return removed
