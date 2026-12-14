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

"""Unit tests for legacy Chat artifact cleanup and AuditLogger removal."""

import os
import tempfile
import unittest

from util import legacy_cleanup
from util import state_registry


class LegacyCleanupTest(unittest.TestCase):
  """Tests cleanup of legacy SQLite cache and audit files."""

  def test_removes_legacy_sqlite_and_audit_files_and_empty_data_dir(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      data_dir = os.path.join(tmpdir, "data")
      outputs_dir = os.path.join(tmpdir, "outputs")
      os.makedirs(data_dir)
      os.makedirs(outputs_dir)

      targets = [
          os.path.join(data_dir, "chat_migration_v2.db"),
          os.path.join(data_dir, "chat_migration_v2.db-wal"),
          os.path.join(data_dir, "chat_migration_v2.db-shm"),
          os.path.join(outputs_dir, "audit_events.jsonl"),
      ]
      for path in targets:
        with open(path, "w", encoding="utf-8") as f:
          f.write("legacy")

      removed = legacy_cleanup.cleanup_legacy_chat_artifacts(base_dir=tmpdir)
      self.assertEqual(len(removed), len(targets))
      for path in targets:
        self.assertFalse(os.path.exists(path))
      self.assertFalse(os.path.exists(data_dir))
      self.assertTrue(os.path.isdir(outputs_dir))

      # Calling a second time is a no-op.
      self.assertEqual(
          legacy_cleanup.cleanup_legacy_chat_artifacts(base_dir=tmpdir), []
      )

  def test_preserves_non_empty_data_dir_and_unrelated_files(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      data_dir = os.path.join(tmpdir, "data")
      os.makedirs(data_dir)
      legacy_db = os.path.join(data_dir, "chat_migration_v2.db")
      keep_file = os.path.join(data_dir, "keep.txt")
      for path in (legacy_db, keep_file):
        with open(path, "w", encoding="utf-8") as f:
          f.write("content")

      removed = legacy_cleanup.cleanup_legacy_chat_artifacts(base_dir=tmpdir)
      self.assertEqual(len(removed), 1)
      self.assertFalse(os.path.exists(legacy_db))
      self.assertTrue(os.path.exists(keep_file))
      self.assertTrue(os.path.isdir(data_dir))

  def test_skips_symlinked_legacy_artifacts(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      outside_file = os.path.join(tmpdir, "outside.txt")
      with open(outside_file, "w", encoding="utf-8") as f:
        f.write("keep")

      work_dir = os.path.join(tmpdir, "work")
      data_dir = os.path.join(work_dir, "data")
      os.makedirs(data_dir)
      symlink_path = os.path.join(data_dir, "chat_migration_v2.db")
      os.symlink(outside_file, symlink_path)

      removed = legacy_cleanup.cleanup_legacy_chat_artifacts(base_dir=work_dir)
      self.assertEqual(removed, [])
      self.assertTrue(os.path.exists(outside_file))
      self.assertTrue(os.path.islink(symlink_path))

  def test_audit_logger_removed_from_state_registry(self):
    self.assertFalse(hasattr(state_registry, "AuditLogger"))


if __name__ == "__main__":
  unittest.main()
