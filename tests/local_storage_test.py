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

"""Unit tests for per-user local output storage and file permissions."""

import os
import stat
import tempfile
import unittest
from unittest import mock

from util import file_security
from util import local_storage


class LocalStorageTest(unittest.TestCase):
  """Tests per-user outputs directory resolution and permission helpers."""

  def test_get_outputs_dir_creates_owner_only_dirs_and_rejects_traversal(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      app_dir = os.path.join(tmpdir, local_storage.APP_DATA_DIR_NAME)
      with mock.patch.object(
          local_storage, "get_app_data_dir", return_value=app_dir
      ):
        run_dir = local_storage.get_outputs_dir("20261209_120000")
        self.assertTrue(os.path.isdir(run_dir))
        self.assertEqual(
            run_dir,
            os.path.join(
                os.path.realpath(app_dir), "outputs", "20261209_120000"
            ),
        )
        if os.name == "posix":
          self.assertEqual(stat.S_IMODE(os.stat(run_dir).st_mode), 0o700)
          self.assertEqual(
              stat.S_IMODE(
                  os.stat(os.path.join(app_dir, "outputs")).st_mode
              ),
              0o700,
          )

        for bad_subdir in ("", ".", "..", "../escape", "a/b", "a\\b", "a b"):
          with self.assertRaises(ValueError):
            local_storage.get_outputs_dir(bad_subdir)

  def test_restrict_file_permissions_sets_0600_and_rejects_symlinks(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      file_path = os.path.join(tmpdir, "report.csv")
      with open(file_path, "w", encoding="utf-8") as f:
        f.write("col\nval\n")
      if os.name == "posix":
        os.chmod(file_path, 0o644)

      local_storage.restrict_file_permissions(file_path)
      if os.name == "posix":
        self.assertEqual(stat.S_IMODE(os.stat(file_path).st_mode), 0o600)

      symlink_path = os.path.join(tmpdir, "link.csv")
      os.symlink(file_path, symlink_path)
      with self.assertRaises(ValueError):
        local_storage.restrict_file_permissions(symlink_path)

  def test_ensure_private_dir_rejects_symlinks(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      real_dir = os.path.join(tmpdir, "real")
      os.makedirs(real_dir)
      symlink_dir = os.path.join(tmpdir, "link_dir")
      os.symlink(real_dir, symlink_dir)
      with self.assertRaises(ValueError):
        local_storage.ensure_private_dir(symlink_dir)

  def test_permission_helpers_are_shared_with_file_security(self):
    # Windows ACL behaviour is covered in tests/util/file_security_test.py.
    self.assertIs(
        local_storage.ensure_private_dir, file_security.ensure_private_dir
    )
    self.assertIs(
        local_storage.restrict_file_permissions,
        file_security.restrict_file_permissions,
    )

  def test_get_certificates_dir_is_owner_only_child_of_app_data(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      app_dir = os.path.join(tmpdir, local_storage.APP_DATA_DIR_NAME)
      with mock.patch.object(
          local_storage, "get_app_data_dir", return_value=app_dir
      ):
        cert_dir = local_storage.get_certificates_dir()
      self.assertEqual(
          cert_dir,
          os.path.join(app_dir, local_storage.CERTIFICATES_DIR_NAME),
      )
      self.assertTrue(os.path.isdir(cert_dir))
      if os.name == "posix":
        self.assertEqual(stat.S_IMODE(os.stat(cert_dir).st_mode), 0o700)

  def test_get_app_data_dir_respects_xdg_within_home_and_rejects_outside(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      fake_home = os.path.realpath(os.path.join(tmpdir, "home"))
      xdg_inside = os.path.join(fake_home, "custom_share")
      outside_dir = os.path.join(tmpdir, "outside")
      os.makedirs(fake_home)
      os.makedirs(outside_dir)

      with mock.patch.object(
          local_storage.os.path, "expanduser", return_value=fake_home
      ), mock.patch.object(
          local_storage.os, "name", "posix"
      ), mock.patch.object(
          local_storage.sys, "platform", "linux"
      ):
        with mock.patch.dict(os.environ, {"XDG_DATA_HOME": xdg_inside}, clear=True):
          app_dir = local_storage.get_app_data_dir()
          self.assertEqual(
              app_dir,
              os.path.join(xdg_inside, local_storage.APP_DATA_DIR_NAME),
          )

        with mock.patch.dict(os.environ, {"XDG_DATA_HOME": outside_dir}, clear=True):
          app_dir = local_storage.get_app_data_dir()
          self.assertEqual(
              app_dir,
              os.path.join(
                  fake_home,
                  ".local",
                  "share",
                  local_storage.APP_DATA_DIR_NAME,
              ),
          )


if __name__ == "__main__":
  unittest.main()
