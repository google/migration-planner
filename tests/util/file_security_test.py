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

"""Unit tests for owner-only file and directory helpers."""

import os
from pathlib import Path
import stat
import tempfile
import unittest
from unittest import mock

from util import file_security

_POSIX = os.name == "posix"


class PrivateDirectoryTest(unittest.TestCase):
  """Tests private directory creation."""

  def test_creates_owner_only_directory(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      target = os.path.join(tmpdir, "a", "b")
      self.assertEqual(file_security.ensure_private_dir(target), target)
      self.assertTrue(os.path.isdir(target))
      if _POSIX:
        self.assertEqual(stat.S_IMODE(os.stat(target).st_mode), 0o700)

  def test_rejects_symlinked_directory(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      real_dir = os.path.join(tmpdir, "real")
      os.makedirs(real_dir)
      link_dir = os.path.join(tmpdir, "link")
      os.symlink(real_dir, link_dir)
      with self.assertRaises(ValueError):
        file_security.ensure_private_dir(link_dir)

  @unittest.skipUnless(_POSIX and hasattr(os, "geteuid"), "POSIX only")
  def test_rejects_directory_owned_by_another_user(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      euid = os.geteuid()
      if euid == 0:
        self.skipTest("Ownership is not enforced for the root user.")
      real_stat = os.stat(tmpdir)
      fake_stat = mock.Mock(st_uid=euid + 1, st_mode=real_stat.st_mode)
      with mock.patch.object(file_security.os, "stat", return_value=fake_stat):
        with self.assertRaises(PermissionError):
          file_security.ensure_private_dir(tmpdir)


class WritePrivateBytesTest(unittest.TestCase):
  """Tests exclusive, atomic owner-only writes."""

  def test_writes_owner_only_file_and_replaces_content(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      target = os.path.join(tmpdir, "certificate.pem")
      file_security.write_private_bytes(target, b"first")
      file_security.write_private_bytes(target, b"second")
      with open(target, "rb") as handle:
        self.assertEqual(handle.read(), b"second")
      if _POSIX:
        self.assertEqual(stat.S_IMODE(os.stat(target).st_mode), 0o600)
      self.assertEqual(os.listdir(tmpdir), ["certificate.pem"])

  def test_replaces_symlink_without_writing_through_it(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      outside = os.path.join(tmpdir, "outside.txt")
      with open(outside, "wb") as handle:
        handle.write(b"unchanged")
      private_dir = os.path.join(tmpdir, "private")
      os.makedirs(private_dir)
      target = os.path.join(private_dir, "certificate.pem")
      os.symlink(outside, target)

      file_security.write_private_bytes(target, b"new content")

      self.assertFalse(os.path.islink(target))
      with open(target, "rb") as handle:
        self.assertEqual(handle.read(), b"new content")
      with open(outside, "rb") as handle:
        self.assertEqual(handle.read(), b"unchanged")

  def test_removes_temporary_file_when_replace_fails(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      target = os.path.join(tmpdir, "certificate.pfx")
      with mock.patch.object(
          file_security.os, "replace", side_effect=OSError("busy")
      ):
        with self.assertRaises(OSError):
          file_security.write_private_bytes(target, b"data")
      self.assertEqual(os.listdir(tmpdir), [])


class ReadRegularFileTest(unittest.TestCase):
  """Tests bounded regular-file reads."""

  def test_reads_file_and_enforces_size_limit(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      target = os.path.join(tmpdir, "data.bin")
      with open(target, "wb") as handle:
        handle.write(b"12345")
      self.assertEqual(file_security.read_regular_file(target, 5), b"12345")
      with self.assertRaises(ValueError):
        file_security.read_regular_file(target, 4)

  def test_rejects_symlink(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      target = os.path.join(tmpdir, "data.bin")
      with open(target, "wb") as handle:
        handle.write(b"data")
      link = os.path.join(tmpdir, "link.bin")
      os.symlink(target, link)
      with self.assertRaises(ValueError):
        file_security.read_regular_file(link, 100)


class ContainmentTest(unittest.TestCase):
  """Tests path containment checks."""

  def test_accepts_children_and_base(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      base = Path(tmpdir).resolve()
      self.assertEqual(file_security.ensure_within(base, base), base)
      self.assertEqual(
          file_security.ensure_within(base, base / "a" / "b"), base / "a" / "b"
      )

  def test_rejects_paths_outside_base(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      base = Path(tmpdir).resolve() / "base"
      base.mkdir()
      sibling = Path(tmpdir).resolve() / "base-other"
      sibling.mkdir()
      for candidate in (base / ".." / "escape", sibling / "x", base.parent):
        with self.assertRaises(ValueError):
          file_security.ensure_within(base, candidate)

  def test_rejects_symlink_that_points_outside(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      base = Path(tmpdir).resolve() / "base"
      base.mkdir()
      outside = Path(tmpdir).resolve() / "outside"
      outside.mkdir()
      (base / "link").symlink_to(outside, target_is_directory=True)
      with self.assertRaises(ValueError):
        file_security.ensure_within(base, base / "link" / "file")

  def test_safe_child_validates_component(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      base = Path(tmpdir).resolve()
      self.assertEqual(
          file_security.safe_child(base, "tenant_client-1.x"),
          base / "tenant_client-1.x",
      )
      for name in ("", ".", "..", "...", "name.", "a/b", "a\\b", "a b",
                   "caf\u00e9", "a" * 256, None):
        with self.assertRaises(ValueError, msg=repr(name)):
          file_security.safe_child(base, name)


class RemovalTest(unittest.TestCase):
  """Tests contained removal helpers."""

  def test_removes_regular_file_and_empty_directory(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      base = Path(tmpdir).resolve()
      folder = base / "folder"
      folder.mkdir()
      target = folder / "certificate.pem"
      target.write_bytes(b"data")
      self.assertTrue(file_security.remove_private_file(target, base))
      self.assertFalse(target.exists())
      self.assertFalse(file_security.remove_private_file(target, base))
      self.assertTrue(file_security.remove_dir_if_empty(folder, base))
      self.assertFalse(folder.exists())
      self.assertFalse(file_security.remove_dir_if_empty(base, base))
      self.assertTrue(base.exists())

  def test_does_not_remove_symlink_target_or_outside_files(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      root = Path(tmpdir).resolve()
      base = root / "base"
      base.mkdir()
      outside = root / "outside.txt"
      outside.write_bytes(b"keep")
      link = base / "link.txt"
      link.symlink_to(outside)
      self.assertFalse(file_security.remove_private_file(link, base))
      self.assertTrue(outside.exists())
      with self.assertRaises(ValueError):
        file_security.remove_private_file(outside, base)
      self.assertTrue(outside.exists())


class WindowsAclTest(unittest.TestCase):
  """Tests owner-only ACL commands issued on Windows."""

  def setUp(self):
    super().setUp()
    file_security._current_user_sid.cache_clear()
    self.addCleanup(file_security._current_user_sid.cache_clear)

  def _restrict(self, path, sid, env):
    completed = mock.Mock(returncode=0, stdout="", stderr="")
    with mock.patch.object(file_security.os, "name", "nt"), mock.patch.dict(
        os.environ, env, clear=True
    ), mock.patch.object(
        file_security, "_current_user_sid", return_value=sid
    ), mock.patch.object(
        file_security, "_system32_dir", return_value="C:\\Windows\\System32"
    ), mock.patch.object(
        file_security.subprocess, "run", return_value=completed
    ) as mock_run:
      file_security.restrict_file_permissions(path)
    return mock_run

  def test_grants_current_user_sid_with_system_icacls(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      file_path = os.path.join(tmpdir, "report.csv")
      Path(file_path).write_text("data", encoding="utf-8")
      mock_run = self._restrict(file_path, "S-1-5-21-1-2-3-1001", {})
      mock_run.assert_called_once_with(
          [
              "C:\\Windows\\System32\\icacls.exe",
              file_path,
              "/inheritance:r",
              "/grant:r",
              "*S-1-5-21-1-2-3-1001:F",
          ],
          capture_output=True,
          text=True,
          check=False,
          timeout=10,
      )

  def test_falls_back_to_domain_qualified_user_name(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      file_path = os.path.join(tmpdir, "report.csv")
      Path(file_path).write_text("data", encoding="utf-8")
      mock_run = self._restrict(
          file_path, None, {"USERNAME": "testuser", "USERDOMAIN": "CONTOSO"}
      )
      args = mock_run.call_args.args[0]
      self.assertEqual(args[-1], "CONTOSO\\testuser:F")

  def test_skips_acl_when_user_is_unknown(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      file_path = os.path.join(tmpdir, "report.csv")
      Path(file_path).write_text("data", encoding="utf-8")
      mock_run = self._restrict(file_path, None, {})
      mock_run.assert_not_called()

  def test_directory_grant_is_inheritable(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      completed = mock.Mock(returncode=0, stdout="", stderr="")
      with mock.patch.object(file_security.os, "name", "nt"), mock.patch.object(
          file_security, "_current_user_sid", return_value="S-1-5-21-9"
      ), mock.patch.object(
          file_security, "_system32_dir", return_value="C:\\Windows\\System32"
      ), mock.patch.object(
          file_security.subprocess, "run", return_value=completed
      ) as mock_run:
        file_security.ensure_private_dir(os.path.join(tmpdir, "certs"))
      self.assertEqual(mock_run.call_args.args[0][-1], "*S-1-5-21-9:(OI)(CI)F")

  def test_current_user_sid_parses_whoami_output(self):
    completed = mock.Mock(
        returncode=0, stdout='"host\\user","S-1-5-21-111-222-333-1001"\r\n'
    )
    with mock.patch.object(
        file_security, "_system32_dir", return_value="C:\\Windows\\System32"
    ), mock.patch.object(
        file_security.subprocess, "run", return_value=completed
    ) as mock_run:
      self.assertEqual(
          file_security._current_user_sid(), "S-1-5-21-111-222-333-1001"
      )
    self.assertEqual(
        mock_run.call_args.args[0][0], "C:\\Windows\\System32\\whoami.exe"
    )


class DirectoryJunctionTest(unittest.TestCase):
  """Tests Windows directory junction detection and rejection."""

  def test_is_link_or_junction_detects_junction(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      junction = os.path.join(tmpdir, "junction")
      os.makedirs(junction)
      with mock.patch.object(
          file_security.os.path,
          "isjunction",
          side_effect=lambda p: os.fspath(p) == junction,
          create=True,
      ):
        self.assertTrue(file_security.is_link_or_junction(junction))
        self.assertFalse(file_security.is_link_or_junction(tmpdir))

  def test_ensure_private_dir_rejects_junction(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      junction = os.path.join(tmpdir, "junction")
      os.makedirs(junction)
      with mock.patch.object(
          file_security.os.path,
          "isjunction",
          side_effect=lambda p: os.fspath(p) == junction,
          create=True,
      ):
        with self.assertRaises(ValueError):
          file_security.ensure_private_dir(junction)

  def test_write_private_bytes_rejects_junction_parent(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      junction = os.path.join(tmpdir, "junction")
      os.makedirs(junction)
      target = os.path.join(junction, "out.bin")
      with mock.patch.object(
          file_security.os.path,
          "isjunction",
          side_effect=lambda p: os.fspath(p) == os.path.abspath(junction),
          create=True,
      ):
        with self.assertRaises(ValueError):
          file_security.write_private_bytes(target, b"data")
      self.assertFalse(os.path.exists(target))

  def test_remove_dir_if_empty_skips_junction(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      junction = os.path.join(tmpdir, "junction")
      os.makedirs(junction)
      with mock.patch.object(
          file_security.os.path,
          "isjunction",
          side_effect=lambda p: os.fspath(p) == junction,
          create=True,
      ):
        self.assertFalse(file_security.remove_dir_if_empty(junction, tmpdir))
      self.assertTrue(os.path.isdir(junction))


if __name__ == "__main__":
  unittest.main()
