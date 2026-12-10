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

"""Unit tests for OS trust store TLS configuration and Python 3.10 compatibility."""

import ast
import builtins
import pathlib
import ssl
import sys
import types
import unittest
from unittest import mock

from util import tls

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent


class TlsConfigTest(unittest.TestCase):

  def setUp(self):
    super().setUp()
    tls._truststore_injected = False

  def tearDown(self):
    tls._truststore_injected = False
    super().tearDown()

  def test_configure_os_truststore_injects_when_available(self):
    fake_truststore = types.ModuleType("truststore")
    inject_mock = mock.Mock()
    fake_truststore.inject_into_ssl = inject_mock

    with mock.patch.dict(sys.modules, {"truststore": fake_truststore}):
      self.assertTrue(tls.configure_os_truststore())
      # Second call is idempotent.
      self.assertTrue(tls.configure_os_truststore())

    inject_mock.assert_called_once()

  def test_configure_os_truststore_fallback_without_truststore(self):
    real_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
      if name == "truststore":
        raise ImportError("No module named 'truststore'")
      return real_import(name, *args, **kwargs)

    with mock.patch("builtins.__import__", side_effect=fake_import):
      self.assertFalse(tls.configure_os_truststore())

  def test_create_ssl_context_uses_truststore_when_available(self):
    fake_ctx = mock.MagicMock(spec=ssl.SSLContext)
    fake_truststore = types.ModuleType("truststore")
    fake_truststore.SSLContext = mock.Mock(return_value=fake_ctx)

    with mock.patch.dict(sys.modules, {"truststore": fake_truststore}):
      ctx = tls.create_ssl_context()

    fake_truststore.SSLContext.assert_called_once_with(ssl.PROTOCOL_TLS_CLIENT)
    self.assertIs(ctx, fake_ctx)
    self.assertTrue(ctx.check_hostname)
    self.assertEqual(ctx.verify_mode, ssl.CERT_REQUIRED)

  def test_create_ssl_context_fallback_is_strictly_verified(self):
    real_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
      if name == "truststore":
        raise ImportError("No module named 'truststore'")
      return real_import(name, *args, **kwargs)

    with mock.patch("builtins.__import__", side_effect=fake_import):
      ctx = tls.create_ssl_context()

    self.assertIsInstance(ctx, ssl.SSLContext)
    self.assertTrue(ctx.check_hostname)
    self.assertEqual(ctx.verify_mode, ssl.CERT_REQUIRED)

  def test_no_disable_warnings_calls_in_repo(self):
    first_party_dirs = ("chat", "core", "estimators", "scripts", "ui", "util")
    py_files = list(REPO_ROOT.glob("*.py"))
    for dirname in first_party_dirs:
      dir_path = REPO_ROOT / dirname
      if dir_path.is_dir():
        py_files.extend(dir_path.rglob("*.py"))

    offenders = []
    for path in py_files:
      if any(part.startswith(".") for part in path.relative_to(REPO_ROOT).parts):
        continue
      source = path.read_text(encoding="utf-8")
      if "disable_warnings" in source:
        offenders.append(str(path.relative_to(REPO_ROOT)))
    self.assertEqual(offenders, [])

  def test_connectors_is_python_310_compatible(self):
    connectors_path = REPO_ROOT / "util" / "connectors.py"
    source = connectors_path.read_text(encoding="utf-8")
    # Valid syntax under Python 3.10 grammar.
    ast.parse(source, filename=str(connectors_path), feature_version=(3, 10))
    # Explicitly verify the PEP 701 nested same-quote pattern is gone.
    self.assertNotIn('{",".join(response.get("body")', source)


if __name__ == "__main__":
  unittest.main()
