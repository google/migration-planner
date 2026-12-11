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
import io
import json
import pathlib
import re
import ssl
import sys
import tokenize
import types
import unittest
from unittest import mock

from util import tls

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
FIRST_PARTY_DIRS = (
    "chat", "core", "estimators", "scripts", "tests", "tools", "ui", "util"
)


def _lines_with_f_strings_newer_than_python_310(source: str) -> list[int]:
  """Returns line numbers of f-strings that rely on Python 3.12 syntax.

  ast.parse(feature_version=(3, 10)) accepts these forms on Python 3.12+, so
  they are located from the token stream: a replacement field that reuses the
  enclosing quote, holds a backslash or a comment, or spans lines inside a
  single-quoted f-string.
  """
  enclosing_quotes: list[str] = []
  lines: set[int] = set()
  for token in tokenize.generate_tokens(io.StringIO(source).readline):
    if token.type == tokenize.FSTRING_START:
      quote = token.string.lstrip("fFrRbBuU")
      if any(outer in quote for outer in enclosing_quotes):
        lines.add(token.start[0])
      enclosing_quotes.append(quote)
    elif token.type == tokenize.FSTRING_END:
      enclosing_quotes.pop()
    elif enclosing_quotes and token.type != tokenize.FSTRING_MIDDLE:
      if token.type == tokenize.COMMENT or "\\" in token.string:
        lines.add(token.start[0])
      elif token.type == tokenize.STRING and any(
          outer in token.string for outer in enclosing_quotes
      ):
        lines.add(token.start[0])
      elif (
          token.type in (tokenize.NL, tokenize.NEWLINE)
          and len(enclosing_quotes[-1]) == 1
      ):
        lines.add(token.start[0])
  return sorted(lines)
_INSTALL_HINT = "pip install --require-hashes -r requirements.lock"


def _fake_truststore(version=tls.MIN_TRUSTSTORE_VERSION, **attrs):
  """Returns a stand-in truststore module; version=None omits __version__."""
  module = types.ModuleType("truststore")
  if version is not None:
    module.__version__ = version
  for name, value in attrs.items():
    setattr(module, name, value)
  return module


def _block_truststore_import():
  """Patches builtins.__import__ so `import truststore` raises ImportError."""
  real_import = builtins.__import__

  def fake_import(name, *args, **kwargs):
    if name == "truststore":
      raise ImportError("No module named 'truststore'")
    return real_import(name, *args, **kwargs)

  return mock.patch("builtins.__import__", side_effect=fake_import)


class TlsConfigTest(unittest.TestCase):

  def setUp(self):
    super().setUp()
    tls._truststore_injected = False

  def tearDown(self):
    tls._truststore_injected = False
    super().tearDown()

  def test_configure_os_truststore_injects_when_available(self):
    inject_mock = mock.Mock()
    fake_truststore = _fake_truststore(inject_into_ssl=inject_mock)

    with mock.patch.dict(sys.modules, {"truststore": fake_truststore}):
      with self.assertLogs(tls.logger, level="INFO") as logs:
        self.assertTrue(tls.configure_os_truststore())
      # Second call is idempotent.
      self.assertTrue(tls.configure_os_truststore())

    inject_mock.assert_called_once()
    self.assertIn(f"truststore {tls.MIN_TRUSTSTORE_VERSION}", logs.output[0])

  def test_configure_os_truststore_accepts_newer_versions(self):
    for version in ("0.10.6", "0.11.0", "0.10.5.post1", "0.11.0rc1"):
      with self.subTest(version=version):
        tls._truststore_injected = False
        inject_mock = mock.Mock()
        fake_truststore = _fake_truststore(version, inject_into_ssl=inject_mock)

        with mock.patch.dict(sys.modules, {"truststore": fake_truststore}):
          self.assertTrue(tls.configure_os_truststore())

        inject_mock.assert_called_once()

  def test_configure_os_truststore_fallback_without_truststore(self):
    with _block_truststore_import():
      with self.assertLogs(tls.logger, level="WARNING") as logs:
        self.assertFalse(tls.configure_os_truststore())

    self.assertIn("truststore package not installed", logs.output[0])
    self.assertIn(_INSTALL_HINT, logs.output[0])

  def test_configure_os_truststore_rejects_old_versions(self):
    for version in ("0.10.4", "0.10", "0.9.2", "0.6.0"):
      with self.subTest(version=version):
        inject_mock = mock.Mock()
        fake_truststore = _fake_truststore(version, inject_into_ssl=inject_mock)

        with mock.patch.dict(sys.modules, {"truststore": fake_truststore}):
          with self.assertLogs(tls.logger, level="WARNING") as logs:
            self.assertFalse(tls.configure_os_truststore())

        inject_mock.assert_not_called()
        self.assertIn(
            f"truststore {version} is older than the minimum supported "
            f"version {tls.MIN_TRUSTSTORE_VERSION}",
            logs.output[0],
        )
        self.assertIn(_INSTALL_HINT, logs.output[0])

  def test_configure_os_truststore_rejects_unknown_version(self):
    for version in (None, "", "unknown", 105):
      with self.subTest(version=version):
        inject_mock = mock.Mock()
        fake_truststore = _fake_truststore(version, inject_into_ssl=inject_mock)

        with mock.patch.dict(sys.modules, {"truststore": fake_truststore}):
          with self.assertLogs(tls.logger, level="WARNING") as logs:
            self.assertFalse(tls.configure_os_truststore())

        inject_mock.assert_not_called()
        self.assertIn("Could not determine the installed truststore version",
                      logs.output[0])

  def test_configure_os_truststore_falls_back_when_api_missing(self):
    fake_truststore = _fake_truststore()  # Supported version, no inject API.

    with mock.patch.dict(sys.modules, {"truststore": fake_truststore}):
      with self.assertLogs(tls.logger, level="WARNING") as logs:
        self.assertFalse(tls.configure_os_truststore())

    self.assertIn("does not provide truststore.inject_into_ssl", logs.output[0])

  def test_create_ssl_context_uses_truststore_when_available(self):
    fake_ctx = mock.MagicMock(spec=ssl.SSLContext)
    fake_truststore = _fake_truststore(
        SSLContext=mock.Mock(return_value=fake_ctx)
    )

    with mock.patch.dict(sys.modules, {"truststore": fake_truststore}):
      ctx = tls.create_ssl_context()

    fake_truststore.SSLContext.assert_called_once_with(ssl.PROTOCOL_TLS_CLIENT)
    self.assertIs(ctx, fake_ctx)
    self.assertTrue(ctx.check_hostname)
    self.assertEqual(ctx.verify_mode, ssl.CERT_REQUIRED)

  def test_create_ssl_context_old_truststore_falls_back_strictly(self):
    fake_truststore = _fake_truststore("0.10.4", SSLContext=mock.Mock())

    with mock.patch.dict(sys.modules, {"truststore": fake_truststore}):
      with self.assertLogs(tls.logger, level="WARNING"):
        ctx = tls.create_ssl_context()

    fake_truststore.SSLContext.assert_not_called()
    self.assertIsInstance(ctx, ssl.SSLContext)
    self.assertTrue(ctx.check_hostname)
    self.assertEqual(ctx.verify_mode, ssl.CERT_REQUIRED)

  def test_create_ssl_context_fallback_is_strictly_verified(self):
    with _block_truststore_import():
      with self.assertLogs(tls.logger, level="WARNING"):
        ctx = tls.create_ssl_context()

    self.assertIsInstance(ctx, ssl.SSLContext)
    self.assertTrue(ctx.check_hostname)
    self.assertEqual(ctx.verify_mode, ssl.CERT_REQUIRED)

  def test_parse_release(self):
    cases = {
        "0.10.5": (0, 10, 5),
        " 1.2 ": (1, 2),
        "2": (2,),
        "0.11.0rc1": (0, 11, 0),
        "0.10.5.post1": (0, 10, 5),
        "": None,
        "v1.0": None,
        "unknown": None,
    }
    for version, expected in cases.items():
      with self.subTest(version=version):
        self.assertEqual(tls._parse_release(version), expected)

  def test_min_truststore_version_matches_requirements_in(self):
    requirements = (REPO_ROOT / "requirements.in").read_text(encoding="utf-8")
    specs = None
    for line in requirements.splitlines():
      line = line.split("#", 1)[0].strip()
      if re.match(r"truststore\s*[<>=!~]", line):
        specs = [s.strip() for s in line[len("truststore"):].split(",")]
        break

    self.assertIsNotNone(specs, "requirements.in must declare truststore")
    lower_bounds = [s[2:].strip() for s in specs if s.startswith(">=")]
    self.assertEqual(lower_bounds, [tls.MIN_TRUSTSTORE_VERSION])
    self.assertTrue(
        any(s.startswith("<") for s in specs),
        "truststore must have an upper bound in requirements.in",
    )

  def test_truststore_is_locked_for_every_supported_environment(self):
    lock_text = (REPO_ROOT / "requirements.lock").read_text(encoding="utf-8")
    pinned = re.search(
        r"(?m)^truststore==\S+ \\\n\s+--hash=sha256:[0-9a-f]{64}", lock_text
    )
    self.assertIsNotNone(pinned, "requirements.lock must hash-pin truststore")

    manifest = json.loads(
        (REPO_ROOT / "requirements.manifest.json").read_text(encoding="utf-8")
    )
    self.assertTrue(manifest["environments"])
    for env_key, packages in manifest["environments"].items():
      with self.subTest(environment=env_key):
        self.assertIn("truststore", packages)
        self.assertGreaterEqual(
            tls._parse_release(packages["truststore"]),
            tls._MIN_TRUSTSTORE_RELEASE,
        )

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

  def test_first_party_modules_parse_under_python_310_grammar(self):
    py_files = list(REPO_ROOT.glob("*.py"))
    for dirname in FIRST_PARTY_DIRS:
      dir_path = REPO_ROOT / dirname
      if dir_path.is_dir():
        py_files.extend(dir_path.rglob("*.py"))
    self.assertTrue(py_files)

    for path in py_files:
      with self.subTest(module=path.relative_to(REPO_ROOT).as_posix()):
        source = path.read_text(encoding="utf-8")
        ast.parse(source, filename=str(path), feature_version=(3, 10))

  @unittest.skipIf(
      sys.version_info < (3, 12),
      "f-string tokens are exposed by tokenize from Python 3.12; earlier "
      "interpreters check f-string syntax when the module is compiled.",
  )
  def test_first_party_f_strings_use_python_310_syntax(self):
    samples = {
        'y = f"{",".join(x)}"\n': True,
        'y = f"{x["a"]}"\n': True,
        'y = f"{f"{x}"}"\n': True,
        'y = f"{"\\n".join(x)}"\n': True,
        'y = f"{\n x}"\n': True,
        "y = f\"{','.join(x)}\"\n": False,
        "y = f\"{x['a']} {y!r:>10} {z:{w}}\"\n": False,
        'y = f"""{",".join(x)}"""\n': False,
        "y = f'{f\"{x}\"}'\n": False,
        'y = f"a\\n{x}"\n': False,
    }
    for sample, uses_newer_syntax in samples.items():
      with self.subTest(sample=sample):
        self.assertEqual(
            bool(_lines_with_f_strings_newer_than_python_310(sample)),
            uses_newer_syntax,
        )

    py_files = list(REPO_ROOT.glob("*.py"))
    for dirname in FIRST_PARTY_DIRS:
      dir_path = REPO_ROOT / dirname
      if dir_path.is_dir():
        py_files.extend(dir_path.rglob("*.py"))

    newer_syntax_locations = {}
    for path in py_files:
      lines = _lines_with_f_strings_newer_than_python_310(
          path.read_text(encoding="utf-8")
      )
      if lines:
        newer_syntax_locations[path.relative_to(REPO_ROOT).as_posix()] = lines
    self.assertEqual(newer_syntax_locations, {})


if __name__ == "__main__":
  unittest.main()
