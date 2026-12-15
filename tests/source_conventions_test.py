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

"""Source-level conventions for exception handling and endpoint constants.

Run with:
  python3 -m unittest tests.source_conventions_test -v
"""

import ast
import os
import pathlib
import unittest

from util import connectors
from util import constants

REPO_ROOT = pathlib.Path(os.path.abspath(__file__)).parent.parent

# Modules whose exception handlers name explicit exception classes, so
# KeyboardInterrupt and SystemExit always propagate.
_EXPLICIT_HANDLER_MODULES = (
    "estimators/file_estimator.py",
    "ui/chats_ui.py",
    "util/connectors.py",
    "util/csv_utils.py",
)
_ENDPOINT_NAMES = ("GRAPH_BASE_URL", "GRAPH_BETA_URL", "TOKEN_URL_TEMPLATE")
_ENDPOINT_HOSTS = ("graph.microsoft.com", "login.microsoftonline.com")


def _parse(relative_path: str) -> ast.Module:
  path = REPO_ROOT / relative_path
  return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


class ExceptionHandlerConventionsTest(unittest.TestCase):

  def test_every_handler_names_an_exception_class(self):
    for relative_path in _EXPLICIT_HANDLER_MODULES:
      with self.subTest(module=relative_path):
        untyped_handler_lines = [
            node.lineno
            for node in ast.walk(_parse(relative_path))
            if isinstance(node, ast.ExceptHandler) and node.type is None
        ]
        self.assertEqual(untyped_handler_lines, [])


class EndpointConstantsTest(unittest.TestCase):

  def test_connectors_reuses_shared_endpoint_objects(self):
    for name in _ENDPOINT_NAMES:
      with self.subTest(name=name):
        self.assertIs(getattr(connectors, name), getattr(constants, name))

  def test_connectors_defines_no_endpoint_literals(self):
    endpoint_literals = [
        node.value
        for node in ast.walk(_parse("util/connectors.py"))
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and any(host in node.value for host in _ENDPOINT_HOSTS)
    ]
    self.assertEqual(endpoint_literals, [])


if __name__ == "__main__":
  unittest.main()
