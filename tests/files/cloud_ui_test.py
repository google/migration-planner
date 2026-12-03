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

"""Tests for Files UI active cloud environment logging.

Run with:
  python3 -m unittest tests.files.cloud_ui_test -v
"""

import os
import unittest
from unittest import mock

from ui import files_ui
from util.cloud_environment import (
    CLOUD_ENVIRONMENT_ENV_VAR,
    CLOUD_PROFILES,
    CloudEnvironment,
)


class FilesCloudUiTest(unittest.TestCase):
  """Covers active cloud logging in the Files planner."""

  def test_execute_migration_scan_logs_active_cloud_environment(self):
    for cloud_env in CloudEnvironment:
      with self.subTest(cloud=cloud_env.value):
        logs = []
        tool = files_ui.FileMigrationEstimatorTool.__new__(
            files_ui.FileMigrationEstimatorTool
        )
        tool.log_msg = logs.append
        tool.ui_update = mock.Mock()

        with (
            mock.patch.dict(
                os.environ,
                {CLOUD_ENVIRONMENT_ENV_VAR: cloud_env.value},
                clear=True,
            ),
            mock.patch.object(
                files_ui,
                "ResourceMonitor",
                side_effect=RuntimeError("stop-early"),
            ),
        ):
          tool.execute_migration_scan(config=mock.Mock())

        self.assertIn(
            f"Cloud Environment: {CLOUD_PROFILES[cloud_env].summary_text}",
            logs,
        )


if __name__ == "__main__":
  unittest.main()
