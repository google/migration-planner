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

"""Cloud environment definitions and endpoint resolution for Microsoft 365."""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
import logging
import os

logger = logging.getLogger(__name__)

CLOUD_ENVIRONMENT_ENV_VAR: str = "MIGRATION_PLANNER_CLOUD_ENVIRONMENT"


class CloudEnvironment(str, Enum):
  """Supported Microsoft 365 commercial and sovereign cloud partitions."""

  COMMERCIAL = "commercial"
  GCC_HIGH = "gcc_high"


@dataclass(frozen=True)
class CloudProfile:
  """Endpoints, UI labels, and feature capabilities for a Microsoft 365 cloud."""

  label: str  # Radio button and Cloud row text.
  hint: str  # Shown under the label.
  login_host: str  # Microsoft Entra ID.
  graph_root: str  # Microsoft Graph, without the API version.
  azure_portal: str  # Named in the certificate upload dialog.
  supports_in_place_archives: bool  # The Graph beta archive APIs exist.
  supports_contacts: bool  # Contacts can be migrated for this cloud.
  supports_group_mailboxes: bool  # Group mailboxes can be migrated for this cloud.
  teams_reports_beta_only: bool  # Teams activity reports exist only in beta.
  unavailable_data_note: str  # Shown under the Exchange scan settings.

  @property
  def token_url_template(self) -> str:
    return f"{self.login_host}/{{0}}/oauth2/v2.0/token"

  @property
  def graph_base_url(self) -> str:
    return f"{self.graph_root}/v1.0"

  @property
  def graph_beta_url(self) -> str:
    return f"{self.graph_root}/beta"

  @property
  def graph_scope(self) -> str:
    return f"{self.graph_root}/.default"

  @property
  def teams_reports_base_url(self) -> str:
    return (
        self.graph_beta_url
        if self.teams_reports_beta_only
        else self.graph_base_url
    )

  @property
  def summary_text(self) -> str:
    return f"{self.label} · {self.hint}"


CLOUD_PROFILES: dict[CloudEnvironment, CloudProfile] = {
    CloudEnvironment.COMMERCIAL: CloudProfile(
        label="Microsoft 365 Commercial / GCC Moderate",
        hint=(
            "Standard commercial and GCC Moderate cloud"
            " (login.microsoftonline.com)"
        ),
        login_host="https://login.microsoftonline.com",
        graph_root="https://graph.microsoft.com",
        azure_portal="Microsoft Azure portal",
        supports_in_place_archives=True,
        supports_contacts=True,
        supports_group_mailboxes=True,
        teams_reports_beta_only=False,
        unavailable_data_note="",
    ),
    CloudEnvironment.GCC_HIGH: CloudProfile(
        label="Microsoft 365 GCC High",
        hint="US Government cloud (login.microsoftonline.us)",
        login_host="https://login.microsoftonline.us",
        graph_root="https://graph.microsoft.us",
        azure_portal="Azure Government portal (portal.azure.us)",
        supports_in_place_archives=False,
        supports_contacts=False,
        supports_group_mailboxes=False,
        teams_reports_beta_only=True,
        unavailable_data_note=(
            "* In-Place Archives, Contacts, and Group Mailboxes aren't"
            " available for GCC High."
        ),
    ),
}


def parse_cloud_environment(raw: str | None) -> CloudEnvironment:
  """Parses a raw cloud identifier, falling back safely to Commercial."""
  if raw is None:
    return CloudEnvironment.COMMERCIAL
  normalized = raw.strip().lower().replace("-", "_")
  if not normalized:
    return CloudEnvironment.COMMERCIAL
  try:
    return CloudEnvironment(normalized)
  except ValueError:
    logger.warning(
        "Unknown %s value %r; defaulting to %s.",
        CLOUD_ENVIRONMENT_ENV_VAR,
        raw,
        CloudEnvironment.COMMERCIAL.value,
    )
    return CloudEnvironment.COMMERCIAL


def get_cloud_environment(
    env: Mapping[str, str] | None = None,
) -> CloudEnvironment:
  """Reads the active cloud environment from the process environment."""
  source = os.environ if env is None else env
  return parse_cloud_environment(source.get(CLOUD_ENVIRONMENT_ENV_VAR))


def get_cloud_profile(
    cloud: CloudEnvironment | str | None = None,
    env: Mapping[str, str] | None = None,
) -> CloudProfile:
  """Returns the CloudProfile for the given or active cloud environment."""
  if cloud is None:
    resolved = get_cloud_environment(env=env)
  elif isinstance(cloud, CloudEnvironment):
    resolved = cloud
  else:
    resolved = parse_cloud_environment(cloud)
  return CLOUD_PROFILES[resolved]
