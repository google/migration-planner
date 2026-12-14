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

"""Stand-ins for Microsoft Entra ID answers, for token manager tests."""

import json
from typing import Any, Optional

import requests

from util import constants


class FakeResponse:
  """HTTP response with the fields the token managers and MSAL read."""

  def __init__(
      self,
      status_code: int = 200,
      payload: Any = None,
      headers: Optional[dict[str, str]] = None,
  ) -> None:
    self.status_code = status_code
    self.text = payload if isinstance(payload, str) else json.dumps(payload)
    self.headers = dict(headers or {})

  def json(self) -> Any:
    return json.loads(self.text)

  def raise_for_status(self) -> None:
    if self.status_code >= 400:
      raise requests.exceptions.HTTPError(
          f"HTTP {self.status_code}", response=self
      )


def token_response(access_token: str, expires_in: int = 3600) -> FakeResponse:
  """Returns the answer of the token endpoint that issues access_token."""
  return FakeResponse(
      payload={
          "token_type": "Bearer",
          "expires_in": expires_in,
          "access_token": access_token,
      }
  )


def error_response(
    status_code: int,
    error: str,
    description: str,
    headers: Optional[dict[str, str]] = None,
) -> FakeResponse:
  """Returns an OAuth2 error answer of the token endpoint."""
  return FakeResponse(
      status_code,
      {"error": error, "error_description": description},
      headers,
  )


def openid_configuration_response(tenant_id: str) -> FakeResponse:
  """Returns the OpenID configuration MSAL reads for a tenant."""
  authority = constants.AUTHORITY_URL_TEMPLATE.format(tenant_id)
  return FakeResponse(
      payload={
          "authorization_endpoint": f"{authority}/oauth2/v2.0/authorize",
          "token_endpoint": constants.TOKEN_URL_TEMPLATE.format(tenant_id),
          "issuer": f"{authority}/v2.0",
      }
  )


class MetadataEndpoint:
  """Answers the OpenID configuration request and records each URL."""

  def __init__(self, tenant_id: str) -> None:
    self._tenant_id = tenant_id
    self.requested_urls: list[str] = []

  def get(self, url, headers=None, **kwargs):
    del headers, kwargs
    self.requested_urls.append(url)
    return openid_configuration_response(self._tenant_id)


def answer_metadata_requests(manager) -> MetadataEndpoint:
  """Answers OpenID configuration requests sent through the token session."""
  endpoint = MetadataEndpoint(manager.tenant_id)
  manager.token_session.get = endpoint.get
  return endpoint
