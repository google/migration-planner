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

"""Single-cloud host allowlist, URL/identifier validators, and transport guards."""

from collections.abc import Mapping
from dataclasses import dataclass
import importlib
import ipaddress
import os
import re
from typing import Any
from urllib.parse import urljoin, urlsplit

from util import identifiers
import requests
from requests.adapters import HTTPAdapter

CLOUD_ENVIRONMENT_ENV_VAR: str = "MIGRATION_PLANNER_CLOUD_ENVIRONMENT"
DEFAULT_HTTP_TIMEOUT: tuple[int, int] = (10, 30)

_DNS_LABEL_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
_MAX_HOSTNAME_LENGTH = 253
_REPORT_REDIRECT_ATTR = "_migration_planner_report_redirect"


class DisallowedHostError(requests.exceptions.InvalidURL, ValueError):
  """Raised when an outbound HTTP request targets a disallowed URL or host."""


@dataclass(frozen=True)
class CloudHostPolicy:
  """Allowed Microsoft 365 hosts for a single cloud partition."""

  cloud: str
  login_host: str
  graph_host: str
  sharepoint_suffix: str
  report_download_suffixes: tuple[str, ...]


_CLOUD_HOST_POLICIES: dict[str, CloudHostPolicy] = {
    "commercial": CloudHostPolicy(
        cloud="commercial",
        login_host="login.microsoftonline.com",
        graph_host="graph.microsoft.com",
        sharepoint_suffix=".sharepoint.com",
        report_download_suffixes=(".office.com",),
    ),
    "gcc_high": CloudHostPolicy(
        cloud="gcc_high",
        login_host="login.microsoftonline.us",
        graph_host="graph.microsoft.us",
        sharepoint_suffix=".sharepoint.us",
        report_download_suffixes=(".office365.us", ".office.us"),
    ),
}


def _normalize_cloud_key(raw: object) -> str:
  if raw is None:
    return "commercial"
  # Support Enum instances (e.g. CloudEnvironment.GCC_HIGH) without hard import.
  val = getattr(raw, "value", raw)
  if not isinstance(val, str):
    return "commercial"
  normalized = val.strip().lower().replace("-", "_")
  return normalized if normalized in _CLOUD_HOST_POLICIES else "commercial"


def _extract_host_from_base_url(url: str) -> str:
  parsed = urlsplit(url.strip())
  if not parsed.hostname:
    raise ValueError(f"Invalid cloud base URL: {url!r}")
  return parsed.hostname.lower()


def get_cloud_host_policy(
    cloud: object = None,
    env: Mapping[str, str] | None = None,
) -> CloudHostPolicy:
  """Derives the allowed Microsoft 365 hosts for the selected cloud profile.

  Reads util.cloud_environment when available; otherwise resolves the cloud
  from the explicit ``cloud`` argument or MIGRATION_PLANNER_CLOUD_ENVIRONMENT,
  defaulting to Microsoft 365 Commercial.
  """
  if isinstance(cloud, CloudHostPolicy):
    return cloud

  try:
    cloud_environment = importlib.import_module(
        "util.cloud_environment"
    )

    profile = cloud_environment.get_cloud_profile(cloud=cloud, env=env)
    login_host = _extract_host_from_base_url(profile.login_host)
    graph_host = _extract_host_from_base_url(profile.graph_root)
    is_gov = graph_host.endswith(".us") or login_host.endswith(".us")
    default_policy = _CLOUD_HOST_POLICIES[
        "gcc_high" if is_gov else "commercial"
    ]
    sharepoint_suffix = getattr(
        profile, "sharepoint_suffix", default_policy.sharepoint_suffix
    )
    if not sharepoint_suffix.startswith("."):
      sharepoint_suffix = f".{sharepoint_suffix}"
    return CloudHostPolicy(
        cloud="gcc_high" if is_gov else "commercial",
        login_host=login_host,
        graph_host=graph_host,
        sharepoint_suffix=sharepoint_suffix.lower(),
        report_download_suffixes=default_policy.report_download_suffixes,
    )
  except ImportError:
    pass

  raw_cloud = cloud
  if raw_cloud is None:
    source = os.environ if env is None else env
    raw_cloud = source.get(CLOUD_ENVIRONMENT_ENV_VAR)
  return _CLOUD_HOST_POLICIES[_normalize_cloud_key(raw_cloud)]


def _resolve_policy(
    cloud: object = None,
    policy: CloudHostPolicy | None = None,
) -> CloudHostPolicy:
  if isinstance(policy, CloudHostPolicy):
    return policy
  return get_cloud_host_policy(cloud=cloud)


def _validate_hostname_syntax(hostname: str) -> str:
  """Validates that hostname is a pure ASCII DNS name, never an IP literal."""
  if not hostname or len(hostname) > _MAX_HOSTNAME_LENGTH:
    raise ValueError("URL host is empty or exceeds maximum length.")
  if hostname.startswith(".") or hostname.endswith(".") or ".." in hostname:
    raise ValueError("URL host contains malformed dot placement.")
  try:
    hostname.encode("ascii")
  except UnicodeEncodeError as err:
    raise ValueError("URL host must contain ASCII characters only.") from err
  try:
    ipaddress.ip_address(hostname)
  except ValueError:
    pass
  else:
    raise ValueError("IP literal hosts are not allowed.")
  labels = hostname.split(".")
  if len(labels) < 2 or not all(_DNS_LABEL_RE.fullmatch(lbl) for lbl in labels):
    raise ValueError("URL host is not a valid DNS hostname.")
  # Reject numeric TLDs (including integer/octal/hex IPv4 representations).
  if labels[-1].isdigit():
    raise ValueError("IP literal hosts are not allowed.")
  return hostname


def _parse_https_url(url: object) -> tuple[str, str, str]:
  """Parses and strictly validates an HTTPS URL on default/443 port.

  Returns:
    Tuple of (normalized_url, lowercase_hostname, path).

  Raises:
    ValueError: The URL violates scheme, credential, port, or host rules.
  """
  if not isinstance(url, str):
    raise ValueError("URL must be a string.")
  candidate = url.strip()
  if not candidate:
    raise ValueError("URL must not be empty.")
  if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in candidate):
    raise ValueError("URL must not contain control characters.")

  parsed = urlsplit(candidate)
  if parsed.scheme.lower() != "https":
    raise ValueError("Only HTTPS URLs are allowed.")
  if not parsed.netloc:
    raise ValueError("URL must include a host.")
  # Reject backslash authority confusion and whitespace in authority.
  if "\\" in parsed.netloc or any(ch.isspace() for ch in parsed.netloc):
    raise ValueError("URL authority contains invalid characters.")
  if (
      parsed.username is not None
      or parsed.password is not None
      or "@" in parsed.netloc
  ):
    raise ValueError("URL must not contain embedded credentials.")
  if "[" in parsed.netloc or "]" in parsed.netloc:
    raise ValueError("IP literal hosts are not allowed.")
  if parsed.netloc.endswith(":"):
    raise ValueError("URL contains an empty port.")
  try:
    port = parsed.port
  except ValueError as err:
    raise ValueError("URL contains an invalid port.") from err
  if port is not None and port != 443:
    raise ValueError("Only standard HTTPS port 443 is allowed.")

  hostname = _validate_hostname_syntax((parsed.hostname or "").lower())
  return candidate, hostname, parsed.path or ""


def _matches_domain_suffix(hostname: str, suffix: str) -> bool:
  """Returns True when hostname is a strict subdomain of suffix.

  Args:
    hostname: Lowercase DNS hostname to validate.
    suffix: Allowed domain suffix (for example, `.sharepoint.com`).

  Returns:
    True when hostname is a strict DNS-label subdomain under suffix.
  """
  if not suffix.startswith("."):
    suffix = f".{suffix}"
  if not hostname.endswith(suffix) or len(hostname) <= len(suffix):
    return False
  prefix = hostname[: -len(suffix)]
  if not prefix or prefix.startswith(".") or prefix.endswith("."):
    return False
  return all(_DNS_LABEL_RE.fullmatch(lbl) for lbl in prefix.split("."))


def is_sharepoint_host(hostname: str, policy: CloudHostPolicy) -> bool:
  """Returns True if hostname belongs to the policy's SharePoint cloud suffix."""
  return _matches_domain_suffix(hostname, policy.sharepoint_suffix)


def is_report_download_host(hostname: str, policy: CloudHostPolicy) -> bool:
  """Returns True if hostname is an allowed Graph report download target."""
  if hostname == policy.graph_host or is_sharepoint_host(hostname, policy):
    return True
  return any(
      _matches_domain_suffix(hostname, suffix)
      for suffix in policy.report_download_suffixes
  )


def is_allowed_transport_host(hostname: str, policy: CloudHostPolicy) -> bool:
  """Returns True if hostname is allowed for authenticated traffic in policy."""
  return (
      hostname == policy.login_host
      or hostname == policy.graph_host
      or is_sharepoint_host(hostname, policy)
  )


def validate_tenant_id(tenant_id: object) -> str:
  """Validates and normalizes a Microsoft Entra tenant GUID or verified domain."""
  return identifiers.normalize_tenant_id(tenant_id)


def validate_uuid(value: object, label: str = "UUID") -> str:
  """Validates and returns a lowercase canonical hyphenated UUID."""
  candidate = value.strip() if isinstance(value, str) else ""
  if not identifiers.is_guid(candidate):
    raise ValueError(f"{label} must be a canonical UUID.")
  return candidate.lower()


def validate_sharepoint_domain(
    domain: object,
    *,
    cloud: object = None,
    policy: CloudHostPolicy | None = None,
) -> str:
  """Validates a bare SharePoint hostname against the active cloud profile."""
  if not isinstance(domain, str):
    raise ValueError("SharePoint domain must be a string.")
  candidate = domain.strip().lower()
  if (
      not candidate
      or any(ch in candidate for ch in ("/", "?", "#", "@", ":", "\\"))
      or any(
          ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in candidate
      )
  ):
    raise ValueError("SharePoint domain must be a bare hostname.")
  hostname = _validate_hostname_syntax(candidate)
  resolved = _resolve_policy(cloud=cloud, policy=policy)
  if not is_sharepoint_host(hostname, resolved):
    raise ValueError(
        f"SharePoint domain '{hostname}' is not allowed for cloud "
        f"'{resolved.cloud}' (expected '*{resolved.sharepoint_suffix}')."
    )
  return hostname


def validate_sharepoint_url(
    url: object,
    *,
    cloud: object = None,
    policy: CloudHostPolicy | None = None,
) -> str:
  """Validates an HTTPS SharePoint URL for the active cloud profile."""
  normalized, hostname, _ = _parse_https_url(url)
  resolved = _resolve_policy(cloud=cloud, policy=policy)
  if not is_sharepoint_host(hostname, resolved):
    raise ValueError(
        f"SharePoint URL host '{hostname}' is not allowed for cloud "
        f"'{resolved.cloud}' (expected '*{resolved.sharepoint_suffix}')."
    )
  return normalized


def validate_graph_url(
    url: object,
    *,
    cloud: object = None,
    policy: CloudHostPolicy | None = None,
) -> str:
  """Validates an HTTPS Microsoft Graph URL for the active cloud profile."""
  normalized, hostname, _ = _parse_https_url(url)
  resolved = _resolve_policy(cloud=cloud, policy=policy)
  if hostname != resolved.graph_host:
    raise ValueError(
        f"Microsoft Graph URL host '{hostname}' is not allowed for cloud "
        f"'{resolved.cloud}' (expected '{resolved.graph_host}')."
    )
  return normalized


def validate_authority_url(url: object, allowed_host: str) -> str:
  """Validates an HTTPS identity-authority endpoint URL with a non-root path."""
  normalized, hostname, path = _parse_https_url(url)
  expected = (allowed_host or "").strip().lower()
  if not expected or hostname != expected or not path or path == "/":
    raise ValueError(f"Endpoint URL is outside {expected or allowed_host}.")
  return normalized


def validate_transport_url(
    url: object,
    *,
    cloud: object = None,
    policy: CloudHostPolicy | None = None,
) -> str:
  """Validates an outbound URL against the single-cloud transport allowlist."""
  try:
    normalized, hostname, _ = _parse_https_url(url)
  except ValueError as err:
    raise DisallowedHostError(str(err)) from err
  resolved = _resolve_policy(cloud=cloud, policy=policy)
  if not is_allowed_transport_host(hostname, resolved):
    raise DisallowedHostError(
        f"Outbound request to host '{hostname}' is blocked by the "
        f"'{resolved.cloud}' host allowlist."
    )
  return normalized


def validate_report_download_url(
    url: object,
    *,
    cloud: object = None,
    policy: CloudHostPolicy | None = None,
) -> str:
  """Validates a pre-authenticated Graph report 302 download URL."""
  try:
    normalized, hostname, _ = _parse_https_url(url)
  except ValueError as err:
    raise DisallowedHostError(str(err)) from err
  resolved = _resolve_policy(cloud=cloud, policy=policy)
  if not is_report_download_host(hostname, resolved):
    raise DisallowedHostError(
        f"Report redirect target host '{hostname}' is blocked by the "
        f"'{resolved.cloud}' host allowlist."
    )
  return normalized


def _is_graph_content_request(url: str, policy: CloudHostPolicy) -> bool:
  parsed = urlsplit(url)
  hostname = (parsed.hostname or "").lower()
  path = (parsed.path or "").rstrip("/").lower()
  return (
      hostname == policy.graph_host
      and "/drives/" in path
      and path.endswith("/content")
  )


def _is_graph_reports_request(url: str, policy: CloudHostPolicy) -> bool:
  parsed = urlsplit(url)
  hostname = (parsed.hostname or "").lower()
  path = (parsed.path or "").lower()
  return hostname == policy.graph_host and "/reports/" in path


def _has_authorization_header(headers: Mapping[str, Any] | None) -> bool:
  if not headers:
    return False
  return any(str(key).lower() == "authorization" for key in headers)


def _validate_redirect_target(
    source_url: str,
    target_url: str,
    policy: CloudHostPolicy,
    *,
    from_report_redirect: bool = False,
) -> bool:
  """Validates a redirect target URL; returns True when it is a report redirect."""
  if _is_graph_content_request(source_url, policy):
    try:
      validate_sharepoint_url(target_url, policy=policy)
    except ValueError as err:
      raise DisallowedHostError(
          f"Blocked Graph /content redirect: {err}"
      ) from err
    return False

  if _is_graph_reports_request(source_url, policy) or from_report_redirect:
    validate_report_download_url(target_url, policy=policy)
    return True

  validate_transport_url(target_url, policy=policy)
  return False


class AllowlistedHTTPAdapter(HTTPAdapter):
  """HTTPAdapter enforcing HTTPS, single-cloud host allowlist, and default timeouts."""

  def __init__(
      self,
      *args: Any,
      policy: CloudHostPolicy | None = None,
      cloud: object = None,
      default_timeout: tuple[int, int] | float = DEFAULT_HTTP_TIMEOUT,
      **kwargs: Any,
  ) -> None:
    self.cloud_host_policy = _resolve_policy(cloud=cloud, policy=policy)
    self.default_timeout = default_timeout
    super().__init__(*args, **kwargs)

  def send(
      self,
      request: requests.PreparedRequest,
      stream: bool = False,
      timeout: Any = None,
      verify: Any = True,
      cert: Any = None,
      proxies: Any = None,
  ) -> requests.Response:
    effective_timeout = self.default_timeout if timeout is None else timeout
    url = request.url or ""
    if getattr(
        request, _REPORT_REDIRECT_ATTR, False
    ) and not _has_authorization_header(request.headers):
      validate_report_download_url(url, policy=self.cloud_host_policy)
    else:
      validate_transport_url(url, policy=self.cloud_host_policy)
    return super().send(
        request,
        stream=stream,
        timeout=effective_timeout,
        verify=verify,
        cert=cert,
        proxies=proxies,
    )


class AllowlistedSession(requests.Session):
  """requests.Session enforcing single-cloud host allowlist, redirects, and timeouts."""

  def __init__(
      self,
      *,
      policy: CloudHostPolicy | None = None,
      cloud: object = None,
      default_timeout: tuple[int, int] | float = DEFAULT_HTTP_TIMEOUT,
  ) -> None:
    super().__init__()
    self.cloud_host_policy = _resolve_policy(cloud=cloud, policy=policy)
    self.default_timeout = default_timeout
    self.adapters.pop("http://", None)
    adapter = AllowlistedHTTPAdapter(
        policy=self.cloud_host_policy,
        default_timeout=self.default_timeout,
    )
    self.mount("https://", adapter)

  def request(
      self,
      method: str | bytes,
      url: str | bytes,
      *args: Any,
      **kwargs: Any,
  ) -> requests.Response:
    validate_transport_url(url, policy=self.cloud_host_policy)
    return super().request(method, url, *args, **kwargs)

  def send(
      self,
      request: requests.PreparedRequest,
      **kwargs: Any,
  ) -> requests.Response:
    if kwargs.get("timeout") is None:
      kwargs["timeout"] = self.default_timeout
    url = request.url or ""
    if getattr(
        request, _REPORT_REDIRECT_ATTR, False
    ) and not _has_authorization_header(request.headers):
      validate_report_download_url(url, policy=self.cloud_host_policy)
    else:
      validate_transport_url(url, policy=self.cloud_host_policy)
    return super().send(request, **kwargs)

  def resolve_redirects(
      self,
      resp: requests.Response,
      req: requests.PreparedRequest,
      stream: bool = False,
      timeout: Any = None,
      verify: Any = True,
      cert: Any = None,
      proxies: Any = None,
      yield_requests: bool = False,
      **adapter_kwargs: Any,
  ) -> Any:
    # requests invokes resolve_redirects(..., yield_requests=True) even when
    # allow_redirects=False solely to populate Response._next. Returning empty
    # avoids rejecting unfollowed redirects inside rebuild_auth(); any request
    # actually dispatched is still validated by send().
    if yield_requests:
      return
    yield from super().resolve_redirects(
        resp,
        req,
        stream=stream,
        timeout=timeout,
        verify=verify,
        cert=cert,
        proxies=proxies,
        yield_requests=False,
        **adapter_kwargs,
    )

  def rebuild_auth(
      self,
      prepared_request: requests.PreparedRequest,
      response: requests.Response,
  ) -> None:
    super().rebuild_auth(prepared_request, response)
    source_url = response.url or (
        response.request.url if response.request is not None else ""
    )
    target_url = prepared_request.url or ""
    prev_report_redirect = bool(
        response.request is not None
        and getattr(response.request, _REPORT_REDIRECT_ATTR, False)
    )
    # Clear any copied flag before validating this hop.
    setattr(prepared_request, _REPORT_REDIRECT_ATTR, False)

    is_report_redirect = _validate_redirect_target(
        source_url,
        target_url,
        self.cloud_host_policy,
        from_report_redirect=prev_report_redirect,
    )
    # Strip Authorization whenever redirecting across hosts (defense-in-depth).
    source_host = (urlsplit(source_url).hostname or "").lower()
    target_host = (urlsplit(target_url).hostname or "").lower()
    if source_host != target_host:
      prepared_request.headers.pop("Authorization", None)
    if is_report_redirect and not _has_authorization_header(
        prepared_request.headers
    ):
      setattr(prepared_request, _REPORT_REDIRECT_ATTR, True)


def create_aiohttp_host_trace_config(
    *,
    policy: CloudHostPolicy | None = None,
    cloud: object = None,
) -> Any:
  """Creates an aiohttp.TraceConfig enforcing the single-cloud host allowlist."""
  aiohttp = importlib.import_module("aiohttp")

  resolved_policy = _resolve_policy(cloud=cloud, policy=policy)
  trace_config = aiohttp.TraceConfig()

  async def _on_request_start(
      _session: Any, _trace_config_ctx: Any, params: Any
  ) -> None:
    url_obj = params.url
    if (
        getattr(url_obj, "user", None) is not None
        or getattr(url_obj, "password", None) is not None
    ):
      raise DisallowedHostError("URL must not contain embedded credentials.")
    validate_transport_url(str(url_obj), policy=resolved_policy)

  async def _on_request_redirect(
      _session: Any, trace_config_ctx: Any, params: Any
  ) -> None:
    source_url = str(params.url)
    location = (
        params.response.headers.get("Location")
        or params.response.headers.get("URI")
        or ""
    )
    target_url = urljoin(source_url, location)
    prev_report = bool(getattr(trace_config_ctx, "from_report_redirect", False))
    is_report = _validate_redirect_target(
        source_url,
        target_url,
        resolved_policy,
        from_report_redirect=prev_report,
    )
    trace_config_ctx.from_report_redirect = is_report

  trace_config.on_request_start.append(_on_request_start)
  trace_config.on_request_redirect.append(_on_request_redirect)
  return trace_config
