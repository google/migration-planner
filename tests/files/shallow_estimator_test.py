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

"""Tests for ShallowFileEstimator and SpRestConnector.

Shallow Scan reads aggregate SharePoint REST StorageMetrics and ItemCount rather
than crawling the delta API, so these tests are organised in four layers, each
mocking at a different seam:

  1. `_split_library_endpoint`  - pure, no I/O. Endpoint string correctness.
  2. `SpRestConnector`          - mocks the session so the real retry, throttle
                                  and HTTP status handling executes.
  3. `_scan_document_libraries` - patches `_execute_get` so aggregation and
                                  threshold logic runs without any sleeping.
  4. `calculate_resource_metrics` - full orchestration over the Graph mock.

All test data is inline, so the suite needs no generated fixture and runs in
well under a second.

Run with:
  python3 -m unittest tests.files.shallow_estimator_test -v
"""

import threading
import unittest
from unittest import mock

from estimators.files_shallow.shallow_file_estimator import LibraryTarget
from estimators.files_shallow.shallow_file_estimator import ShallowFileEstimator
from tests.files.mocks import MockCertTokenManager
from tests.files.mocks import MockResponse
from tests.files.mocks import MockSpSession
from tests.files.mocks import MockUrlInvoker
from util.enums import FailureType
from util.enums import ResourceType
from util.files_shallow.sp_rest_connector import SpRestConnector
from util.utils import ScanConfig

TENANT = "https://contoso.sharepoint.com"
MY_TENANT = "https://contoso-my.sharepoint.com"

LARGE_LIMIT = 500


def build_config(**overrides):
  """Creates a ScanConfig with small thresholds so tests stay readable."""
  params = {
      "tenant_id": "test-tenant",
      "client_ids": ["test-client-1"],
      "client_secrets": ["test-secret-1"],
      "user_source": "tenant",
      "csv_path": "",
      "concurrency": 10,
      "retries": 1,
      "backoff": 1,
      "parallel_batches": 5,
      "large_resource_count_limit": LARGE_LIMIT,
      "max_allowed_depth": 3,
  }
  params.update(overrides)
  return ScanConfig(**params)


def storage_body(file_count, stream_size, total_size=None, additional_size=None):
  """Builds a GetFolderByServerRelativeUrl StorageMetrics response body."""
  body = {
      "StorageMetrics": {
          "TotalFileCount": file_count,
          "TotalFileStreamSize": stream_size,
          "TotalSize": total_size if total_size is not None else stream_size,
      }
  }
  if additional_size is not None:
    body["StorageMetrics"]["AdditionalFileStreamSize"] = additional_size
  return body


class SplitLibraryEndpointTest(unittest.TestCase):
  """Layer 1: endpoint construction. Pure function, no I/O."""

  def setUp(self):
    self.connector = SpRestConnector(MockCertTokenManager(), max_retries=1)

  def test_endpoint_components(self):
    """Verify REST addressing components for every library shape we support."""
    cases = [
        (
            "onedrive",
            f"{MY_TENANT}/personal/alice_contoso_com",
            f"{MY_TENANT}/personal/alice_contoso_com/Documents",
            f"{MY_TENANT}/personal/alice_contoso_com",
            "/personal/alice_contoso_com/Documents",
            "contoso-my.sharepoint.com",
        ),
        (
            "site_collection_encoded_space",
            f"{TENANT}/sites/Finance",
            f"{TENANT}/sites/Finance/Shared%20Documents",
            f"{TENANT}/sites/Finance",
            "/sites/Finance/Shared Documents",
            "contoso.sharepoint.com",
        ),
        (
            "subsite_rooted_at_own_web",
            f"{TENANT}/sites/Finance/HR",
            f"{TENANT}/sites/Finance/HR/Shared%20Documents",
            f"{TENANT}/sites/Finance/HR",
            "/sites/Finance/HR/Shared Documents",
            "contoso.sharepoint.com",
        ),
        (
            "apostrophe_odata_escaped",
            f"{TENANT}/sites/Legal",
            f"{TENANT}/sites/Legal/Bob's Docs",
            f"{TENANT}/sites/Legal",
            "/sites/Legal/Bob''s Docs",
            "contoso.sharepoint.com",
        ),
        (
            "system_library_site_assets",
            f"{TENANT}/sites/Finance",
            f"{TENANT}/sites/Finance/SiteAssets",
            f"{TENANT}/sites/Finance",
            "/sites/Finance/SiteAssets",
            "contoso.sharepoint.com",
        ),
        (
            "trailing_slash_tolerated",
            f"{TENANT}/sites/Finance/",
            f"{TENANT}/sites/Finance/Shared%20Documents/",
            f"{TENANT}/sites/Finance",
            "/sites/Finance/Shared Documents",
            "contoso.sharepoint.com",
        ),
    ]

    for name, web, library, exp_base, exp_path, exp_domain in cases:
      with self.subTest(case=name):
        base, path, domain = self.connector._split_library_endpoint(
            web, library
        )
        self.assertEqual(base, exp_base)
        self.assertEqual(path, exp_path)
        self.assertEqual(domain, exp_domain)

  def test_onedrive_endpoint_matches_pre_refactor_string(self):
    """Verify the OneDrive URLs are byte-identical to the pre-refactor build."""
    web = f"{MY_TENANT}/personal/alice_contoso_com"
    library = f"{web}/Documents"

    base, path, _ = self.connector._split_library_endpoint(web, library)

    # Reproduced verbatim from the OneDrive-only implementation this replaced.
    legacy_item = (
        f"{web}/_api/web/GetList('/personal/alice_contoso_com/Documents')"
        "?$select=ItemCount"
    )
    legacy_storage = (
        f"{web}/_api/web/GetFolderByServerRelativeUrl"
        "('/personal/alice_contoso_com/Documents')"
        "?$select=StorageMetrics&$expand=StorageMetrics"
    )

    self.assertEqual(
        f"{base}/_api/web/GetList('{path}')?$select=ItemCount", legacy_item
    )
    self.assertEqual(
        f"{base}/_api/web/GetFolderByServerRelativeUrl('{path}')"
        "?$select=StorageMetrics&$expand=StorageMetrics",
        legacy_storage,
    )

  def test_invalid_urls_raise(self):
    """Verify unusable URLs raise rather than producing a malformed endpoint."""
    cases = [
        ("no_scheme_or_host", "not-a-url", "not-a-url"),
        ("empty_web", "", f"{TENANT}/sites/Finance/Shared Documents"),
    ]
    for name, web, library in cases:
      with self.subTest(case=name):
        with self.assertRaises(ValueError):
          self.connector._split_library_endpoint(web, library)


class SpRestConnectorHttpTest(unittest.TestCase):
  """Layer 2: real retry/throttle logic against a mocked session."""

  def setUp(self):
    self.session = MockSpSession()
    self.token_manager = MockCertTokenManager(self.session)
    # max_retries=1 keeps the backoff loop from actually sleeping.
    self.connector = SpRestConnector(
        self.token_manager, max_retries=1, backoff=1
    )
    self.web = f"{TENANT}/sites/Finance"
    self.library = f"{self.web}/Shared Documents"

  def _get_metrics(self):
    return self.connector.get_library_metrics(
        self.web, self.library, logger=lambda *_: None
    )

  def test_success_parses_counts(self):
    """Verify a healthy pair of responses parses into derived counts."""
    self.session.register("GetList(", MockResponse(200, {"ItemCount": 130}))
    self.session.register(
        "GetFolderByServerRelativeUrl(",
        MockResponse(200, storage_body(100, 2048, 4096)),
    )

    result = self._get_metrics()

    self.assertEqual(result["item_count"], 130)
    self.assertEqual(result["file_count"], 100)
    self.assertEqual(result["folder_count"], 30)
    self.assertEqual(result["active_size_bytes"], 2048)
    self.assertEqual(result["total_size_bytes"], 4096)

  def test_folder_count_never_negative(self):
    """Verify a file count above item count clamps folder count to zero."""
    self.session.register("GetList(", MockResponse(200, {"ItemCount": 5}))
    self.session.register(
        "GetFolderByServerRelativeUrl(",
        MockResponse(200, storage_body(9, 1024)),
    )

    self.assertEqual(self._get_metrics()["folder_count"], 0)

  def test_odata_string_integers_are_parsed(self):
    """Verify OData numeric strings are coerced to ints."""
    self.session.register("GetList(", MockResponse(200, {"ItemCount": "42"}))
    self.session.register(
        "GetFolderByServerRelativeUrl(",
        MockResponse(200, storage_body("30", "1024", "2048")),
    )

    result = self._get_metrics()

    self.assertEqual(result["item_count"], 42)
    self.assertEqual(result["file_count"], 30)
    self.assertEqual(result["folder_count"], 12)

  def test_http_403_raises_permission_error(self):
    """Verify 403 surfaces as PermissionError so the DL is marked failed."""
    self.session.register(
        "GetList(", MockResponse(403, {}, text="Access denied.")
    )

    with self.assertRaises(PermissionError):
      self._get_metrics()

  def test_http_404_yields_zeros_without_raising(self):
    """Verify 404 returns an empty body and therefore zeros, not a failure.

    This documents existing behaviour: `_execute_get` maps 404 to `{}`, so a
    missing library reports zeros rather than being recorded as failed.
    """
    self.session.register("GetList(", MockResponse(404, {}))
    self.session.register("GetFolderByServerRelativeUrl(", MockResponse(404, {}))

    result = self._get_metrics()

    self.assertEqual(result["item_count"], 0)
    self.assertEqual(result["file_count"], 0)
    self.assertEqual(result["folder_count"], 0)
    self.assertEqual(result["active_size_bytes"], 0)

  def test_http_500_exhausts_retries_and_raises(self):
    """Verify a persistent server error raises once retries are exhausted."""
    self.session.register(
        "GetList(", MockResponse(500, {}, text="Internal Server Error")
    )

    with self.assertRaises(RuntimeError):
      self._get_metrics()

  def test_http_429_exhausts_retries_and_raises(self):
    """Verify sustained throttling raises rather than reporting zeros."""
    self.session.register(
        "GetList(",
        MockResponse(429, {}, text="Throttled", headers={"Retry-After": "0"}),
    )

    with self.assertRaises(RuntimeError):
      self._get_metrics()

  def test_http_429_then_success_sets_throttle_gate(self):
    """Verify a 429 is retried after Retry-After and opens the throttle gate."""
    connector = SpRestConnector(self.token_manager, max_retries=3, backoff=1)
    self.session.register(
        "GetList(",
        MockResponse(429, {}, text="Throttled", headers={"Retry-After": "0"}),
        MockResponse(200, {"ItemCount": 7}),
    )
    self.session.register(
        "GetFolderByServerRelativeUrl(",
        MockResponse(200, storage_body(5, 512)),
    )

    result = connector.get_library_metrics(
        self.web, self.library, logger=lambda *_: None
    )

    self.assertEqual(result["item_count"], 7)
    self.assertEqual(result["folder_count"], 2)
    self.assertGreater(connector.throttle_until, 0.0)

  def test_http_401_refreshes_token_then_succeeds(self):
    """Verify a 401 triggers an inline token refresh and then retries."""
    connector = SpRestConnector(self.token_manager, max_retries=3, backoff=1)
    self.session.register(
        "GetList(",
        MockResponse(401, {}, text="Unauthorized"),
        MockResponse(200, {"ItemCount": 3}),
    )
    self.session.register(
        "GetFolderByServerRelativeUrl(",
        MockResponse(200, storage_body(3, 256)),
    )

    result = connector.get_library_metrics(
        self.web, self.library, logger=lambda *_: None
    )

    self.assertEqual(result["item_count"], 3)
    self.assertEqual(
        self.token_manager.refresh_calls, ["contoso.sharepoint.com"]
    )

  def test_stop_event_short_circuits(self):
    """Verify an already-set stop event returns empty without calling out."""
    stop_event = threading.Event()
    stop_event.set()
    self.session.register("GetList(", MockResponse(200, {"ItemCount": 99}))

    result = self.connector.get_item_counts(
        self.web, self.library, lambda *_: None, stop_event
    )

    self.assertEqual(result, 0)
    self.assertEqual(self.session.get_calls(), [])


class ShallowScanBaseTest(unittest.TestCase):
  """Shared setup for the estimator-level layers."""

  def setUp(self):
    self.session = MockSpSession()
    self.token_manager = MockCertTokenManager(self.session)
    self.stop_event = threading.Event()
    self.config = build_config()
    self.id_to_display = {}

    self.estimator = ShallowFileEstimator(
        config=self.config,
        url_invoker=mock.Mock(),
        cert_token_manager=self.token_manager,
        logger=lambda *_: None,
        stop_event=self.stop_event,
        progress_update_callback=lambda *a, **k: None,
    )
    self.estimator.set_id_to_display_name_map(self.id_to_display)
    self.estimator.site_to_metadata = {}

  def register_site(self, site_id, url, is_personal=False, site_level=0):
    self.id_to_display[site_id] = url
    self.estimator.site_to_metadata[site_id] = {"isPersonalSite": is_personal}
    return site_id

  def register_library(self, drive_id, url):
    self.id_to_display[drive_id] = url
    return drive_id

  def build_metrics(self, site_ids):
    """Initialises a metrics dict containing the given root site collections."""
    metrics = self.estimator._initialize_metrics_structure()
    metrics["siteMetrics"] = {
        site_id: {"siteLevel": 0, "dlCount": 1} for site_id in site_ids
    }
    self.estimator._prepare_root_sites(metrics)
    return metrics

  def run_scan(self, metrics, subsite_to_drives, subsite_to_top_level_site,
               library_data, failures=None):
    """Runs the Phase 2 scan with `_execute_get` patched to canned data.

    `library_data` maps a drive id to either a dict of
    (item_count, file_count, stream_size) or an Exception to raise.
    """
    failures = failures if failures is not None else []
    captured = []
    lock = threading.Lock()

    # Resolve endpoints back to a drive id via the library URL path.
    path_to_drive = {}
    for drive_id in library_data:
      url = self.id_to_display[drive_id]
      path_to_drive[url.split("://", 1)[-1].split("/", 1)[-1]] = drive_id

    def fake_execute_get(_self, endpoint, base_url, domain, logger,
                         stop_event=None):
      with lock:
        captured.append(endpoint)

      drive_id = None
      for path, candidate in path_to_drive.items():
        if path.replace("%20", " ") in endpoint.replace("%20", " "):
          drive_id = candidate
          break

      if drive_id is None:
        raise RuntimeError(f"Unexpected endpoint: {endpoint}")

      data = library_data[drive_id]
      if isinstance(data, BaseException):
        raise data
      if isinstance(data, dict) and "GetList(" in endpoint:
        if isinstance(data.get("item"), BaseException):
          raise data["item"]
        return {"ItemCount": data["item"]}
      if isinstance(data.get("storage"), BaseException):
        raise data["storage"]
      return storage_body(
          data["files"], data["size"], data.get("total"), data.get("additional")
      )

    targets = self.estimator._build_library_targets(
        metrics, subsite_to_drives, subsite_to_top_level_site, failures
    )
    with mock.patch.object(SpRestConnector, "_execute_get", fake_execute_get):
      processed, failed = self.estimator._scan_document_libraries(
          metrics, targets, subsite_to_top_level_site, failures
      )
    self.estimator._finalize_tenant_totals(metrics, processed, failed)

    return {
        "metrics": metrics,
        "processed": processed,
        "failed": failed,
        "failures": failures,
        "endpoints": captured,
        "targets": targets,
    }


class LibraryTargetTest(ShallowScanBaseTest):
  """Layer 3a: expansion of discovery output into library targets."""

  def test_every_discovered_library_is_targeted(self):
    """Verify no filtering is applied, including system libraries."""
    site = self.register_site("siteA", f"{TENANT}/sites/Finance")
    self.register_library("d1", f"{TENANT}/sites/Finance/Shared%20Documents")
    self.register_library("d2", f"{TENANT}/sites/Finance/SiteAssets")
    self.register_library("d3", f"{TENANT}/sites/Finance/Style%20Library")
    metrics = self.build_metrics([site])

    targets = self.estimator._build_library_targets(
        metrics, {site: ["d1", "d2", "d3"]}, {}, []
    )

    self.assertEqual([t.drive_id for t in targets], ["d1", "d2", "d3"])
    for target in targets:
      self.assertEqual(target.owning_site_id, site)
      self.assertEqual(target.top_level_site_id, site)

  def test_subsite_library_is_rooted_at_subsite_web(self):
    """Verify a subsite library keeps its own web but rolls up to the root."""
    root = self.register_site("siteA", f"{TENANT}/sites/Finance")
    sub = self.register_site("siteA_hr", f"{TENANT}/sites/Finance/HR")
    self.register_library("d1", f"{TENANT}/sites/Finance/HR/Shared%20Documents")
    metrics = self.build_metrics([root])

    targets = self.estimator._build_library_targets(
        metrics, {sub: ["d1"]}, {sub: root}, []
    )

    self.assertEqual(len(targets), 1)
    self.assertEqual(targets[0].web_base_url, f"{TENANT}/sites/Finance/HR")
    self.assertEqual(targets[0].owning_site_id, sub)
    self.assertEqual(targets[0].top_level_site_id, root)

  def test_unresolvable_urls_are_skipped_and_recorded(self):
    """Verify sites and libraries without a usable URL are excluded."""
    good = self.register_site("siteA", f"{TENANT}/sites/Finance")
    bad_site = self.register_site("siteB", "")
    self.register_library("d1", f"{TENANT}/sites/Finance/Shared%20Documents")
    self.register_library("d_bad", "")
    metrics = self.build_metrics([good, bad_site])
    failures = []

    targets = self.estimator._build_library_targets(
        metrics,
        {good: ["d1", "d_bad"], bad_site: ["d2"]},
        {},
        failures,
    )

    self.assertEqual([t.drive_id for t in targets], ["d1"])
    self.assertEqual(len(failures), 2)
    for failure in failures:
      self.assertEqual(failure["type"], FailureType.NOT_FOUND.name)

  def test_libraries_of_unknown_site_are_ignored(self):
    """Verify libraries rolling up to a site absent from the report are dropped."""
    site = self.register_site("siteA", f"{TENANT}/sites/Finance")
    self.register_library("d1", f"{TENANT}/sites/Finance/Shared%20Documents")
    self.register_library("d9", f"{TENANT}/sites/Ghost/Shared%20Documents")
    metrics = self.build_metrics([site])

    targets = self.estimator._build_library_targets(
        metrics, {site: ["d1"], "siteGhost": ["d9"]}, {}, []
    )

    self.assertEqual([t.drive_id for t in targets], ["d1"])


class ShallowScanAggregationTest(ShallowScanBaseTest):
  """Layer 3b: metric aggregation and threshold evaluation."""

  def test_single_onedrive_library(self):
    """Verify a lone OneDrive library produces the expected derived metrics."""
    site = self.register_site(
        "od1", f"{MY_TENANT}/personal/alice_contoso_com", is_personal=True
    )
    drive = self.register_library(
        "b!drive1", f"{MY_TENANT}/personal/alice_contoso_com/Documents"
    )
    metrics = self.build_metrics([site])

    out = self.run_scan(
        metrics, {site: [drive]}, {},
        {drive: {"item": 13, "files": 10, "size": 1024}},
    )

    site_metrics = out["metrics"]["siteMetrics"][site]
    self.assertEqual(site_metrics["fileCount"], 10)
    self.assertEqual(site_metrics["folderCount"], 3)
    self.assertEqual(site_metrics["totalSize"], 1024)
    self.assertEqual(site_metrics["resourceCount"], 13)
    self.assertEqual(out["processed"], 1)
    self.assertEqual(out["failed"], 0)
    self.assertEqual(len(out["endpoints"]), 2)

  def test_multiple_libraries_roll_up_to_one_site(self):
    """Verify sibling libraries accumulate rather than overwrite."""
    site = self.register_site("siteA", f"{TENANT}/sites/Finance")
    d1 = self.register_library("d1", f"{TENANT}/sites/Finance/Shared%20Documents")
    d2 = self.register_library("d2", f"{TENANT}/sites/Finance/SiteAssets")
    metrics = self.build_metrics([site])

    out = self.run_scan(
        metrics, {site: [d1, d2]}, {},
        {
            d1: {"item": 100, "files": 80, "size": 1000},
            d2: {"item": 50, "files": 45, "size": 500},
        },
    )

    site_metrics = out["metrics"]["siteMetrics"][site]
    self.assertEqual(site_metrics["fileCount"], 125)
    self.assertEqual(site_metrics["folderCount"], 25)
    self.assertEqual(site_metrics["totalSize"], 1500)
    self.assertEqual(site_metrics["resourceCount"], 150)

  def test_subsite_library_rolls_up_to_top_level_site(self):
    """Verify subsite libraries land on the root site collection row."""
    root = self.register_site("siteA", f"{TENANT}/sites/Finance")
    sub = self.register_site("siteA_hr", f"{TENANT}/sites/Finance/HR")
    d1 = self.register_library("d1", f"{TENANT}/sites/Finance/Shared%20Documents")
    d2 = self.register_library(
        "d2", f"{TENANT}/sites/Finance/HR/Shared%20Documents"
    )
    metrics = self.build_metrics([root])

    out = self.run_scan(
        metrics, {root: [d1], sub: [d2]}, {sub: root},
        {
            d1: {"item": 10, "files": 8, "size": 100},
            d2: {"item": 20, "files": 15, "size": 200},
        },
    )

    self.assertNotIn(sub, out["metrics"]["siteMetrics"])
    site_metrics = out["metrics"]["siteMetrics"][root]
    self.assertEqual(site_metrics["fileCount"], 23)
    self.assertEqual(site_metrics["folderCount"], 7)

  def test_per_library_drive_metrics(self):
    """Verify driveMetrics holds each library's own numbers, not the roll-up."""
    site = self.register_site("siteA", f"{TENANT}/sites/Finance")
    d1 = self.register_library("d1", f"{TENANT}/sites/Finance/Shared%20Documents")
    d2 = self.register_library("d2", f"{TENANT}/sites/Finance/SiteAssets")
    metrics = self.build_metrics([site])

    out = self.run_scan(
        metrics, {site: [d1, d2]}, {},
        {
            d1: {"item": 100, "files": 80, "size": 1000},
            d2: {"item": 50, "files": 45, "size": 500},
        },
    )

    drive_metrics = out["metrics"]["driveMetrics"]
    self.assertEqual(drive_metrics[d1]["fileCount"], 80)
    self.assertEqual(drive_metrics[d1]["folderCount"], 20)
    self.assertEqual(drive_metrics[d2]["fileCount"], 45)
    self.assertEqual(drive_metrics[d2]["folderCount"], 5)

  def test_threshold_levels(self):
    """Verify Large fires at DL, Subsite and Site with right parents."""
    root = self.register_site("siteA", f"{TENANT}/sites/Finance")
    sub = self.register_site("siteA_hr", f"{TENANT}/sites/Finance/HR")
    d1 = self.register_library(
        "d1", f"{TENANT}/sites/Finance/HR/Shared%20Documents"
    )
    metrics = self.build_metrics([root])

    out = self.run_scan(
        metrics, {sub: [d1]}, {sub: root},
        {d1: {"item": LARGE_LIMIT + 1, "files": 1, "size": 10}},
    )

    large = {(r["type"], r["id"], r["parent"])
             for r in out["metrics"]["tenantLevelLargeResources"]}
    expected = {
        (ResourceType.DL.value, d1, sub),
        (ResourceType.SUBSITE.value, sub, root),
        (ResourceType.SITE.value, root, "N/A (Top level site)"),
    }

    self.assertEqual(large, expected)
    self.assertEqual(out["metrics"]["siteMetrics"][root]["largeResourceCount"], 3)
    self.assertEqual(out["metrics"]["tenantLevelLargeResourceCount"], 3)
    self.assertNotIn("tenantLevelWarningResources", out["metrics"])
    self.assertNotIn("warningResourceCount", out["metrics"]["siteMetrics"][root])

  def test_no_subsite_entry_for_top_level_owned_library(self):
    """Verify a root-owned library emits DL and SITE but never SUBSITE."""
    site = self.register_site("siteA", f"{TENANT}/sites/Finance")
    d1 = self.register_library("d1", f"{TENANT}/sites/Finance/Shared%20Documents")
    metrics = self.build_metrics([site])

    out = self.run_scan(
        metrics, {site: [d1]}, {},
        {d1: {"item": LARGE_LIMIT + 1, "files": 1, "size": 10}},
    )

    types = [r["type"] for r in out["metrics"]["tenantLevelLargeResources"]]
    self.assertIn(ResourceType.DL.value, types)
    self.assertIn(ResourceType.SITE.value, types)
    self.assertNotIn(ResourceType.SUBSITE.value, types)

  def test_threshold_boundary_is_strict(self):
    """Verify a count exactly at the limit does not breach."""
    cases = [
        ("exactly_at_large", LARGE_LIMIT, 0),
        ("one_over_large", LARGE_LIMIT + 1, 2),
    ]
    for name, item_count, expected_large in cases:
      with self.subTest(case=name):
        self.setUp()
        site = self.register_site("siteA", f"{TENANT}/sites/Finance")
        d1 = self.register_library(
            "d1", f"{TENANT}/sites/Finance/Shared%20Documents"
        )
        metrics = self.build_metrics([site])

        out = self.run_scan(
            metrics, {site: [d1]}, {},
            {d1: {"item": item_count, "files": 1, "size": 10}},
        )

        self.assertEqual(
            out["metrics"]["tenantLevelLargeResourceCount"],
            expected_large,
        )

  def test_tenant_totals_equal_sum_of_sites(self):
    """Verify tenant roll-up equals the sum of the site rows."""
    site_a = self.register_site("siteA", f"{TENANT}/sites/Finance")
    site_b = self.register_site("siteB", f"{TENANT}/sites/Legal")
    d1 = self.register_library("d1", f"{TENANT}/sites/Finance/Shared%20Documents")
    d2 = self.register_library("d2", f"{TENANT}/sites/Legal/Shared%20Documents")
    metrics = self.build_metrics([site_a, site_b])

    out = self.run_scan(
        metrics, {site_a: [d1], site_b: [d2]}, {},
        {
            d1: {"item": 100, "files": 80, "size": 1000},
            d2: {"item": 40, "files": 30, "size": 400},
        },
    )

    result = out["metrics"]
    site_values = result["siteMetrics"].values()
    self.assertEqual(
        result["fileCount"], sum(s["fileCount"] for s in site_values)
    )
    self.assertEqual(
        result["folderCount"], sum(s["folderCount"] for s in site_values)
    )
    self.assertEqual(result["fileCount"], 110)
    self.assertEqual(result["folderCount"], 30)

  def test_unsupported_metrics_reported_as_na(self):
    """Verify metrics Shallow Scan cannot derive stay as N/A."""
    site = self.register_site("siteA", f"{TENANT}/sites/Finance")
    d1 = self.register_library("d1", f"{TENANT}/sites/Finance/Shared%20Documents")
    metrics = self.build_metrics([site])

    out = self.run_scan(
        metrics, {site: [d1]}, {}, {d1: {"item": 10, "files": 8, "size": 100}}
    )

    result = out["metrics"]
    self.assertTrue(result["isShallowScan"])
    for field in ("shortcutCount", "maxEffectiveDepth", "maxFolderDepth",
                  "folderCountExceedingDepthLimit",
                  "fileCountExceedingDepthLimit"):
      with self.subTest(field=field):
        self.assertEqual(result[field], "N/A")

    site_metrics = result["siteMetrics"][site]
    for field in ("shortcutCount", "folderCountExceedingDepthLimit",
                  "fileCountExceedingDepthLimit"):
      with self.subTest(site_field=field):
        self.assertEqual(site_metrics[field], "N/A")

  def test_site_classification(self):
    """Verify personal and team sites are classified for the report."""
    personal = self.register_site(
        "od1", f"{MY_TENANT}/personal/alice_contoso_com", is_personal=True
    )
    team = self.register_site("siteA", f"{TENANT}/sites/Finance")
    d1 = self.register_library(
        "d1", f"{MY_TENANT}/personal/alice_contoso_com/Documents"
    )
    d2 = self.register_library("d2", f"{TENANT}/sites/Finance/Shared%20Documents")
    metrics = self.build_metrics([personal, team])

    out = self.run_scan(
        metrics, {personal: [d1], team: [d2]}, {},
        {
            d1: {"item": 10, "files": 8, "size": 100},
            d2: {"item": 20, "files": 15, "size": 200},
        },
    )

    self.assertEqual(
        out["metrics"]["siteClassification"],
        {personal: "personal", team: "teams"},
    )

  def test_empty_target_list(self):
    """Verify a scan with nothing to do returns zeros without error."""
    site = self.register_site("siteA", f"{TENANT}/sites/Finance")
    metrics = self.build_metrics([site])

    processed, failed = self.estimator._scan_document_libraries(
        metrics, [], {}, []
    )

    self.assertEqual((processed, failed), (0, 0))

  def test_hard_stop_skips_remaining_libraries(self):
    """Verify a set stop event prevents any library from being queried."""
    site = self.register_site("siteA", f"{TENANT}/sites/Finance")
    d1 = self.register_library("d1", f"{TENANT}/sites/Finance/Shared%20Documents")
    metrics = self.build_metrics([site])
    self.stop_event.set()

    out = self.run_scan(
        metrics, {site: [d1]}, {}, {d1: {"item": 10, "files": 8, "size": 100}}
    )

    self.assertEqual(out["processed"], 0)
    self.assertEqual(out["endpoints"], [])


class ShallowScanFailureTest(ShallowScanBaseTest):
  """Layer 3c: failure isolation and recording."""

  def test_failure_types_are_recorded(self):
    """Verify each error kind maps to the right failure type and status."""
    cases = [
        (
            "permission_denied",
            PermissionError("HTTP 403 Forbidden"),
            FailureType.FAILURE_STATUS_CODE_ERROR.name,
            403,
        ),
        (
            "server_error",
            RuntimeError("HTTP 500 after retries"),
            FailureType.UNKNOWN_ERROR.name,
            500,
        ),
        (
            "throttled_out",
            RuntimeError("HTTP 429 after retries"),
            FailureType.UNKNOWN_ERROR.name,
            500,
        ),
    ]

    for name, error, expected_type, expected_status in cases:
      with self.subTest(case=name):
        self.setUp()
        site = self.register_site("siteA", f"{TENANT}/sites/Finance")
        d1 = self.register_library(
            "d1", f"{TENANT}/sites/Finance/Shared%20Documents"
        )
        metrics = self.build_metrics([site])

        out = self.run_scan(metrics, {site: [d1]}, {}, {d1: error})

        self.assertEqual(out["processed"], 1)
        self.assertEqual(out["failed"], 1)
        self.assertEqual(len(out["failures"]), 1)
        self.assertEqual(out["failures"][0]["type"], expected_type)
        self.assertEqual(out["failures"][0]["statusCode"], expected_status)
        self.assertEqual(out["metrics"]["siteMetrics"][site]["fileCount"], 0)

  def test_partial_failure_is_all_or_nothing(self):
    """Verify a library whose second call fails contributes nothing at all.

    This is the invariant chosen during design: no partial credit. If ItemCount
    succeeds but StorageMetrics fails, the library must not report the item
    count it already retrieved.
    """
    site = self.register_site("siteA", f"{TENANT}/sites/Finance")
    d1 = self.register_library("d1", f"{TENANT}/sites/Finance/Shared%20Documents")
    metrics = self.build_metrics([site])

    out = self.run_scan(
        metrics, {site: [d1]}, {},
        {d1: {"item": 500, "storage": RuntimeError("StorageMetrics failed"),
              "files": 0, "size": 0}},
    )

    site_metrics = out["metrics"]["siteMetrics"][site]
    self.assertEqual(site_metrics["fileCount"], 0)
    self.assertEqual(site_metrics["folderCount"], 0)
    self.assertEqual(site_metrics["resourceCount"], 0)
    self.assertEqual(site_metrics["totalSize"], 0)
    self.assertNotIn(d1, out["metrics"]["driveMetrics"])
    self.assertEqual(out["failed"], 1)
    self.assertEqual(out["metrics"]["tenantLevelLargeResourceCount"], 0)

  def test_failed_library_does_not_affect_siblings(self):
    """Verify one bad library leaves the rest of the site intact."""
    site = self.register_site("siteA", f"{TENANT}/sites/Finance")
    good = self.register_library(
        "d1", f"{TENANT}/sites/Finance/Shared%20Documents"
    )
    bad = self.register_library("d2", f"{TENANT}/sites/Finance/SiteAssets")
    metrics = self.build_metrics([site])

    out = self.run_scan(
        metrics, {site: [good, bad]}, {},
        {
            good: {"item": 100, "files": 80, "size": 1000},
            bad: RuntimeError("boom"),
        },
    )

    site_metrics = out["metrics"]["siteMetrics"][site]
    self.assertEqual(site_metrics["fileCount"], 80)
    self.assertEqual(site_metrics["folderCount"], 20)
    self.assertEqual(out["processed"], 2)
    self.assertEqual(out["failed"], 1)
    self.assertIn(good, out["metrics"]["driveMetrics"])
    self.assertNotIn(bad, out["metrics"]["driveMetrics"])


class ShallowScanOrchestrationTest(unittest.TestCase):
  """Layer 4: calculate_resource_metrics end to end over the Graph mock."""

  def build_graph_data(self):
    """Builds a minimal tenant: one team site with two document libraries."""
    site = {
        "id": "siteA",
        "displayName": "Finance",
        "webUrl": f"{TENANT}/sites/Finance",
        "isPersonalSite": False,
        "drives": ["d1", "d2"],
        "lists": [],
        "subsites": [],
    }
    return {
        "root_site": "siteA",
        "sites": {"siteA": site},
        "all_sites": [site],
        "lists": {},
        "drives": {
            "d1": {
                "id": "d1",
                "name": "Documents",
                "driveType": "documentLibrary",
                "webUrl": f"{TENANT}/sites/Finance/Shared%20Documents",
            },
            "d2": {
                "id": "d2",
                "name": "Site Assets",
                "driveType": "documentLibrary",
                "webUrl": f"{TENANT}/sites/Finance/SiteAssets",
            },
        },
        "items": {},
        "licenses": [],
    }

  def build_estimator(self, graph_data, stop_event=None, logger=None):
    estimator = ShallowFileEstimator(
        config=build_config(),
        url_invoker=MockUrlInvoker(graph_data),
        cert_token_manager=MockCertTokenManager(),
        logger=logger if logger is not None else (lambda *_: None),
        stop_event=stop_event if stop_event is not None else threading.Event(),
        progress_update_callback=lambda *a, **k: None,
    )
    estimator.set_id_to_display_name_map({})
    return estimator

  def test_end_to_end_happy_path(self):
    """Verify discovery feeds Phase 2 and produces a complete report."""
    graph_data = self.build_graph_data()
    estimator = self.build_estimator(graph_data)
    failures = []

    def fake_execute_get(_self, endpoint, base_url, domain, logger,
                         stop_event=None):
      if "GetList(" in endpoint:
        return {"ItemCount": 100}
      return storage_body(80, 2048)

    with mock.patch.object(SpRestConnector, "_execute_get", fake_execute_get):
      result = estimator.calculate_resource_metrics({}, failures)

    self.assertTrue(result["isShallowScan"])
    self.assertIn("siteA", result["siteMetrics"])
    # Two libraries, each 80 files and 20 folders.
    self.assertEqual(result["siteMetrics"]["siteA"]["fileCount"], 160)
    self.assertEqual(result["siteMetrics"]["siteA"]["folderCount"], 40)
    self.assertEqual(result["fileCount"], 160)
    self.assertEqual(result["folderCount"], 40)
    self.assertEqual(len(result["driveMetrics"]), 2)

  def test_site_discovery_failure_is_recorded(self):
    """Verify a Graph 500 during discovery surfaces as a failure."""
    graph_data = self.build_graph_data()
    estimator = self.build_estimator(graph_data)
    estimator.url_invoker.token_manager.session.custom_responses["/sites"] = (
        500,
        {"error": {"message": "Top-level Sites Fetch Failure Simulation"}},
    )
    failures = []

    def fake_execute_get(_self, endpoint, base_url, domain, logger,
                         stop_event=None):
      if "GetList(" in endpoint:
        return {"ItemCount": 10}
      return storage_body(8, 100)

    with mock.patch.object(SpRestConnector, "_execute_get", fake_execute_get):
      estimator.calculate_resource_metrics({}, failures)

    self.assertTrue(failures, "Expected a discovery failure to be recorded")

  def test_unexpected_exception_returns_empty_metrics(self):
    """Verify an unexpected error is captured rather than propagated."""
    graph_data = self.build_graph_data()
    estimator = self.build_estimator(graph_data)
    failures = []

    with mock.patch.object(
        ShallowFileEstimator,
        "_discover_sites",
        side_effect=RuntimeError("catastrophic failure"),
    ):
      result = estimator.calculate_resource_metrics({}, failures)

    self.assertEqual(result, {})
    self.assertEqual(len(failures), 1)
    self.assertEqual(failures[0]["type"], FailureType.UNKNOWN_ERROR.name)
    self.assertEqual(failures[0]["statusCode"], 500)

  def test_hard_stop_before_phase_two(self):
    """Verify a stop requested during discovery skips the REST phase."""
    graph_data = self.build_graph_data()
    stop_event = threading.Event()
    stop_event.set()
    estimator = self.build_estimator(graph_data, stop_event)
    failures = []

    def fail_if_called(*_args, **_kwargs):
      raise AssertionError("Phase 2 must not run after a hard stop")

    with mock.patch.object(SpRestConnector, "_execute_get", fail_if_called):
      result = estimator.calculate_resource_metrics({}, failures)

    self.assertEqual(result.get("driveMetrics"), {})

  def test_hard_stop_during_phase_two_preserves_discovered_counts(self):
    """Verify that stopping during Phase 2 preserves discovered folders/files."""
    graph_data = self.build_graph_data()
    stop_event = threading.Event()
    logs = []
    estimator = self.build_estimator(graph_data, stop_event, logger=logs.append)
    failures = []

    call_count = 0
    lock = threading.Lock()

    def fake_execute_get(_self, endpoint, base_url, domain, logger, stop_event=None):
      nonlocal call_count
      with lock:
        call_count += 1
        # Set stop_event after the first library's REST calls (GetList & StorageMetrics)
        if call_count >= 2:
          stop_event.set()
      if "GetList(" in endpoint:
        return {"ItemCount": 100}
      return storage_body(80, 2048)

    with mock.patch.object(SpRestConnector, "_execute_get", fake_execute_get):
      result = estimator.calculate_resource_metrics({}, failures)

    self.assertTrue(result["isShallowScan"])
    # First library produced 80 files and 20 folders (100 - 80)
    self.assertEqual(result["folderCount"], 20)
    self.assertEqual(result["fileCount"], 80)
    self.assertEqual(
        result["folderCount"],
        sum(s.get("folderCount", 0) for s in result["siteMetrics"].values()),
    )
    self.assertEqual(
        result["fileCount"],
        sum(s.get("fileCount", 0) for s in result["siteMetrics"].values()),
    )
    self.assertIn("phase_runtimes", result)
    self.assertIn("drive_discovery_seconds", result["phase_runtimes"])
    self.assertIn("siteClassification", result)
    self.assertTrue(
        any("[Phase 2: Drive Discovery] Stopped after" in line for line in logs),
        f"Expected stopped log in: {logs}",
    )
    self.assertTrue(
        any("[Phase 2] Shallow Drive Discovery stopped." in line for line in logs),
        f"Expected phase 2 stopped log in: {logs}",
    )

  def test_phase_runtimes_tracked_and_logged(self):
    """Verify Phase 1 and Phase 2 runtimes are recorded in metrics and logged."""
    graph_data = self.build_graph_data()
    logs = []
    estimator = self.build_estimator(graph_data, logger=logs.append)
    failures = []

    def fake_execute_get(_self, endpoint, base_url, domain, logger, stop_event=None):
      if "GetList(" in endpoint:
        return {"ItemCount": 10}
      return storage_body(10, 1024)

    with mock.patch.object(SpRestConnector, "_execute_get", fake_execute_get):
      result = estimator.calculate_resource_metrics({}, failures)

    self.assertIn("phase_runtimes", result)
    phase_runtimes = result["phase_runtimes"]
    self.assertIn("site_discovery_seconds", phase_runtimes)
    self.assertIn("drive_discovery_seconds", phase_runtimes)
    self.assertIsInstance(phase_runtimes["site_discovery_seconds"], float)
    self.assertIsInstance(phase_runtimes["drive_discovery_seconds"], float)
    self.assertGreaterEqual(phase_runtimes["site_discovery_seconds"], 0.0)
    self.assertGreaterEqual(phase_runtimes["drive_discovery_seconds"], 0.0)

    # Check that logger was called for both phases
    phase1_logged = any("[Phase 1: Site Discovery] Completed in" in line for line in logs)
    phase2_logged = any("[Phase 2: Drive Discovery] Completed in" in line for line in logs)
    self.assertTrue(phase1_logged, f"Expected Phase 1 log in: {logs}")
    self.assertTrue(phase2_logged, f"Expected Phase 2 log in: {logs}")

  def test_deep_file_estimator_phase_runtimes_tracked_and_logged(self):
    """Verify FileEstimator (Deep Scan) records and logs phase runtimes."""
    from estimators.file_estimator import FileEstimator
    graph_data = self.build_graph_data()
    logs = []
    estimator = FileEstimator(
        config=build_config(),
        url_invoker=MockUrlInvoker(graph_data),
        logger=logs.append,
        stop_event=threading.Event(),
        progress_update_callback=lambda *a, **k: None,
    )
    failures = []
    result = estimator.calculate_resource_metrics({}, failures)

    self.assertIn("phase_runtimes", result)
    phase_runtimes = result["phase_runtimes"]
    self.assertIn("site_discovery_seconds", phase_runtimes)
    self.assertIn("drive_discovery_seconds", phase_runtimes)
    self.assertIsInstance(phase_runtimes["site_discovery_seconds"], float)
    self.assertIsInstance(phase_runtimes["drive_discovery_seconds"], float)
    self.assertGreaterEqual(phase_runtimes["site_discovery_seconds"], 0.0)
    self.assertGreaterEqual(phase_runtimes["drive_discovery_seconds"], 0.0)

    phase1_logged = any("[Phase 1: Site Discovery] Completed in" in line for line in logs)
    phase2_logged = any("[Phase 2: Drive Discovery] Completed in" in line for line in logs)
    self.assertTrue(phase1_logged, f"Expected Phase 1 log in: {logs}")
    self.assertTrue(phase2_logged, f"Expected Phase 2 log in: {logs}")


class ShallowScanReportCsvUploadTest(unittest.TestCase):
  """Verifies uploading a Shallow Scan site_report CSV passes validation and parses metrics."""

  def _make_dummy_tool(self, csv_path: str, shallow_toggle: bool = False):
    from ui.files_ui import FileMigrationEstimatorTool

    class DummyVar:
      def __init__(self, val):
        self._val = val
      def get(self):
        return self._val

    tool = object.__new__(FileMigrationEstimatorTool)
    tool.user_source = DummyVar("csv")
    tool.user_csv_path = DummyVar(csv_path)
    tool.include_personal_sites = DummyVar(True)
    tool.include_team_sites = DummyVar(True)
    tool.val_shallow_scan = shallow_toggle
    tool.skipped_actual_scan = False
    return tool

  def test_shallow_scan_site_report_csv_validates_and_parses(self):
    """Uploading a shallow scan site_report.csv with N/A columns succeeds and preserves Shallow Scan semantics."""
    import os
    import tempfile

    csv_content = (
        "Site URL/Name,Subsite Count,DL Count,List Count,Folder Count,File Count,"
        "Shortcut Count,Folder Count > Depth Limit 100,File Count > Depth Limit 100,"
        "Entities with > 500k item count,Entities with > 200k item count,Corpus Size,Suggested Batch\n"
        "https://smh3v-my.sharepoint.com/personal/bugbash5_smh3v_onmicrosoft_com,0,1,4,2,99997,N/A,N/A,N/A,0,0,73.24 MB,Batch 1\n"
        "https://smh3v-my.sharepoint.com/personal/bugbash4_smh3v_onmicrosoft_com,0,1,8,3,99977,N/A,N/A,N/A,0,0,73.24 MB,Batch 2\n"
        "https://smh3v-my.sharepoint.com/personal/runwaydrivetest100_smh3v_onmicrosoft_com,0,1,3,200,17540,N/A,N/A,N/A,0,0,540.93 GB,Batch 4\n"
    )

    with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False) as tmp:
      tmp.write(csv_content)
      tmp_path = tmp.name

    try:
      tool = self._make_dummy_tool(tmp_path, shallow_toggle=False)
      config = build_config(user_source="csv", csv_path=tmp_path)

      # 1. _validate_csv must not raise "CSV contains empty or null values."
      with mock.patch("ui.files_ui.messagebox.showerror") as mock_err:
        tool._validate_csv()
        mock_err.assert_not_called()

      # 2. _try_get_metrics_from_csv_report must parse N/A safely and flag the report as shallow
      #    for display, without overriding the Shallow Scan toggle (which drives ETA exclusions)
      metrics = tool._try_get_metrics_from_csv_report(config)
      self.assertIsNotNone(metrics)
      self.assertTrue(metrics["isShallowScan"])
      self.assertFalse(tool.val_shallow_scan)
      self.assertFalse(config.shallow_scan)
      self.assertTrue(tool.skipped_actual_scan)

      self.assertEqual(metrics["siteCount"], 3)
      self.assertEqual(metrics["folderCount"], 2 + 3 + 200)
      self.assertEqual(metrics["fileCount"], 99997 + 99977 + 17540)
      self.assertEqual(metrics["shortcutCount"], "N/A")
      self.assertEqual(metrics["folderCountExceedingDepthLimit"], "N/A")
      self.assertEqual(metrics["fileCountExceedingDepthLimit"], "N/A")

      s1 = metrics["siteMetrics"]["https://smh3v-my.sharepoint.com/personal/bugbash5_smh3v_onmicrosoft_com"]
      self.assertEqual(s1["folderCount"], 2)
      self.assertEqual(s1["fileCount"], 99997)
      self.assertEqual(s1["shortcutCount"], "N/A")
      self.assertEqual(s1["folderCountExceedingDepthLimit"], "N/A")
      self.assertEqual(s1["fileCountExceedingDepthLimit"], "N/A")
      self.assertEqual(s1["resourceCount"], 99999)
      self.assertAlmostEqual(s1["totalSize"], 73.24 * (1024 ** 2), places=0)
    finally:
      if os.path.exists(tmp_path):
        os.remove(tmp_path)

  def test_shallow_scan_default_on_disables_deep_scan_settings(self):
    """Verify Shallow Scan defaults to True and disables Deep-Scan-only checkboxes.

    'Include Historical File Versions' stays enabled and keeps its value, since
    Shallow Scan estimates versions from StorageMetrics.
    """
    from ui.files_shallow import shallow_ui_helpers
    from ui.files_ui import FileMigrationEstimatorTool

    class DummyVar:
      def __init__(self, value=False):
        self._val = value
      def get(self):
        return self._val
      def set(self, val):
        self._val = val

    class DummyWidget:
      def __init__(self):
        self.state = "normal"
      def configure(self, **kwargs):
        if "state" in kwargs:
          self.state = kwargs["state"]

    tool = object.__new__(FileMigrationEstimatorTool)
    with mock.patch("ui.files_ui.ctk.BooleanVar", side_effect=lambda value=False: DummyVar(value)), \
         mock.patch("ui.files_ui.ctk.IntVar", side_effect=lambda value=0: DummyVar(value)), \
         mock.patch("ui.files_ui.MigrationEstimatorTool.setup_variables"):
      tool.setup_variables()

    self.assertTrue(tool.shallow_scan.get())

    tool.cb_recycle_bin = DummyWidget()
    tool.cb_file_versions = DummyWidget()
    tool.cb_encrypted_files = DummyWidget()
    tool.cb_depth_report = DummyWidget()

    # Pre-set vars to True to confirm on_shallow_scan_toggle resets them to False and disables widgets
    tool.include_recycle_bin_contents.set(True)
    tool.include_file_versions.set(True)
    tool.scan_encrypted_files.set(True)
    tool.generate_folder_amr_map.set(True)

    shallow_ui_helpers.on_shallow_scan_toggle(tool)

    for var in (
        tool.include_recycle_bin_contents,
        tool.scan_encrypted_files,
        tool.generate_folder_amr_map,
    ):
      self.assertFalse(var.get())

    for widget in (
        tool.cb_recycle_bin,
        tool.cb_encrypted_files,
        tool.cb_depth_report,
    ):
      self.assertEqual(widget.state, "disabled")

    self.assertTrue(tool.include_file_versions.get())
    self.assertEqual(tool.cb_file_versions.state, "normal")

  def test_shallow_scan_site_report_csv_upload_with_failed_dl_count(self):
    """Verify Shallow Scan site_report.csv with 'Failed DL Count' column validates and parses failedDlCount."""
    import os
    import tempfile

    csv_content = (
        "Site URL/Name,Subsite Count,DL Count,Failed DL Count,List Count,Folder Count,File Count,"
        "Shortcut Count,Folder Count > Depth Limit 100,File Count > Depth Limit 100,"
        "Entities with > 500k item count,Corpus Size,Suggested Batch\n"
        "https://smh3v-my.sharepoint.com/personal/bugbash5_smh3v_onmicrosoft_com,0,3,1,4,2,99997,N/A,N/A,N/A,0,73.24 MB,Batch 1\n"
        "https://smh3v.sharepoint.com/sites/marketing,1,5,2,6,200,17540,N/A,N/A,N/A,0,540.93 GB,Batch 2\n"
    )
    with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False, encoding="utf-8") as tmp:
      tmp.write(csv_content)
      tmp_path = tmp.name

    try:
      tool = self._make_dummy_tool(tmp_path, shallow_toggle=True)
      config = build_config(user_source="csv", csv_path=tmp_path)

      with mock.patch("ui.files_ui.messagebox.showerror") as mock_err:
        tool._validate_csv()
        mock_err.assert_not_called()

      metrics = tool._try_get_metrics_from_csv_report(config)
      self.assertIsNotNone(metrics)
      self.assertTrue(metrics["isShallowScan"])
      self.assertEqual(metrics["failedDlCount"], 3)

      s1 = metrics["siteMetrics"]["https://smh3v-my.sharepoint.com/personal/bugbash5_smh3v_onmicrosoft_com"]
      self.assertEqual(s1["dlCount"], 3)
      self.assertEqual(s1["failedDlCount"], 1)

      s2 = metrics["siteMetrics"]["https://smh3v.sharepoint.com/sites/marketing"]
      self.assertEqual(s2["dlCount"], 5)
      self.assertEqual(s2["failedDlCount"], 2)
    finally:
      if os.path.exists(tmp_path):
        os.remove(tmp_path)

  def test_deep_scan_site_report_csv_with_toggle_on_keeps_deep_values(self):
    """Verify a Deep Scan site_report.csv uploaded with the toggle ON keeps real Shortcut/Depth values."""
    import os
    import tempfile

    csv_content = (
        "Site URL/Name,Subsite Count,DL Count,List Count,Folder Count,File Count,"
        "Shortcut Count,Folder Count > Depth Limit 100,File Count > Depth Limit 100,"
        "Entities with > 500k item count,Corpus Size,Suggested Batch\n"
        "https://smh3v.sharepoint.com/sites/marketing,1,5,6,200,17540,7,3,4,1,540.93 GB,Batch 1\n"
    )
    with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False, encoding="utf-8") as tmp:
      tmp.write(csv_content)
      tmp_path = tmp.name

    try:
      tool = self._make_dummy_tool(tmp_path, shallow_toggle=True)
      config = build_config(user_source="csv", csv_path=tmp_path)

      metrics = tool._try_get_metrics_from_csv_report(config)
      self.assertIsNotNone(metrics)
      self.assertFalse(metrics["isShallowScan"])
      self.assertTrue(tool.val_shallow_scan)
      self.assertEqual(metrics["shortcutCount"], 7)
      self.assertEqual(metrics["folderCountExceedingDepthLimit"], 3)
      self.assertEqual(metrics["fileCountExceedingDepthLimit"], 4)
    finally:
      if os.path.exists(tmp_path):
        os.remove(tmp_path)


class ShallowDeepScanRecommendedTest(unittest.TestCase):
  """Verifies >500k-item sites are planned normally and flagged for DeepScanRecommended.csv."""

  def _make_tool(self, shallow_toggle: bool = True):
    import pandas as pd

    tool = mock.Mock()
    tool.val_shallow_scan = shallow_toggle
    tool.calculate_migration_batches.side_effect = (
        lambda df, _lm: (df.assign(**{"Suggested Batch": "Batch 1"}), [], 0.0, [])
    )
    return tool, pd

  def test_large_resource_sites_are_planned_and_flagged(self):
    """A site with a >500k entity is planned like any other site and flagged for Deep Scan."""
    from ui.files_shallow import shallow_ui_helpers

    tool, pd = self._make_tool()
    df = pd.DataFrame([
        {"Site Id": "large", "File Count": 600000, "Entities with > 500k item count": 2},
        {"Site Id": "mid", "File Count": 300000, "Entities with > 500k item count": 0},
        {"Site Id": "small", "File Count": 100, "Entities with > 500k item count": 0},
    ])

    df_final, _, _, _ = shallow_ui_helpers.calculate_shallow_scan_batches(tool, df, {})

    batches = dict(zip(df_final["Site Id"], df_final["Suggested Batch"]))
    self.assertEqual(batches, {"large": "Batch 1", "mid": "Batch 1", "small": "Batch 1"})
    planned_df = tool.calculate_migration_batches.call_args[0][0]
    self.assertEqual(sorted(planned_df["Site Id"]), ["large", "mid", "small"])
    tool.log_msg.assert_called_once()

    mask = shallow_ui_helpers.get_deep_scan_recommended_mask(tool, df_final)
    self.assertEqual(df_final.loc[mask, "Site Id"].tolist(), ["large"])

  def test_legacy_200k_column_is_ignored(self):
    """A legacy '>200k' column does not flag a site for Deep Scan."""
    from ui.files_shallow import shallow_ui_helpers

    tool, pd = self._make_tool()
    df = pd.DataFrame([
        {"Site Id": "mid", "Entities with > 500k item count": 0,
         "Entities with > 200k item count": 3},
    ])

    df_final, _, _, _ = shallow_ui_helpers.calculate_shallow_scan_batches(tool, df, {})

    self.assertEqual(df_final["Suggested Batch"].iloc[0], "Batch 1")
    self.assertFalse(shallow_ui_helpers.get_deep_scan_recommended_mask(tool, df_final).any())

  def test_toggle_off_plans_large_resource_sites_like_deep_scan(self):
    """With the toggle OFF, >500k sites are planned, not flagged, and N/A columns are restored."""
    from ui.files_shallow import shallow_ui_helpers

    tool, pd = self._make_tool(shallow_toggle=False)
    df = pd.DataFrame([
        {"Site Id": "large", "Shortcut Count": "N/A", "Entities with > 500k item count": 2},
        {"Site Id": "small", "Shortcut Count": "N/A", "Entities with > 500k item count": 0},
    ])

    df_final, _, _, _ = shallow_ui_helpers.calculate_shallow_scan_batches(tool, df, {})

    batches = dict(zip(df_final["Site Id"], df_final["Suggested Batch"]))
    self.assertEqual(batches, {"large": "Batch 1", "small": "Batch 1"})
    planned_df = tool.calculate_migration_batches.call_args[0][0]
    self.assertEqual(sorted(planned_df["Site Id"]), ["large", "small"])
    self.assertEqual(planned_df["Shortcut Count"].tolist(), [0, 0])
    self.assertEqual(df_final["Shortcut Count"].tolist(), ["N/A", "N/A"])
    tool.log_msg.assert_not_called()
    self.assertFalse(shallow_ui_helpers.get_deep_scan_recommended_mask(tool, df_final).any())

  def test_toggle_on_keeps_real_deep_scan_values(self):
    """With the toggle ON, numeric Shortcut/Depth values from a deep report are not forced to N/A."""
    from ui.files_shallow import shallow_ui_helpers

    tool, pd = self._make_tool(shallow_toggle=True)
    df = pd.DataFrame([
        {"Site Id": "large", "Shortcut Count": 5, "Entities with > 500k item count": 1},
        {"Site Id": "small", "Shortcut Count": 7, "Entities with > 500k item count": 0},
    ])

    df_final, _, _, _ = shallow_ui_helpers.calculate_shallow_scan_batches(tool, df, {})

    shortcuts = dict(zip(df_final["Site Id"], df_final["Shortcut Count"]))
    batches = dict(zip(df_final["Site Id"], df_final["Suggested Batch"]))
    self.assertEqual(shortcuts, {"large": 5, "small": 7})
    self.assertEqual(batches, {"large": "Batch 1", "small": "Batch 1"})

  def test_mask_without_large_resource_column(self):
    """Missing '>500k' column flags no sites."""
    import pandas as pd
    from ui.files_shallow import shallow_ui_helpers

    tool = mock.Mock()
    tool.val_shallow_scan = True
    df = pd.DataFrame([{"Site Id": "a"}])
    self.assertFalse(shallow_ui_helpers.get_deep_scan_recommended_mask(tool, df).any())

  def _banner(self, shallow_toggle, df_batches, large_counts, show_eta=True,
              report_upload=True, is_shallow_scan=None):
    import pandas as pd
    from ui.files_shallow import shallow_ui_helpers

    tool = mock.Mock()
    tool.val_shallow_scan = shallow_toggle
    tool.show_eta = show_eta
    tool.skipped_actual_scan = report_upload
    data = {
        "isShallowScan": shallow_toggle if is_shallow_scan is None else is_shallow_scan,
        "tenantLevelLargeResourceCount": sum(large_counts),
        "siteMetrics": {
            f"s{i}": {"largeResourceCount": c} for i, c in enumerate(large_counts)
        },
    }
    if df_batches is not None:
      data["df"] = pd.DataFrame({"Suggested Batch": df_batches})
    return shallow_ui_helpers.get_large_resource_banner_text(tool, data)

  def test_live_shallow_scan_batch_output_unchanged(self):
    """Live Shallow Scan rows (all N/A) still get N/A columns and N/A batch shortcut counts."""
    import pandas as pd
    from ui.files_shallow import shallow_ui_helpers

    tool = mock.Mock()
    tool.val_shallow_scan = True
    batch = {"shortcut_count": 0}
    tool.calculate_migration_batches.side_effect = lambda df, _lm: (
        df.assign(**{"Suggested Batch": "Batch 1"}), [batch], 1.0, [{"batches": [batch]}]
    )
    na_row = {col: "N/A" for col in shallow_ui_helpers.SHALLOW_NA_COLS}
    df = pd.DataFrame([
        {"Site Id": "a", **na_row, "Entities with > 500k item count": 0},
        {"Site Id": "b", **na_row, "Entities with > 500k item count": 1},
    ])

    df_final, batches, total_eta, _ = shallow_ui_helpers.calculate_shallow_scan_batches(
        tool, df, {}
    )

    for col in shallow_ui_helpers.SHALLOW_NA_COLS:
      self.assertEqual(df_final[col].tolist(), ["N/A", "N/A"])
    self.assertEqual(batches[0]["shortcut_count"], "N/A")
    self.assertEqual(total_eta, 1.0)
    self.assertEqual(
        dict(zip(df_final["Site Id"], df_final["Suggested Batch"])),
        {"a": "Batch 1", "b": "Batch 1"},
    )

  def test_banner_live_shallow_scan_warns_to_split(self):
    """Live Shallow Scan with >500k entities warns that they must be split before migration."""
    text = self._banner(True, ["Batch 1", "Batch 1"], [2, 0], report_upload=False)
    self.assertEqual(
        text,
        "⚠️ 2 entities contain items >500k. Entities with >500k items must be split into"
        " smaller entities before migration.\n"
        "See DeepScanRecommended.csv in suggested_batches.",
    )

  def test_banner_singular_entity(self):
    """A single >500k entity uses singular wording."""
    text = self._banner(True, ["Batch 1"], [1], report_upload=False)
    self.assertTrue(text.startswith("⚠️ 1 entity contains items >500k."))

  def test_banner_live_shallow_scan_without_large_sites_shows_nothing(self):
    """Live Shallow Scan with no >500k entities shows no banner (original behavior)."""
    self.assertIsNone(self._banner(True, ["Batch 1"], [0], report_upload=False))

  def test_banner_live_deep_scan_shows_nothing(self):
    """Live Deep Scan shows no banner even with >500k entities (original behavior)."""
    self.assertIsNone(self._banner(False, ["Batch 1"], [2], report_upload=False))

  def test_banner_toggle_on_with_large_sites(self):
    """Toggle ON with >500k sites shows the split warning."""
    text = self._banner(True, ["Batch 1", "Batch 1"], [2, 0])
    self.assertIn("must be split into smaller entities before migration", text)

  def test_banner_toggle_on_without_large_sites(self):
    """Toggle ON with no >500k sites shows no banner."""
    self.assertIsNone(self._banner(True, ["Batch 1", "Batch 1"], [0, 0]))

  def test_banner_toggle_off_with_large_sites(self):
    """Toggle OFF (Deep Scan ETA) shows no banner even with >500k sites."""
    self.assertIsNone(self._banner(False, ["Batch 1", "Batch 2"], [2, 0]))

  def test_banner_toggle_off_without_large_sites(self):
    """Toggle OFF with no >500k sites shows no banner."""
    self.assertIsNone(self._banner(False, ["Batch 1"], [0]))

  def test_banner_toggle_on_eta_hidden(self):
    """Toggle ON with ETA hidden still warns about large sites."""
    text = self._banner(True, None, [2, 0], show_eta=False)
    self.assertIn("must be split into smaller entities before migration", text)


class ShallowFailedDlTrackingTest(ShallowScanBaseTest):
  """Tests per-site and tenant-wide failedDlCount tracking when a DL REST call fails."""

  def test_failed_dl_count_tracked_per_site_and_tenant_level(self):
    """Verify failed DL REST calls increment per-site and tenant-level failedDlCount while keeping dlCount as total discovered DLs."""
    site = self.register_site("siteA", f"{TENANT}/sites/Finance")
    d1 = self.register_library("d1", f"{TENANT}/sites/Finance/Shared%20Documents")
    d2 = self.register_library("d2", f"{TENANT}/sites/Finance/RestrictedLib")
    d3 = self.register_library("d3", f"{TENANT}/sites/Finance/SiteAssets")
    metrics = self.build_metrics([site])
    metrics["siteMetrics"][site]["dlCount"] = 3
    metrics["driveCounts"][site] = 3

    out = self.run_scan(
        metrics,
        {site: [d1, d2, d3]},
        {},
        {
            d1: {"item": 20, "files": 15, "size": 1000},
            d2: RuntimeError("403 Forbidden"),
            d3: {"item": 10, "files": 8, "size": 500},
        },
    )

    self.assertEqual(out["processed"], 3)
    self.assertEqual(out["failed"], 1)
    site_metrics = out["metrics"]["siteMetrics"][site]
    self.assertEqual(site_metrics["dlCount"], 3)
    self.assertEqual(site_metrics["failedDlCount"], 1)
    self.assertEqual(site_metrics["fileCount"], 23)
    self.assertEqual(site_metrics["folderCount"], 7)
    self.assertEqual(site_metrics["totalSize"], 1500)
    self.assertEqual(out["metrics"]["failedDlCount"], 1)


class ValidateCertificateAuthTest(unittest.TestCase):
  """Covers the pre-scan certificate auth check used by the Shallow Scan UI."""

  class _FakeSession:
    def __init__(self, responses):
      self.responses = responses
      self.requested = []

    def get(self, url, headers=None, timeout=None, allow_redirects=None):
      del headers, timeout, allow_redirects
      self.requested.append(url)
      for fragment, resp in self.responses.items():
        if fragment in url:
          return resp
      return MockResponse(404, {})

  def _make_managers(self, graph_resp, sp_resp, cert_error=None,
                     cert_exception=None):
    test = self

    class FakeTokenManager:
      def __init__(self, **kwargs):
        self.session = test._FakeSession({"sites/root": graph_resp})
        test.graph_session = self.session
        self.token_session = test._FakeSession({})
        test.graph_token_session = self.token_session

      def __enter__(self):
        return self

      def __exit__(self, *args):
        return None

      def authenticate_all(self, current_logger=None):
        return None

      def get_valid_token_slot(self, current_logger=None):
        return {"token": "graph-token", "client_id": "client-1"}

    class FakeCertTokenManager(FakeTokenManager):
      def __init__(self, **kwargs):
        self.apps = list(zip(kwargs["client_ids"], kwargs["client_secrets"]))
        self.session = test._FakeSession({"/_api/web": sp_resp})
        test.sp_session = self.session
        self.token_session = test._FakeSession({})
        test.sp_token_session = self.token_session

      def load_all_certificates(self, current_logger=None):
        return []

      def ensure_domain_authenticated(self, domain, current_logger=None):
        if cert_exception:
          raise cert_exception
        if cert_error:
          raise ConnectionError(cert_error)

      def get_valid_token_slot(self, domain, current_logger=None):
        return {"token": "sp-token", "client_id": "client-1", "domain": domain}

    return FakeTokenManager, FakeCertTokenManager

  def _run(self, graph_resp, sp_resp, cert_error=None, cert_exception=None):
    from ui.files_shallow import shallow_ui_helpers

    token_cls, cert_cls = self._make_managers(
        graph_resp, sp_resp, cert_error, cert_exception
    )
    config = mock.Mock(
        tenant_id="aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
        client_ids=["11111111-2222-3333-4444-555555555555"],
        client_secrets=["secret-1"],
        retries=1,
        backoff=1,
    )
    with mock.patch.object(shallow_ui_helpers, "TokenManager", token_cls), \
         mock.patch.object(shallow_ui_helpers, "CertTokenManager", cert_cls):
      return shallow_ui_helpers.validate_certificate_auth(config)

  def test_success_returns_domain(self):
    ok, detail = self._run(
        MockResponse(200, {"webUrl": "https://contoso.sharepoint.com"}),
        MockResponse(200, {"Title": "Root"}),
    )
    self.assertTrue(ok)
    self.assertEqual(detail, "contoso.sharepoint.com")
    self.assertEqual(
        self.sp_session.requested,
        ["https://contoso.sharepoint.com/_api/web?$select=Title"],
    )

  def test_preflight_retry_policy_covers_both_sessions_of_each_manager(self):
    from ui.files_shallow import shallow_ui_helpers

    with mock.patch.object(
        shallow_ui_helpers, "_apply_preflight_retry_policy"
    ) as apply_policy:
      ok, _ = self._run(
          MockResponse(200, {"webUrl": "https://contoso.sharepoint.com"}),
          MockResponse(200, {"Title": "Root"}),
      )

    self.assertTrue(ok)
    self.assertEqual(
        apply_policy.call_args_list,
        [
            mock.call(self.graph_session),
            mock.call(self.graph_token_session),
            mock.call(self.sp_session),
            mock.call(self.sp_token_session),
        ],
    )

  def test_certificate_token_failure_is_reported(self):
    ok, detail = self._run(
        MockResponse(200, {"webUrl": "https://contoso.sharepoint.com"}),
        MockResponse(200, {"Title": "Root"}),
        cert_error="AADSTS700027: certificate not registered",
    )
    self.assertFalse(ok)
    self.assertIn("AADSTS700027", detail)

  def test_sharepoint_rest_rejection_is_reported(self):
    ok, detail = self._run(
        MockResponse(200, {"webUrl": "https://contoso.sharepoint.com"}),
        MockResponse(401, {}, text="Unsupported app only token."),
    )
    self.assertFalse(ok)
    self.assertIn("HTTP 401", detail)

  def test_unresolvable_domain_fails_before_certificate_step(self):
    ok, detail = self._run(
        MockResponse(403, {}, text="Forbidden"),
        MockResponse(200, {"Title": "Root"}),
    )
    self.assertFalse(ok)
    self.assertIn("HTTP 403", detail)
    self.assertFalse(hasattr(self, "sp_session"))

  _GRAPH_THROTTLE_BODY = {
      "error": {
          "code": "activityLimitReached",
          "message": "The request has been throttled",
          "innerError": {
              "code": "throttledRequest",
              "innerError": {"code": "forbiddenQuota"},
          },
      }
  }

  def test_graph_throttling_fails_fast_with_retry_after(self):
    from ui.files_shallow import shallow_ui_helpers

    with self.assertRaises(shallow_ui_helpers.ThrottledError) as ctx:
      self._run(
          MockResponse(
              429,
              self._GRAPH_THROTTLE_BODY,
              headers={"Retry-After": "300", "request-id": "req-123"},
          ),
          MockResponse(200, {"Title": "Root"}),
      )
    err = ctx.exception
    self.assertEqual(err.status_code, 429)
    self.assertEqual(err.retry_after_seconds, 300)
    self.assertEqual(
        err.summary,
        "Microsoft is throttling this app (HTTP 429). Retry after 300 s.",
    )
    self.assertIn("looking up the SharePoint address", err.log_message)
    self.assertIn(
        "activityLimitReached > throttledRequest > forbiddenQuota",
        err.log_message,
    )
    self.assertIn("request-id: req-123", err.log_message)
    self.assertNotIn("certificate", err.dialog_message.lower())
    self.assertEqual(err.dialog_title, "Microsoft Is Throttling This App")
    # Throttled before the certificate step, so SharePoint is never called.
    self.assertFalse(hasattr(self, "sp_session"))

  def test_sharepoint_503_is_reported_as_throttling(self):
    from ui.files_shallow import shallow_ui_helpers

    with self.assertRaises(shallow_ui_helpers.ThrottledError) as ctx:
      self._run(
          MockResponse(200, {"webUrl": "https://contoso.sharepoint.com"}),
          MockResponse(503, {}, text="Server Too Busy",
                       headers={"Retry-After": "120"}),
      )
    self.assertEqual(ctx.exception.status_code, 503)
    self.assertEqual(ctx.exception.retry_after_seconds, 120)
    self.assertIn("calling the SharePoint REST API", ctx.exception.log_message)
    self.assertEqual(
        ctx.exception.summary,
        "Microsoft is throttling this app or the service is busy (HTTP 503)."
        " Retry after 120 s.",
    )
    self.assertEqual(
        ctx.exception.dialog_title, "Microsoft Service Busy or Throttling"
    )
    self.assertIn("busy or briefly unavailable", ctx.exception.dialog_message)

  def test_throttled_certificate_token_request_is_detected_via_cause(self):
    import requests
    from ui.files_shallow import shallow_ui_helpers

    http_error = requests.HTTPError(
        response=MockResponse(
            429,
            {"error": "temporarily_unavailable", "error_codes": [50196]},
            headers={"Retry-After": "60"},
        )
    )
    wrapped = ConnectionError("Microsoft throttled the certificate token request")
    wrapped.__cause__ = http_error

    with self.assertRaises(shallow_ui_helpers.ThrottledError) as ctx:
      self._run(
          MockResponse(200, {"webUrl": "https://contoso.sharepoint.com"}),
          MockResponse(200, {"Title": "Root"}),
          cert_exception=wrapped,
      )
    self.assertEqual(ctx.exception.retry_after_seconds, 60)
    self.assertIn("certificate-based SharePoint token", ctx.exception.log_message)
    self.assertIn("temporarily_unavailable > AADSTS50196", ctx.exception.log_message)

  def test_throttling_without_retry_after_suggests_a_few_minutes(self):
    from ui.files_shallow import shallow_ui_helpers

    with self.assertRaises(shallow_ui_helpers.ThrottledError) as ctx:
      self._run(
          MockResponse(429, {}),
          MockResponse(200, {"Title": "Root"}),
      )
    self.assertIsNone(ctx.exception.retry_after_seconds)
    self.assertEqual(
        ctx.exception.summary,
        "Microsoft is throttling this app (HTTP 429). Retry in a few minutes.",
    )

  def test_non_throttling_cause_is_still_a_normal_failure(self):
    import requests

    http_error = requests.HTTPError(response=MockResponse(401, {}))
    wrapped = ConnectionError("AADSTS700027: certificate not registered")
    wrapped.__cause__ = http_error

    ok, detail = self._run(
        MockResponse(200, {"webUrl": "https://contoso.sharepoint.com"}),
        MockResponse(200, {"Title": "Root"}),
        cert_exception=wrapped,
    )
    self.assertFalse(ok)
    self.assertIn("AADSTS700027", detail)

  def test_retry_after_http_date_is_parsed(self):
    import datetime
    import email.utils
    from ui.files_shallow import shallow_ui_helpers

    future = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(
        seconds=120
    )
    seconds = shallow_ui_helpers._parse_retry_after(
        email.utils.format_datetime(future, usegmt=True)
    )
    self.assertTrue(115 <= seconds <= 120, seconds)
    self.assertIsNone(shallow_ui_helpers._parse_retry_after("not-a-date"))

  def test_preflight_retry_policy_does_not_wait_out_throttling(self):
    import requests
    from ui.files_shallow import shallow_ui_helpers

    session = requests.Session()
    shallow_ui_helpers._apply_preflight_retry_policy(session)
    retry = session.get_adapter("https://graph.microsoft.com").max_retries
    self.assertFalse(retry.is_retry("GET", 429, has_retry_after=True))
    self.assertFalse(retry.is_retry("GET", 503, has_retry_after=True))
    self.assertTrue(retry.is_retry("GET", 500, has_retry_after=False))
    self.assertEqual(retry.total, shallow_ui_helpers.PREFLIGHT_MAX_RETRIES)
    session.close()

  def test_missing_or_mismatched_credentials_fail_fast_without_blocking(self):
    from ui.files_shallow import shallow_ui_helpers
    from util.auth_manager import TokenManager
    from util.files_shallow.cert_token_manager import CertTokenManager

    invalid_configs = [
        mock.Mock(tenant_id="", client_ids=[], client_secrets=[], retries=1, backoff=1),
        mock.Mock(tenant_id="tenant", client_ids=[], client_secrets=["sec"], retries=1, backoff=1),
        mock.Mock(tenant_id="tenant", client_ids=["cid"], client_secrets=[], retries=1, backoff=1),
        mock.Mock(tenant_id="", client_ids=["cid"], client_secrets=["sec"], retries=1, backoff=1),
        mock.Mock(tenant_id="tenant", client_ids=["c1", "c2"], client_secrets=["s1"], retries=1, backoff=1),
    ]
    for cfg in invalid_configs:
      ok, detail = shallow_ui_helpers.validate_certificate_auth(cfg)
      self.assertFalse(ok)
      self.assertTrue(detail)

      with mock.patch.object(shallow_ui_helpers.messagebox, "showerror") as mock_err:
        proceed = shallow_ui_helpers.ensure_certificates_and_prompt(
            mock.Mock(), cfg, mock.Mock()
        )
        self.assertFalse(proceed)
        mock_err.assert_called_once()

    # TokenManager keeps its original no-op sign-in for blank credentials (the
    # Exchange ETA-only path relies on it) but never deadlocks on checkout, and
    # UrlInvoker turns that into a logged error instead of UnboundLocalError.
    from util.connectors import UrlInvoker

    with TokenManager("", [], [], concurrency=1, retries=1, backoff=1) as tm:
      tm.authenticate_all()  # No apps: no network call and no exception.
      with self.assertRaises(RuntimeError):
        tm.get_valid_token_slot()
      logged = []
      responses = UrlInvoker(tm, 1, 1, 0, 0).invoke(
          "https://graph.microsoft.com/v1.0", [], logged.append, context="test"
      )
      self.assertEqual(responses, [])
      self.assertTrue(any("No authenticated token slots" in line for line in logged), logged)

    with CertTokenManager("", [], [], concurrency=1, retries=1, backoff=1) as ctm:
      with self.assertRaises(ValueError):
        ctm.ensure_domain_authenticated("contoso.sharepoint.com")


if __name__ == "__main__":
  unittest.main()


