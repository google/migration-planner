from collections import Counter
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import timedelta
import functools
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple
from dataclasses import dataclass
from enum import Enum

import requests

from estimators.estimator import Estimator
from util.connectors import UrlInvoker
from util.utils import ScanConfig, Bucket, FileSizeDistribution, LargeResource, create_batches, create_request_to_response_map, get_batch_responses_map, get_relative_url, process_pagination_responses
from util.enums import FailureType, ResourceType
from util.thread_safe_ds import ThreadSafeMap, ThreadSafeSortedSet, AtomicInt
from util import file_encryption_detector
from util import security_validators
from util.creator_counts import creator_key, creator_report, creator_counts_enabled, is_terminal_page, resolve_creator_emails
from util.constants import ENCRYPTED_FILE_ETA_MULTIPLIER

import traceback
import json

GRAPH_BASE_URL = "https://graph.microsoft.com/v1.0"
GRAPH_BETA_URL = "https://graph.microsoft.com/beta"
MAX_PROBE_BYTES = 10240  # Hard 10 KB cap for in-memory RMS/MIP header inspection
PROBE_CHUNK_SIZE = 4096

class FolderNode:
    __slots__ = (
        'id', 'parent_id', 'drive_id', 'name', 'web_url',
        'direct_file_count', 'direct_file_size', 'direct_shortcut_count',
        'sub_tree_count', 'max_depth'
    )
    def __init__(
        self,
        id: str,
        parent_id: Optional[str] = None,
        drive_id: str = "",
        name: str = "",
        web_url: str = ""
    ):
        self.id = id
        self.parent_id = parent_id
        self.drive_id = drive_id
        self.name = name
        self.web_url = web_url
        self.direct_file_count = 0
        self.direct_file_size = 0
        self.direct_shortcut_count = 0
        self.sub_tree_count = 0
        self.max_depth = 0

class FileEstimator(Estimator):
    def __init__(self,
        config: ScanConfig, 
        url_invoker: UrlInvoker, 
        logger: Optional[Callable[[str], None]] = None, 
        stop_event: Optional[threading.Event] = None,
        progress_update_callback: Optional[Callable[[int], None]] = None
    ):
        super().__init__()
        self.config = config
        self.url_invoker = url_invoker
        self.logger = logger
        self.stop_event = stop_event
        self.executor = ThreadPoolExecutor(max_workers=self.config.concurrency)
        self.tree_executor = ThreadPoolExecutor(max_workers=self.config.concurrency)
        self.progress_update_callback = progress_update_callback
        self.condition = threading.Condition()
        self.encryption_metrics_lock = threading.Lock()
        self._range_ignored_logged = False

    def get_resource_type(self) -> str:
        return "FILES"

    def get_migration_type(self) -> str:
        return "SHAREPOINT_ONLINE"

    def is_hard_stop_requested(self):
        if self.stop_event is None:
            return False
        
        return self.stop_event.is_set()

    def calculate_resource_count(self, data: Dict[str, Any], failures: List[Dict[str, str]]) -> Dict[str, int]:
        raise NotImplementedError("calculate_resource_count is not required for SharePointEstimator")

    def calculate_migration_eta(self, data: Dict[str, Any]) -> float:
        """Calculates duration in HOURS based on batching throughput constraints."""
        items = data.get("items", {})
        batch_corpus_size = sum(item["size"] for item in items)
        batch_resource_count = sum(item["files"] for item in items)

        encrypted_corpus_size = sum(item.get("encrypted_size", 0.0) for item in items)
        encrypted_resource_count = sum(item.get("encrypted_files", 0) for item in items)

        unencrypted_corpus_size = batch_corpus_size - encrypted_corpus_size
        unencrypted_resource_count = batch_resource_count - encrypted_resource_count

        # Unencrypted calculation
        average_unencrypted_file_size = unencrypted_corpus_size / unencrypted_resource_count if unencrypted_resource_count > 0 else 0
        max_qps_from_unencrypted_file_size = data.get("FILES_GLOBAL_CORPUS_SIZE_LIMIT") / average_unencrypted_file_size if average_unencrypted_file_size > 0 else data.get("FILES_GLOBAL_CORPUS_SIZE_LIMIT")
        max_qps_from_license_counts = data.get("FILES_GLOBAL_COUNT_LIMIT")
        
        qps_unencrypted = min(max_qps_from_license_counts, max_qps_from_unencrypted_file_size)
        time_unencrypted = unencrypted_resource_count / qps_unencrypted if qps_unencrypted > 0 else 0

        # Encrypted calculation
        average_encrypted_file_size = encrypted_corpus_size / encrypted_resource_count if encrypted_resource_count > 0 else 0
        
        encrypted_corpus_limit = data.get("FILES_GLOBAL_CORPUS_SIZE_LIMIT") * ENCRYPTED_FILE_ETA_MULTIPLIER
        encrypted_count_limit = data.get("FILES_GLOBAL_COUNT_LIMIT") * ENCRYPTED_FILE_ETA_MULTIPLIER
        
        max_qps_from_encrypted_file_size = encrypted_corpus_limit / average_encrypted_file_size if average_encrypted_file_size > 0 else encrypted_corpus_limit
        
        qps_encrypted = min(encrypted_count_limit, max_qps_from_encrypted_file_size)
        time_encrypted = encrypted_resource_count / qps_encrypted if qps_encrypted > 0 else 0

        time_in_seconds = time_unencrypted + time_encrypted
        return time_in_seconds / 3600

    def calculate_resource_metrics(
        self, 
        data: Dict[str, Any], 
        failures: List[Dict[str, str]]
    ) -> Dict[str, Any]:
        try:
            if failures is None:
                failures = []
            
            if self.logger is None:
                self.logger = lambda x: None
            self.global_folder_count = 0
            self.global_file_count = 0
            self.global_shortcut_count = 0
            self.global_max_depth = 0
            self.global_folder_exceeding_depth_limit = 0
            self.global_file_exceeding_depth_limit = 0
            self.global_skipped_folders_count = 0
            
            self.drive_id_to_version_size = {}
            self.drive_id_to_version_count = {}
            self.drive_id_to_encrypted_file_size = {}
            self.drive_id_to_encrypted_file_count = {}
            
            drives = []
            subsite_to_drives = {}          # used to calculate effective max Depth
            subsite_to_top_level_site = {}
            metrics = { 
                "driveMetrics": {},
                "siteMetrics": {},
                "personalSiteCount": 0,
                "teamSiteCount": 0,
                "maxEffectiveDepth": 0,
                "maxFolderDepth": 0,        # only includes depth from folders in drives
                "maxSubsiteDepth": 0,       # only includes depth of subsites
                "subsiteCount": 0,
                "shortcutCount": 0,
                "folderCount": 0,
                "fileCount": 0,
                "folderCountExceedingDepthLimit": 0,
                "fileCountExceedingDepthLimit": 0,
                "listCount": 0,
                "licenseMetrics": {},
                "driveCounts": {
                    "documentLibrary": 0,
                    "personal": 0,
                    "business": 0,
                },
                "personalSiteDLCount": 0,
                "teamSiteDLCount": 0,
                "tenantLevelFileSizeDistribution": {
                    "buckets": []
                },
                "tenantLevelLargeResources": [],
                "tenantLevelLargeResourceCount": 0
            }

            t_site_discovery_start = time.time()
            if "drives" in data and len(data["drives"]) > 0:
                drives = data["drives"]
            else:
                self._discover_sites(
                    data,
                    metrics,
                    drives,
                    subsite_to_drives,
                    subsite_to_top_level_site,
                    failures,
                )
            t_site_discovery_end = time.time()
            site_discovery_duration = t_site_discovery_end - t_site_discovery_start
            self.logger(
                f"[Phase 1: Site Discovery] Completed in {site_discovery_duration:.2f}s"
                f" ({timedelta(seconds=int(round(site_discovery_duration)))})"
            )

            # get adjacency lists and parent references for each drive
            t_drive_discovery_start = time.time()
            drive_discovery_progress_metrics = ThreadSafeMap()
            drive_discovery_progress_metrics.update("folderCount", 0)
            drive_discovery_progress_metrics.update("fileCount", 0)
            drive_discovery_progress_metrics.update("shortcutCount", 0)
            drive_discovery_progress_metrics.update("versionCount", 0)

            global_drive_id_to_total_size = {}
            self.drive_id_to_amr_folders = {}

            self.progress_update_callback("drive_discovery", status="Fetching...", count=0)

            # Calculate metrics for all drives
            drive_metrics = {}
            
            batch_size = max(1, self.config.concurrency // 10)
            total_drives = len(drives)
            processed = 0
            failed = 0
            success = 0
            total_resource_count = 0

            cumulative_completed_drives = AtomicInt(0)

            collect_creators = creator_counts_enabled(self.config, data)
            creator_totals = Counter() if collect_creators else None
            creator_metadata = {} if collect_creators else None
            counted_drives = set()
            completed_creator_drives = set()
            idx = 0
            self.progress_update_callback("phase_status", source="drive_parsing", status="running")
            while idx < total_drives:
                batch = drives[idx: idx + batch_size]
                idx += batch_size
                batch_drive_ids = [drive["id"] for drive in batch]
                batch_parent_refs = {}
                # Delta callbacks run on this thread, not the request workers.
                batch_creators = (
                    {drive_id: Counter() for drive_id in batch_drive_ids
                     if drive_id not in counted_drives}
                    if collect_creators else None
                )
                batch_completed = set() if collect_creators else None
                try:
                    batch_adj_list, batch_parent_refs, batch_folder_nodes, batch_total_size, batch_buckets = self._create_in_memory_tree(
                        batch_drive_ids, 
                        drive_discovery_progress_metrics, 
                        failures,
                        cumulative_completed_drives,
                        total_drives,
                        creator_counts_by_drive=batch_creators,
                        creator_completed_drives=batch_completed,
                        creator_metadata=creator_metadata,
                    )
                    global_drive_id_to_total_size.update(batch_total_size)

                    batch_metrics = self._calculate_drive_metrics(batch_drive_ids, batch_adj_list, batch_parent_refs, batch_folder_nodes, batch_buckets, failures)

                    if self.config.generate_folder_amr_map:
                        for dl_id, dl_metric in batch_metrics.items():
                            dl_items = dl_metric.get("fileCount", 0) + dl_metric.get("folderCount", 0) + dl_metric.get("shortcutCount", 0)
                            if dl_items > self.config.large_resource_count_limit:
                                amr_folders = []
                                self._traverse_folders_for_amr(dl_id, batch_adj_list.get(dl_id, {}), batch_folder_nodes.get(dl_id, {}), amr_folders)
                                self.drive_id_to_amr_folders[dl_id] = amr_folders
                    drive_metrics.update(batch_metrics)
                    if batch_creators is not None and batch_folder_nodes:
                        # Commit each observed drive only once across discovery batches.
                        for drive_id, counts in batch_creators.items():
                            creator_totals.update(counts)
                            counted_drives.add(drive_id)
                            if drive_id in batch_completed:
                                completed_creator_drives.add(drive_id)
                    processed += len(batch)
                    success += len(batch)

                    for d_id, d_metric in batch_metrics.items():
                        self.global_folder_count += d_metric.get("folderCount", 0)
                        self.global_file_count += d_metric.get("fileCount", 0)
                        self.global_shortcut_count += d_metric.get("shortcutCount", 0)
                        self.global_max_depth = max(self.global_max_depth, d_metric.get("maxEffectiveDepth", 0))
                        self.global_folder_exceeding_depth_limit += d_metric.get("folderCountExceedingDepthLimit", 0)
                        self.global_file_exceeding_depth_limit += d_metric.get("fileCountExceedingDepthLimit", 0)

                    self.progress_update_callback(
                        "scan_progress",
                        source="drive_parsing",
                        progress=processed / total_drives if total_drives > 0 else 0,
                        cumulative=self.global_file_count + self.global_folder_count,
                        folderCount=self.global_folder_count,
                        fileCount=self.global_file_count,
                        maxDepth=self.global_max_depth,
                        folderCountExceedingDepthLimit=self.global_folder_exceeding_depth_limit,
                        fileCountExceedingDepthLimit=self.global_file_exceeding_depth_limit,
                        skippedFolderCount=self.global_skipped_folders_count,
                        processed=processed,
                        failed=failed,
                        success=success,
                        entity_type="Drives"
                    )
                    time.sleep(0.2)
                except Exception as e:
                    failed += len(batch)
                    processed += len(batch)
                    prog = processed / total_drives if total_drives > 0 else 0
                    for drive in batch:
                        total_resource_count += len(batch_parent_refs.get(drive["id"], {})) + 1
                        
                    self.progress_update_callback(
                        "scan_progress",
                        source="drive_parsing",
                        progress=prog,
                        cumulative=total_resource_count,
                        folderCount=self.global_folder_count,
                        fileCount=self.global_file_count,
                        maxDepth=self.global_max_depth,
                        folderCountExceedingDepthLimit=self.global_folder_exceeding_depth_limit,
                        fileCountExceedingDepthLimit=self.global_file_exceeding_depth_limit,
                        processed=processed,
                        failed=failed,
                        success=success,
                        entity_type="Drives"
                    )
                    self._log_and_fail(e, "_calculate_drive_metrics", failures)

            self.progress_update_callback("drive_discovery", status="Done", count=len(drives), **drive_discovery_progress_metrics.get_all())

            time.sleep(5)
            self.progress_update_callback("phase_status", source="drive_parsing", status="complete")

            self.progress_update_callback("phase_status", source="plan_generation", status="running")
            metrics["driveMetrics"] = drive_metrics
            self._update_tenant_metrics_from_drive_metrics(metrics, subsite_to_drives, subsite_to_top_level_site, global_drive_id_to_total_size)
            
            # Filter out subsites (siteLevel > 0) to only keep root site collections
            metrics["siteMetrics"] = {
                site_id: s_data 
                for site_id, s_data in metrics["siteMetrics"].items() 
                if s_data.get("siteLevel", 0) == 0
            }
            
            # Generate AMR map if enabled
            if self.config.generate_folder_amr_map:
                self.progress_update_callback("phase_status", source="amr_map_generation", status="running")
                metrics["folderAmrBatchSplit"] = self._generate_amr_map(
                    metrics, 
                    subsite_to_drives, 
                    subsite_to_top_level_site
                )
                self.progress_update_callback("phase_status", source="amr_map_generation", status="complete")

            t_drive_discovery_end = time.time()
            drive_discovery_duration = t_drive_discovery_end - t_drive_discovery_start
            self.logger(
                f"[Phase 2: Drive Discovery] Completed in {drive_discovery_duration:.2f}s"
                f" ({timedelta(seconds=int(round(drive_discovery_duration)))})"
            )

            metrics["phase_runtimes"] = {
                "site_discovery_seconds": site_discovery_duration,
                "drive_discovery_seconds": drive_discovery_duration,
            }

            self.progress_update_callback("phase_status", source="plan_generation", status="complete")

            metrics["siteClassification"] = {siteId: "personal" if self._is_subsite_personal(siteId) else "teams" for siteId in metrics["siteMetrics"].keys()}
            if creator_totals is not None:
                expected_drives = {drive["id"] for drive in drives}
                emails = resolve_creator_emails(
                    creator_totals, self._fetch_creator_directory_page,
                    self.is_hard_stop_requested, self.logger, creator_metadata,
                )
                metrics["creatorCountReport"] = creator_report(
                    creator_totals, len(expected_drives),
                    len(completed_creator_drives),
                    bool(failures or failed or self.is_hard_stop_requested()
                         or expected_drives != completed_creator_drives),
                    emails, creator_metadata,
                )
            return metrics
            
        except Exception as e:
            if self.logger:
                self.logger(f"Error in calculate_resource_metrics: {e}")
            failures.append({
                "type": FailureType.UNKNOWN_ERROR.name,
                "statusCode": 500,
                "message": f"Exception in calculate_resource_metrics: {str(e)}"
            })
            return {}
    

    def _configure_executor_from_license_counts(self, license_metrics: Dict[str, Any]):
        total_license_count = license_metrics.get("totalAllotedUnits", {}).get("User", 0) 
        total_license_count += license_metrics.get("totalAllotedUnits", {}).get("Company", 0)

        # Source: https://learn.microsoft.com/en-us/sharepoint/dev/general-development/how-to-avoid-getting-throttled-or-blocked-in-sharepoint-online
        # TODO Need to optimize this
        if self.executor:
            self.executor.shutdown(wait=False)
        if total_license_count <= 1000:
            self.executor = ThreadPoolExecutor(max_workers=2)
        elif total_license_count <= 5000:
            self.executor = ThreadPoolExecutor(max_workers=3)
        elif total_license_count <= 15000:
            self.executor = ThreadPoolExecutor(max_workers=4)
        else:
            self.executor = ThreadPoolExecutor(max_workers=5)
        
    def _is_subsite_personal(self, site_id: str) -> bool:
        return self.site_to_metadata.get(site_id, {}).get("isPersonalSite", False)

    def _discover_sites(
        self,
        data: Dict[str, Any],
        metrics: Dict[str, Any],
        drives: List[Dict[str, Any]],
        subsite_to_drives: Dict[str, List[Any]],
        subsite_to_top_level_site: Dict[str, str],
        failures: List[Dict[str, str]],
    ) -> None:
        """Runs Phase 1 Site Discovery (licenses, sites, subsites, lists, drives)."""
        self.site_to_metadata = {}
        site_discovery_progress_metrics = {
            "siteCount": 0,
            "personalSiteCount": 0,
            "teamSiteCount": 0,
            "listCount": 0,
            "licenseCount": 0,
            "driveCount": 0,
        }

        self.progress_update_callback("site_discovery", status="Fetching...", count=0)
        metrics["licenseMetrics"] = self._get_license_metrics(site_discovery_progress_metrics, failures)

        self._configure_executor_from_license_counts(metrics["licenseMetrics"])

        has_emails = "emailIds" in data and len(data["emailIds"]) > 0
        has_urls = "siteUrls" in data and len(data["siteUrls"]) > 0

        if not has_emails and not has_urls:
            top_level_sites = self._get_top_level_sites(metrics, site_discovery_progress_metrics, failures)
        else:
            top_level_sites = []
            
            if has_emails:
                mail_to_top_level_site = self._get_sites_for_users(data["emailIds"], site_discovery_progress_metrics)
                for mail, site_id in mail_to_top_level_site.items():
                    top_level_sites.append(site_id)
                    self.site_to_metadata[site_id] = {"isPersonalSite": True}
                    metrics["personalSiteCount"] += 1
                
                site_id_to_mail = {site_id: mail for mail, site_id in mail_to_top_level_site.items()}
                metrics["siteIdToMail"] = site_id_to_mail

            if has_urls:
                url_to_site_id = self._get_sites_from_urls(data["siteUrls"], site_discovery_progress_metrics, failures)
                for url, site_id in url_to_site_id.items():
                    top_level_sites.append(site_id)
                    self.site_to_metadata[site_id] = {"isPersonalSite": False}
                    metrics["teamSiteCount"] += 1
                
                site_id_to_url = {site_id: url for url, site_id in url_to_site_id.items()}
                
            top_level_sites = list(set(top_level_sites))
            
        metrics["siteCount"] = len(top_level_sites)
        all_sites = [{"siteId": site_id, "siteLevel": 0} for site_id in top_level_sites]
        self._get_subsites_in_site(top_level_sites, all_sites, subsite_to_top_level_site, site_discovery_progress_metrics, failures, metrics, 1)
        
        if not has_emails and not has_urls:
            metrics["personalSiteCount"] = site_discovery_progress_metrics.get("personalSiteCount", 0)
            metrics["teamSiteCount"] = site_discovery_progress_metrics.get("teamSiteCount", 0)

        for site_detail in all_sites:
            metrics["siteMetrics"][site_detail["siteId"]] = {
                "siteLevel": site_detail["siteLevel"]
            }
            
        all_site_ids = [site["siteId"] for site in all_sites]
        self._append_tenant_level_metrics(all_site_ids, metrics, drives, subsite_to_drives, site_discovery_progress_metrics, failures)

        self.progress_update_callback(
            "site_discovery", 
            status="Done", 
            count=site_discovery_progress_metrics.get("siteCount", 0), 
            personalSiteCount=site_discovery_progress_metrics.get("personalSiteCount", 0),
            teamSiteCount=site_discovery_progress_metrics.get("teamSiteCount", 0),
            driveCount=site_discovery_progress_metrics.get("driveCount", 0), 
            listCount=site_discovery_progress_metrics.get("listCount", 0), 
            licenseCount=site_discovery_progress_metrics.get("licenseCount", 0),
            recycleBinItemCount=site_discovery_progress_metrics.get("recycleBinItemCount", 0)
        )

        self.logger("Site Scanning is finished!!!!")

    def _aggregate_site_structural_counts(
        self,
        metrics: Dict[str, Any],
        subsite_to_drives: Dict[str, List[Any]],
        subsite_to_top_level_site: Dict[str, str],
    ) -> None:
        """Aggregates listCount, subsiteCount, dlCount, and personal/team DL counts."""
        for site_id in list(metrics["siteMetrics"].keys()):
            top_level_site = subsite_to_top_level_site.get(site_id, site_id)
            if top_level_site in metrics["siteMetrics"]:
                metrics["siteMetrics"][top_level_site]["listCount"] = (
                    metrics["siteMetrics"][top_level_site].get("listCount", 0)
                    + self.site_to_metadata.get(site_id, {}).get("listCount", 0)
                )
                if site_id != top_level_site and self.config.include_recycle_bin_contents:
                    metrics["siteMetrics"][top_level_site]["recycleBinSize"] = (
                        metrics["siteMetrics"][top_level_site].get("recycleBinSize", 0)
                        + metrics["siteMetrics"][site_id].get("recycleBinSize", 0)
                    )
                    metrics["siteMetrics"][top_level_site]["recycleBinCount"] = (
                        metrics["siteMetrics"][top_level_site].get("recycleBinCount", 0)
                        + metrics["siteMetrics"][site_id].get("recycleBinCount", 0)
                    )

        for subsite_id, drive_ids in subsite_to_drives.items():
            metrics["maxSubsiteDepth"] = max(
                metrics["maxSubsiteDepth"],
                metrics["siteMetrics"][subsite_id]["siteLevel"],
            )
            top_level_site = subsite_to_top_level_site.get(subsite_id, subsite_id)
            if top_level_site != subsite_id:
                metrics["siteMetrics"][top_level_site]["subsiteCount"] = (
                    metrics["siteMetrics"][top_level_site].get("subsiteCount", 0) + 1
                )
                metrics["subsiteCount"] += 1

            metrics["siteMetrics"][top_level_site]["dlCount"] = (
                metrics["siteMetrics"].get(top_level_site, {}).get("dlCount", 0)
                + len(drive_ids)
            )
            if self._is_subsite_personal(subsite_id):
                metrics["personalSiteDLCount"] += len(drive_ids)
            else:
                metrics["teamSiteDLCount"] += len(drive_ids)

    def _update_tenant_metrics_from_drive_metrics(
        self,
        metrics: Dict[str, Any],
        subsite_to_drives: Dict[str, List[Any]],
        subsite_to_top_level_site: Dict[str, str],
        drive_id_to_total_size: Dict[str, int]
    ):
        self.progress_update_callback(
            "scan_progress",
            source="plan_generation",
            progress=0.33,
            extra_text="Calculating metrics...",
        )

        for drive_metric in metrics["driveMetrics"].values():
            metrics["maxFolderDepth"] = max(metrics["maxFolderDepth"], drive_metric["maxEffectiveDepth"])
            metrics["shortcutCount"] += drive_metric.get("shortcutCount", 0)
            metrics["folderCount"] += drive_metric.get("folderCount", 0)
            metrics["fileCount"] += drive_metric.get("fileCount", 0)
            metrics["folderCountExceedingDepthLimit"] += drive_metric.get("folderCountExceedingDepthLimit", 0)
            metrics["fileCountExceedingDepthLimit"] += drive_metric.get("fileCountExceedingDepthLimit", 0)
        
        self._aggregate_site_structural_counts(metrics, subsite_to_drives, subsite_to_top_level_site)

        for subsite_id, drive_ids in subsite_to_drives.items():
            top_level_site = subsite_to_top_level_site.get(subsite_id, subsite_id)
            subsite_item_count = 0          # Used to track if this subsite is a Large Resource

            for drive_id in drive_ids:
                if drive_id in metrics["driveMetrics"]:
                    drive_metric = metrics["driveMetrics"][drive_id]
                    
                    subsite_item_count += drive_metric.get("fileCount", 0) + drive_metric.get("folderCount", 0) + drive_metric.get("shortcutCount", 0)
                    
                    # Large Resources
                    metrics["siteMetrics"][top_level_site]["largeResourceCount"] = metrics["siteMetrics"].get(top_level_site, {}).get("largeResourceCount", 0) + len(drive_metric.get("largeResources", []))
                    drive_item_count = drive_metric.get("fileCount", 0) + drive_metric.get("folderCount", 0) + drive_metric.get("shortcutCount", 0)
                    if drive_item_count > self.config.large_resource_count_limit:
                        metrics["siteMetrics"][top_level_site]["largeResourceCount"] += 1    
                        metrics["tenantLevelLargeResources"].append(
                            {
                                "type": ResourceType.DL.value,
                                "id": drive_id,
                                "subTreeCount": drive_item_count,
                                "parent": subsite_id,   # Explicitly showing subsite id here as users can use it to determine site collection easily (webUrl will be displayed in final report).
                                "Limit": self.config.large_resource_count_limit
                            }
                        )
                    
                    metrics["siteMetrics"][top_level_site]["folderCount"] =  metrics["siteMetrics"].get(top_level_site, {}).get("folderCount", 0) + drive_metric.get("folderCount", 0)
                    metrics["siteMetrics"][top_level_site]["fileCount"] =  metrics["siteMetrics"].get(top_level_site, {}).get("fileCount", 0) + drive_metric.get("fileCount", 0)
                    metrics["siteMetrics"][top_level_site]["shortcutCount"] =  metrics["siteMetrics"].get(top_level_site, {}).get("shortcutCount", 0) + drive_metric.get("shortcutCount", 0)
                    metrics["siteMetrics"][top_level_site]["totalSize"] =  metrics["siteMetrics"].get(top_level_site, {}).get("totalSize", 0) + drive_id_to_total_size.get(drive_id, 0)
                    if self.config.include_file_versions:
                        metrics["siteMetrics"][top_level_site]["versionSize"] = metrics["siteMetrics"].get(top_level_site, {}).get("versionSize", 0) + self.drive_id_to_version_size.get(drive_id, 0)
                        metrics["siteMetrics"][top_level_site]["versionCount"] = metrics["siteMetrics"].get(top_level_site, {}).get("versionCount", 0) + self.drive_id_to_version_count.get(drive_id, 0)
                    if self.config.scan_encrypted_files:
                        metrics["siteMetrics"][top_level_site]["encryptedFileSize"] = metrics["siteMetrics"].get(top_level_site, {}).get("encryptedFileSize", 0) + self.drive_id_to_encrypted_file_size.get(drive_id, 0)
                        metrics["siteMetrics"][top_level_site]["encryptedFileCount"] = metrics["siteMetrics"].get(top_level_site, {}).get("encryptedFileCount", 0) + self.drive_id_to_encrypted_file_count.get(drive_id, 0)
                    metrics["siteMetrics"][top_level_site]["folderCountExceedingDepthLimit"] =  metrics["siteMetrics"].get(top_level_site, {}).get("folderCountExceedingDepthLimit", 0) + drive_metric.get("folderCountExceedingDepthLimit", 0)
                    metrics["siteMetrics"][top_level_site]["fileCountExceedingDepthLimit"] =  metrics["siteMetrics"].get(top_level_site, {}).get("fileCountExceedingDepthLimit", 0) + drive_metric.get("fileCountExceedingDepthLimit", 0)
                
            # Check if this subsite is a Large Resource
            if subsite_item_count > self.config.large_resource_count_limit and subsite_id != top_level_site:
                metrics["siteMetrics"][top_level_site]["largeResourceCount"] = metrics["siteMetrics"][top_level_site].get("largeResourceCount", 0) + 1
                metrics["tenantLevelLargeResources"].append(
                    {
                        "type": ResourceType.SUBSITE.value,
                        "id": subsite_id,
                        "subTreeCount": subsite_item_count,
                        "parent": top_level_site,
                        "Limit": self.config.large_resource_count_limit
                    }
                )            

        for site_id, metric in metrics["siteMetrics"].items():
            site_item_count = metric.get("folderCount", 0) + metric.get("fileCount", 0) + metric.get("shortcutCount", 0)
            if site_item_count > self.config.large_resource_count_limit:
                metrics["tenantLevelLargeResources"].append(
                    {
                        "type": ResourceType.SITE.value,
                        "id": site_id,
                        "subTreeCount": site_item_count,
                        "parent": "N/A (Top level site)",
                        "Limit": self.config.large_resource_count_limit
                    }
                )
                metrics["siteMetrics"][site_id]["largeResourceCount"] = metric.get("largeResourceCount", 0) + 1
                    
        for siteId in subsite_to_drives.keys():
            top_level_site = subsite_to_top_level_site.get(siteId, siteId)
            if top_level_site != siteId:
                continue

            if top_level_site in metrics["siteMetrics"]:
                metrics["siteMetrics"][top_level_site]["resourceCount"] = metrics["siteMetrics"][top_level_site].get("folderCount", 0) + metrics["siteMetrics"][top_level_site].get("fileCount", 0) + metrics["siteMetrics"][top_level_site].get("shortcutCount", 0)

        for size_range in self.config.bucket_ranges:
            metrics["tenantLevelFileSizeDistribution"]["buckets"].append({
                "sizeRange": size_range,
                "count": 0
            })
        
        self.progress_update_callback(
            "scan_progress",
            source="plan_generation",
            progress=0.66,
            extra_text="Calculating metrics...",
        )

        for tenant_bucket in metrics["tenantLevelFileSizeDistribution"]["buckets"]:
            for metric in metrics["driveMetrics"].values():
                if "fileSizeDistribution" in metric:
                    for bucket in metric["fileSizeDistribution"]["buckets"]:
                        if bucket["sizeRange"] == tenant_bucket["sizeRange"]:
                            tenant_bucket["count"] += bucket["count"]
                            break

        for drive_id, metric in metrics["driveMetrics"].items():
            for large_resource in metric["largeResources"]:
                curr_dict = large_resource
                curr_dict["parent"] = drive_id
                metrics["tenantLevelLargeResources"].append(curr_dict)
        
        metrics["tenantLevelLargeResourceCount"] = len(metrics["tenantLevelLargeResources"])
        
        self.progress_update_callback(
            "scan_progress",
            source="plan_generation",
            progress=1,
            extra_text="Calculated metrics for all drives...",
        )

    def _get_subsites_in_site(
        self,
        site_ids: List[str],
        all_sites: Dict[str, int],
        subsite_to_top_level_site: Dict[str, str],
        site_discovery_progress_metrics: Dict[str, Any],
        failures: List[Dict[str, str]],
        tenant_metrics: Dict[str, Any],
        level: int = 1
    ):
        try:
            site_url = "/sites/{siteId}/sites?$select=id,webUrl,isPersonalSite&$top=999"
            batches = create_batches(site_url, [{"siteId": site_id} for site_id in site_ids], self.config.parallel_batches, True)

            futures_map: Dict[int, Future[List[Dict[str, Any]]]] = {}
            batch_id_to_batch_map: Dict[int, List[Dict[str, Any]]] = {}
            idx = 0
            for batch in batches:
                futures_map[idx] = self.executor.submit(self.url_invoker.invoke, GRAPH_BASE_URL, batch, self.logger, self.stop_event, self.get_resource_type())
                batch_id_to_batch_map[idx] = batch
                idx += 1

            from concurrent.futures import as_completed
            future_to_batch_id = {future: bid for bid, future in futures_map.items()}

            site_to_resp_map: Dict[str, Dict[str, Any]] = {}
            pending_next_items = []

            def local_progress_callback(responses: List, has_next=False):
                if self.config.includeTeamSites:
                    site_discovery_progress_metrics["teamSiteCount"] += len([site for site in responses if not site.get("isPersonalSite", False)])
                if self.config.includePersonalSites:
                    site_discovery_progress_metrics["personalSiteCount"] += len([site for site in responses if site.get("isPersonalSite", False)])

                site_discovery_progress_metrics["siteCount"] = (
                    site_discovery_progress_metrics.get("personalSiteCount", 0)
                    + site_discovery_progress_metrics.get("teamSiteCount", 0)
                )
                self.progress_update_callback(
                    "site_discovery",
                    count=site_discovery_progress_metrics.get("siteCount", 0),
                    personalSiteCount=site_discovery_progress_metrics.get("personalSiteCount", 0),
                    teamSiteCount=site_discovery_progress_metrics.get("teamSiteCount", 0),
                )

            for future in as_completed(futures_map.values()):
                batch_id = future_to_batch_id[future]
                responses = future.result()
                batch = batch_id_to_batch_map[batch_id]
                batch_responses_map = get_batch_responses_map(responses, self.logger)
                for req in batch:
                    req_id = req["id"]
                    if req_id in batch_responses_map:
                        resp = batch_responses_map[req_id]
                        site_id = req["headers"]["siteId"]
                        site_to_resp_map[site_id] = resp

                        if "body" in resp and "value" in resp["body"]:
                            local_progress_callback(resp["body"]["value"])

                        if "body" in resp and "@odata.nextLink" in resp["body"]:
                            next_url = resp["body"]["@odata.nextLink"]
                            relative_url = get_relative_url(next_url, GRAPH_BASE_URL)
                            pending_next_items.append({
                                "siteId": site_id,
                                "url": relative_url
                            })
                        elif "body" in resp and "error" in resp["body"]:
                            failures.append({
                                "type": FailureType.FAILURE_STATUS_CODE_ERROR,
                                "statusCode": resp["status"],
                                "message": f"Error in fetching subsites for site {site_id}: {resp['body']['error']['message']}"
                            })
                    else:
                        failures.append({
                            "type": FailureType.NOT_FOUND,
                            "statusCode": None,
                            "message": f"No response found for subsites API for site {req['headers']['siteId']}."
                        })

            while pending_next_items and not self.is_hard_stop_requested():
                batches = create_batches("{url}", pending_next_items, self.config.parallel_batches, True)
                
                next_futures_map: Dict[int, Future[List[Dict[str, Any]]]] = {}
                next_batch_id_to_batch_map: Dict[int, List[Dict[str, Any]]] = {}
                idx = 0
                for batch in batches:
                    next_futures_map[idx] = self.executor.submit(self.url_invoker.invoke, GRAPH_BASE_URL, batch, self.logger, self.stop_event, self.get_resource_type())
                    next_batch_id_to_batch_map[idx] = batch
                    idx += 1
                    
                future_to_batch_id = {future: bid for bid, future in next_futures_map.items()}
                new_pending_next_items = []
                
                for future in as_completed(next_futures_map.values()):
                    batch_id = future_to_batch_id[future]
                    responses = future.result()
                    batch = next_batch_id_to_batch_map[batch_id]
                    new_pending_next_items.extend(process_pagination_responses(batch, responses, site_to_resp_map, "siteId", GRAPH_BASE_URL, failures, False, progress_callback=local_progress_callback))
                    
                pending_next_items = new_pending_next_items

            new_sub_site_ids = []
            for site_id, resp in site_to_resp_map.items():
                if "body" in resp and "value" in resp["body"]:
                    for site in resp["body"]["value"]:
                        all_sites.append({"siteId": site["id"], "siteLevel": level})
                        new_sub_site_ids.append(site["id"])
                        subsite_to_top_level_site[site["id"]] = site_id if site_id not in subsite_to_top_level_site else subsite_to_top_level_site[site_id]
                        self.site_to_metadata[site["id"]] = {
                            "isPersonalSite": site.get("isPersonalSite", False)
                        }
                        self.id_to_display[site["id"]] = site.get("webUrl", site["id"])

                        if site.get("isPersonalSite", False):
                            tenant_metrics["personalSiteCount"] += 1
                        else:
                            tenant_metrics["teamSiteCount"] += 1

            if new_sub_site_ids:
                self._get_subsites_in_site(new_sub_site_ids, all_sites, subsite_to_top_level_site, site_discovery_progress_metrics, failures, tenant_metrics, level + 1)

        except Exception as e:
            self._log_and_fail("Error in _get_subsites_in_site", e, failures)

    def _fetch_creator_directory_page(self, url):
        """Best-effort roster page, using existing authentication and session.

        Bound time spent retrying directory reads so creator resolution cannot
        block a completed scan indefinitely on throttling or access errors.
        """
        manager = self.url_invoker.token_manager
        for attempt in range(3):
            if self.is_hard_stop_requested():
                raise RuntimeError("Scan stopped")
            token_data = manager.get_valid_token_slot(self.logger)
            try:
                response = manager.get_session().get(
                    url, headers={"Authorization": f"Bearer {token_data['token']}"},
                    timeout=30,
                )
                status = response.status_code
                if status == 200:
                    return response.json()
                if status not in (429, 500, 502, 503, 504) or attempt == 2:
                    raise RuntimeError(f"Directory request failed: HTTP {status}")
                try:
                    delay = min(10, max(0, int(response.headers.get("Retry-After", 2 ** attempt))))
                except (ValueError, TypeError):
                    delay = 2 ** attempt
            finally:
                manager.return_token_slot(token_data)
            if self.stop_event is not None:
                if self.stop_event.wait(delay):
                    raise RuntimeError("Scan stopped")
            else:
                time.sleep(delay)

    def _get_top_level_sites(
        self,
        tenant_metrics: Dict[str, Any],
        site_discovery_progress_metrics: Dict[str, Any],
        failures: List[Dict[str, str]]
    ):
        try:
            sites = []
            url = f"{GRAPH_BASE_URL}/sites?$select=id,webUrl,isPersonalSite,parentReference&$top=999"
            token_data = self.url_invoker.token_manager.get_valid_token_slot(self.logger)
            token = token_data["token"]
            session = self.url_invoker.token_manager.get_session()
            headers = {"Authorization": f"Bearer {token}"}
            try:
                while url and not self.is_hard_stop_requested():
                    # Check mid-loop for extremely long tenant scans
                    if time.time() > token_data["expires_at"]:
                        self.url_invoker.token_manager.return_token_slot(token_data)
                        token_data = self.url_invoker.token_manager.get_valid_token_slot(self.logger)
                        token = token_data["token"]
                        headers = {"Authorization": f"Bearer {token}"}

                    d = None
                    attempts = 0
                    max_attempts = self.config.retries + 1
                    while attempts < max_attempts and not self.is_hard_stop_requested():
                        try:
                            r = session.get(url, headers=headers, timeout=(10, 180))
                            if r.status_code != 200:
                                raise Exception(f"Error in fetching site : {r.status_code}")
                            d = r.json()
                            break
                        except security_validators.DisallowedHostError as e:
                            self._log_and_fail("Error in fetching site", e, failures)
                            break
                        except Exception as e:
                            attempts += 1
                            if attempts == max_attempts:
                                self._log_and_fail("Error in fetching site", e, failures)
                                break
                            elif self.logger is not None:
                                wait_time = min(10, max(2, self.config.backoff) ** (attempts - 1))
                                self.logger(f"Error in fetching site. Attempt count: {attempts} | Retrying in {wait_time} seconds...")
                                time.sleep(wait_time)

                    if not d:
                        break

                    local_all_sites = d.get("value", [])
                    personal_sites = [site for site in local_all_sites if site["isPersonalSite"]]
                    team_sites = [site for site in local_all_sites if not site["isPersonalSite"]]

                    if self.config.includePersonalSites:
                        site_discovery_progress_metrics["personalSiteCount"] += len(personal_sites)
                        tenant_metrics["personalSiteCount"] += len(personal_sites)
                    if self.config.includeTeamSites:
                        site_discovery_progress_metrics["teamSiteCount"] += len(team_sites)
                        tenant_metrics["teamSiteCount"] += len(team_sites)

                    site_discovery_progress_metrics["siteCount"] = (
                        site_discovery_progress_metrics.get("personalSiteCount", 0)
                        + site_discovery_progress_metrics.get("teamSiteCount", 0)
                    )

                    self.progress_update_callback(
                        "site_discovery",
                        count=site_discovery_progress_metrics.get("siteCount", 0),
                        personalSiteCount=site_discovery_progress_metrics.get("personalSiteCount", 0),
                        teamSiteCount=site_discovery_progress_metrics.get("teamSiteCount", 0),
                    )

                    if self.config.includePersonalSites:
                        sites.extend(personal_sites)
                    if self.config.includeTeamSites:
                        sites.extend(team_sites)

                    url = d.get("@odata.nextLink")
                
            except Exception as e:
                self._log_and_fail("Error in _get_top_level_sites", e, failures)
            finally:
                self.url_invoker.token_manager.return_token_slot(token_data)
            
            for site in sites:
                self.site_to_metadata[site["id"]] = {
                    "isPersonalSite": site.get("isPersonalSite", False)
                }
                self.id_to_display[site["id"]] = site["webUrl"]

        except Exception as e:
            self._log_and_fail("Error in _calculate_site_metrics", e, failures)
        
        return [site["id"] for site in sites]

    def _get_site_id_to_level(
        self, 
        sites: List[Dict[str, Any]], 
        subsite_to_top_level_site: Dict[str, str], 
        failures: List[Dict[str, str]]
    ):
        site_id_to_level = {}
        parent_map = {}
        
        for site in sites:
            site_id = site["id"]
            parent_ref = site.get("parentReference")
            if parent_ref and "siteId" in parent_ref:
                parent_map[site_id] = parent_ref["siteId"]
                
        def get_level_and_parent(site_id):
            if site_id in site_id_to_level:
                return site_id_to_level[site_id], subsite_to_top_level_site.get(site_id, site_id)
            
            parent_id = parent_map.get(site_id)
            if not parent_id:
                level = 0
                top_level_parent = site_id
            else:
                # If parent is not in our list, assume parent is level 0
                level, top_level_parent = get_level_and_parent(parent_id)
                level += 1
                
            site_id_to_level[site_id] = level
            subsite_to_top_level_site[site_id] = top_level_parent
            return level, top_level_parent
            
        for site in sites:
            level, top_level_par = get_level_and_parent(site["id"])
            
        return site_id_to_level
    
    def _append_tenant_level_metrics(
        self,
        site_ids: List[str],
        tenant_metrics: Dict[str, Any],
        drives: List[Any],
        subsite_to_drives: Dict[str, List[Any]],
        site_discovery_progress_metrics: Dict[str, int],
        failures: List[Dict[str, str]]
    ):
        try:
            tenant_metrics["listCount"] = self._get_list_count(site_ids, tenant_metrics, site_discovery_progress_metrics, failures)
            drive_type_to_count = self._get_drives(site_ids, drives, subsite_to_drives, site_discovery_progress_metrics, failures)
            for key, value in drive_type_to_count.items():
                if key not in tenant_metrics["driveCounts"]:
                    tenant_metrics["driveCounts"][key] = 0
                tenant_metrics["driveCounts"][key] += value
            
            if self.config.include_recycle_bin_contents:
                self._update_recycle_bin_metrics(site_ids, tenant_metrics, site_discovery_progress_metrics, failures)
        except Exception as e:
            self._log_and_fail("Error in _append_tenant_level_metrics", e, failures)

    def _update_recycle_bin_metrics(
        self,
        site_ids: List[str],
        tenant_metrics: Dict[str, Any],
        site_discovery_progress_metrics: Dict[str, int],
        failures: List[Dict[str, str]]
    ): 
        try:
            recycle_bin_url = "/sites/{siteId}/recycleBin/items?$top=999&$select=size"
            batches = create_batches(recycle_bin_url, [{"siteId": site_id} for site_id in site_ids], self.config.parallel_batches, True)

            futures_map: Dict[int, Future[List[Dict[str, Any]]]] = {}
            batch_id_to_batch_map: Dict[int, List[Dict[str, Any]]] = {}
            idx = 0
            for batch in batches:
                futures_map[idx] = self.executor.submit(self.url_invoker.invoke, GRAPH_BETA_URL, batch, self.logger, self.stop_event, self.get_resource_type())
                batch_id_to_batch_map[idx] = batch
                idx += 1

            from concurrent.futures import as_completed
            future_to_batch_id = {future: bid for bid, future in futures_map.items()}

            site_to_resp_map: Dict[str, Dict[str, Any]] = {}
            pending_next_items = []

            def local_progress_callback(responses: List, has_next=False):
                site_discovery_progress_metrics["recycleBinItemCount"] = site_discovery_progress_metrics.get("recycleBinItemCount", 0) + len(responses)
                self.progress_update_callback(
                    "site_discovery", 
                    count=site_discovery_progress_metrics.get("siteCount", 0), 
                    personalSiteCount=site_discovery_progress_metrics.get("personalSiteCount", 0),
                    teamSiteCount=site_discovery_progress_metrics.get("teamSiteCount", 0),
                    driveCount=site_discovery_progress_metrics.get("driveCount", 0), 
                    listCount=site_discovery_progress_metrics.get("listCount", 0), 
                    licenseCount=site_discovery_progress_metrics.get("licenseCount", 0),
                    recycleBinItemCount=site_discovery_progress_metrics.get("recycleBinItemCount", 0)
                )

            for future in as_completed(futures_map.values()):
                batch_id = future_to_batch_id[future]
                responses = future.result()
                batch = batch_id_to_batch_map[batch_id]
                batch_responses_map = get_batch_responses_map(responses, self.logger)
                for req in batch:
                    req_id = req["id"]
                    if req_id in batch_responses_map:
                        resp = batch_responses_map[req_id]
                        site_id = req["headers"]["siteId"]
                        site_to_resp_map[site_id] = resp

                        if "body" in resp and "value" in resp["body"]:
                            local_progress_callback(resp["body"]["value"])

                        if "body" in resp and "@odata.nextLink" in resp["body"]:
                            next_url = resp["body"]["@odata.nextLink"]
                            relative_url = get_relative_url(next_url, GRAPH_BETA_URL)
                            pending_next_items.append({
                                "siteId": site_id,
                                "url": relative_url
                            })
                        elif "body" in resp and "error" in resp["body"]:
                            failures.append({
                                "type": FailureType.FAILURE_STATUS_CODE_ERROR.name,
                                "statusCode": resp["status"],
                                "message": f"Error in fetching recycle bin items for site {site_id}: {resp['body']['error']['message']}"
                            })
                    else:
                        failures.append({
                            "type": FailureType.NOT_FOUND.name,
                            "statusCode": None,
                            "message": f"No response found for recycle bin API for site {req['headers']['siteId']}."
                        })

            while pending_next_items and not self.is_hard_stop_requested():
                batches = create_batches("{url}", pending_next_items, self.config.parallel_batches, True)
                
                next_futures_map: Dict[int, Future[List[Dict[str, Any]]]] = {}
                next_batch_id_to_batch_map: Dict[int, List[Dict[str, Any]]] = {}
                idx = 0
                for batch in batches:
                    next_futures_map[idx] = self.executor.submit(self.url_invoker.invoke, GRAPH_BETA_URL, batch, self.logger, self.stop_event, self.get_resource_type())
                    next_batch_id_to_batch_map[idx] = batch
                    idx += 1
                    
                from concurrent.futures import as_completed
                
                future_to_batch_id = {future: bid for bid, future in next_futures_map.items()}
                new_pending_next_items = []
                
                for future in as_completed(next_futures_map.values()):
                    batch_id = future_to_batch_id[future]
                    responses = future.result()
                    batch = next_batch_id_to_batch_map[batch_id]
                    new_pending_next_items.extend(process_pagination_responses(batch, responses, site_to_resp_map, "siteId", GRAPH_BETA_URL, failures, False, local_progress_callback))
                    
                pending_next_items = new_pending_next_items

            for site_id, resp in site_to_resp_map.items():
                if "body" in resp and "value" in resp["body"]:
                    items = resp["body"]["value"]
                    total_size = sum(item.get("size", 0) for item in items)
                    item_count = len(items)

                    if site_id not in tenant_metrics["siteMetrics"]:
                        tenant_metrics["siteMetrics"][site_id] = {}
                    
                    tenant_metrics["siteMetrics"][site_id]["recycleBinSize"] = total_size
                    tenant_metrics["siteMetrics"][site_id]["recycleBinCount"] = item_count

        except Exception as e:
            self._log_and_fail("Error in _update_recycle_bin_metrics", e, failures)

    def _get_list_count(
        self,
        site_ids: List[str],
        tenant_metrics: Dict[str, Any],
        site_discovery_progress_metrics: Dict[str, int],
        failures: List[Dict[str, str]]
    ) -> int:
        try:
            list_url = "/sites/{siteId}/lists?$select=id&$top=999"
            batches = create_batches(list_url, [{"siteId": site_id} for site_id in site_ids], self.config.parallel_batches, True)

            futures_map: Dict[int, Future[List[Dict[str, Any]]]] = {}
            batch_id_to_batch_map: Dict[int, List[Dict[str, Any]]] = {}
            idx = 0
            for batch in batches:
                futures_map[idx] = self.executor.submit(self.url_invoker.invoke, GRAPH_BASE_URL, batch, self.logger, self.stop_event, self.get_resource_type())
                batch_id_to_batch_map[idx] = batch
                idx += 1

            from concurrent.futures import as_completed
            future_to_batch_id = {future: bid for bid, future in futures_map.items()}

            site_to_resp_map: Dict[str, Dict[str, Any]] = {}
            pending_next_items = []

            def local_progress_callback(responses: List, has_next=False):
                site_discovery_progress_metrics["listCount"] += len(responses)
                self.progress_update_callback(
                    "site_discovery", 
                    count=site_discovery_progress_metrics.get("siteCount", 0), 
                    personalSiteCount=site_discovery_progress_metrics.get("personalSiteCount", 0),
                    teamSiteCount=site_discovery_progress_metrics.get("teamSiteCount", 0),
                    driveCount=site_discovery_progress_metrics.get("driveCount", 0), 
                    listCount=site_discovery_progress_metrics.get("listCount", 0), 
                    licenseCount=site_discovery_progress_metrics.get("licenseCount", 0),
                    recycleBinItemCount=site_discovery_progress_metrics.get("recycleBinItemCount", 0)
                )

            for future in as_completed(futures_map.values()):
                batch_id = future_to_batch_id[future]
                responses = future.result()
                batch = batch_id_to_batch_map[batch_id]
                batch_responses_map = get_batch_responses_map(responses, self.logger)
                for req in batch:
                    req_id = req["id"]
                    if req_id in batch_responses_map:
                        resp = batch_responses_map[req_id]
                        site_id = req["headers"]["siteId"]
                        site_to_resp_map[site_id] = resp

                        if "body" in resp and "value" in resp["body"]:
                            local_progress_callback(resp["body"]["value"])

                        if "body" in resp and "@odata.nextLink" in resp["body"]:
                            next_url = resp["body"]["@odata.nextLink"]
                            relative_url = get_relative_url(next_url, GRAPH_BASE_URL)
                            pending_next_items.append({
                                "siteId": site_id,
                                "url": relative_url
                            })
                        elif "body" in resp and "error" in resp["body"]:
                            failures.append({
                                "type": FailureType.FAILURE_STATUS_CODE_ERROR.name,
                                "statusCode": resp["status"],
                                "message": f"Error in fetching lists for site {site_id}: {resp['body']['error']['message']}"
                            })
                    else:
                        failures.append({
                            "type": FailureType.NOT_FOUND.name,
                            "statusCode": None,
                            "message": f"No response found for lists API for site {req['headers']['siteId']}."
                        })

            while pending_next_items and not self.is_hard_stop_requested():
                batches = create_batches("{url}", pending_next_items, self.config.parallel_batches, True)
                
                next_futures_map: Dict[int, Future[List[Dict[str, Any]]]] = {}
                next_batch_id_to_batch_map: Dict[int, List[Dict[str, Any]]] = {}
                idx = 0
                for batch in batches:
                    next_futures_map[idx] = self.executor.submit(self.url_invoker.invoke, GRAPH_BASE_URL, batch, self.logger, self.stop_event, self.get_resource_type())
                    next_batch_id_to_batch_map[idx] = batch
                    idx += 1
                    
                from concurrent.futures import as_completed
                
                future_to_batch_id = {future: bid for bid, future in next_futures_map.items()}
                new_pending_next_items = []
                
                for future in as_completed(next_futures_map.values()):
                    batch_id = future_to_batch_id[future]
                    responses = future.result()
                    batch = next_batch_id_to_batch_map[batch_id]
                    new_pending_next_items.extend(process_pagination_responses(batch, responses, site_to_resp_map, "siteId", GRAPH_BASE_URL, failures, False, local_progress_callback))
                    
                pending_next_items = new_pending_next_items

            total_lists = 0
            for site_id, resp in site_to_resp_map.items():
                if "body" in resp and "value" in resp["body"]:
                    total_lists += len(resp["body"]["value"])
                    self.site_to_metadata[site_id]["listCount"] = len(resp["body"]["value"])

            return total_lists
        except Exception as e:
            self._log_and_fail("Error in _get_list_count", e, failures)
            return 0

    def get_license_metrics(self, failures: List[Dict[str, str]]) -> Dict[str, Any]:
        """Fetches tenant SharePoint license metrics without running a scan.

        Used when ETAs are recalculated from an uploaded site report. Requires
        an authenticated token manager on the URL invoker.
        """
        return self._get_license_metrics({"licenseCount": 0}, failures)

    def _get_license_metrics(
        self,
        site_discovery_progress_metrics: Dict[str, int],
        failures: List[Dict[str, str]]
    ) -> Dict[str, Any]:
        """Fetches SharePoint license metrics from Graph subscribedSkus.

        If any page fails, partial results are discarded and the returned dict
        carries a 'fetchError' reason, so callers can warn that the lowest
        license tier is assumed for ETAs.
        """
        licenses = []
        fetch_error = None
        url = "https://graph.microsoft.com/v1.0/subscribedSkus?$select=prepaidUnits,consumedUnits,servicePlans,appliesTo"
        token_data = self.url_invoker.token_manager.get_valid_token_slot(self.logger)
        token = token_data["token"]
        session = self.url_invoker.token_manager.get_session()
        headers = {"Authorization": f"Bearer {token}"}
        try:
            while url and not self.is_hard_stop_requested():
                # Check mid-loop for extremely long tenant scans
                if time.time() > token_data["expires_at"]:
                    self.url_invoker.token_manager.return_token_slot(token_data)
                    token_data = self.url_invoker.token_manager.get_valid_token_slot(self.logger)
                    token = token_data["token"]
                    headers = {"Authorization": f"Bearer {token}"}

                d = None
                attempts = 0
                max_attempts = self.config.retries + 1
                while attempts < max_attempts and not self.is_hard_stop_requested():
                    try:
                        r = session.get(url, headers=headers, timeout=(10, 180))
                        if r.status_code != 200:
                            try:
                                detail = r.json().get("error", {}).get("message", "")
                            except ValueError:
                                detail = r.text
                            fetch_error = f"license API returned HTTP {r.status_code}"
                            failures.append({
                                "type": FailureType.FAILURE_STATUS_CODE_ERROR.name,
                                "statusCode": r.status_code,
                                "message": f"Error in fetching licenses: HTTP {r.status_code} {str(detail)[:300]}",
                            })
                            break
                        d = r.json()
                        break
                    except security_validators.DisallowedHostError as e:
                        fetch_error = "license API request blocked by host allowlist"
                        self._log_and_fail("Error in fetching licenses", e, failures)
                        break
                    except Exception as e:
                        attempts += 1
                        if attempts == max_attempts:
                            fetch_error = "license API request failed"
                            self._log_and_fail("Error in fetching licenses", e, failures)
                            break
                        elif self.logger is not None:
                            wait_time = min(10, max(2, self.config.backoff) ** (attempts - 1))
                            self.logger(f"Error in fetching licenses. Attempt count: {attempts} | Retrying in {wait_time} seconds...")
                            time.sleep(wait_time)

                if d is None:
                    break

                all_licenses = d.get("value", [])
                sharepoint_licenses = [
                    l for l in all_licenses 
                    if any(sp.get("servicePlanType", "").lower() == "sharepoint" for sp in l.get("servicePlans", []))
                ]
                # print("Sharepoint Licenses: " + str(len(sharepoint_licenses)))

                site_discovery_progress_metrics["licenseCount"] += sum([l.get("prepaidUnits", {}).get("enabled", 0) for l in sharepoint_licenses])

                licenses.extend(sharepoint_licenses)
                url = d.get("@odata.nextLink")

        except Exception as e:
            fetch_error = "license metrics could not be processed"
            self._log_and_fail("Error in _get_license_metrics", e, failures)
        finally:
            self.url_invoker.token_manager.return_token_slot(token_data)

        if fetch_error:
            # Never use partial results; callers fall back to the lowest tier.
            licenses = []
            site_discovery_progress_metrics["licenseCount"] = 0
        
        license_metrics = {
            "totalLicenseCount": {
                "User": 0,
                "Company": 0
            },
            "totalAllotedUnits": {
                "User": 0,
                "Company": 0
            },
            "consumedUnits": {
                "User": 0,
                "Company": 0
            }
        }
        if fetch_error:
            license_metrics["fetchError"] = fetch_error
        for license in licenses:
            applies_to = license.get("appliesTo", "")
            if applies_to == "User":
                license_metrics["totalLicenseCount"]["User"] += 1
                license_metrics["consumedUnits"]["User"] += license.get("consumedUnits", 0)
                license_metrics["totalAllotedUnits"]["User"] += license.get("prepaidUnits", {}).get("enabled", 0)
            elif applies_to == "Company":
                license_metrics["totalLicenseCount"]["Company"] += 1
                license_metrics["consumedUnits"]["Company"] += license.get("consumedUnits", 0)
                license_metrics["totalAllotedUnits"]["Company"] += license.get("prepaidUnits", {}).get("enabled", 0)

        return license_metrics

    def _get_drives(
        self,
        site_ids: List[str],
        drives: List[Any],
        subsite_to_drives: Dict[str, List[Any]],
        site_discovery_progress_metrics: Dict[str, int],
        failures: List[Dict[str, str]]
    ) -> Dict[str, int]:
        try:
            def filter_system_dls_for_one_drive(batch_responses, batch, batch_responses_map):
                if not batch_responses:
                    return
                for req in batch:
                    req_id = req["id"]
                    if req_id in batch_responses_map:
                        resp = batch_responses_map[req_id]
                        site_id = req["headers"]["siteId"]
                        is_personal = self.site_to_metadata.get(site_id, {}).get("isPersonalSite", False)
                        
                        if is_personal and "body" in resp and "value" in resp["body"] and isinstance(resp["body"]["value"], list):
                            filtered_dls = [
                                d for d in resp["body"]["value"]
                                if str(d.get("webUrl", "")).endswith("/Documents")
                            ]
                            if filtered_dls:
                                resp["body"]["value"] = filtered_dls

            drive_url = "/sites/{siteId}/drives?$select=id,name,driveType,webUrl&$top=999"
            batches = create_batches(drive_url, [{"siteId": site_id} for site_id in site_ids], self.config.parallel_batches, True)

            futures_map: Dict[int, Future[List[Dict[str, Any]]]] = {}
            batch_id_to_batch_map: Dict[int, List[Dict[str, Any]]] = {}
            idx = 0
            for batch in batches:
                futures_map[idx] = self.executor.submit(self.url_invoker.invoke, GRAPH_BASE_URL, batch, self.logger, self.stop_event, self.get_resource_type())
                batch_id_to_batch_map[idx] = batch
                idx += 1

            from concurrent.futures import as_completed
            future_to_batch_id = {future: bid for bid, future in futures_map.items()}

            site_to_resp_map: Dict[str, Dict[str, Any]] = {}
            pending_next_items = []

            def local_progress_callback(responses: List, has_next=False):
                site_discovery_progress_metrics["driveCount"] += len(responses)
                self.progress_update_callback(
                    "site_discovery", 
                    count=site_discovery_progress_metrics.get("siteCount", 0), 
                    personalSiteCount=site_discovery_progress_metrics.get("personalSiteCount", 0),
                    teamSiteCount=site_discovery_progress_metrics.get("teamSiteCount", 0),
                    driveCount=site_discovery_progress_metrics.get("driveCount", 0), 
                    listCount=site_discovery_progress_metrics.get("listCount", 0), 
                    licenseCount=site_discovery_progress_metrics.get("licenseCount", 0),
                    recycleBinItemCount=site_discovery_progress_metrics.get("recycleBinItemCount", 0)
                )

            for future in as_completed(futures_map.values()):
                batch_id = future_to_batch_id[future]
                responses = future.result()
                batch = batch_id_to_batch_map[batch_id]
                batch_responses_map = get_batch_responses_map(responses, self.logger)
                filter_system_dls_for_one_drive(responses, batch, batch_responses_map)
                for req in batch:
                    req_id = req["id"]
                    if req_id in batch_responses_map:
                        resp = batch_responses_map[req_id]
                        site_id = req["headers"]["siteId"]
                        site_to_resp_map[site_id] = resp

                        if "body" in resp and "value" in resp["body"]:
                            local_progress_callback(resp["body"]["value"])

                        if "body" in resp and "@odata.nextLink" in resp["body"]:
                            next_url = resp["body"]["@odata.nextLink"]
                            relative_url = get_relative_url(next_url, GRAPH_BASE_URL)
                            pending_next_items.append({
                                "siteId": site_id,
                                "url": relative_url
                            })
                        elif "body" in resp and "error" in resp["body"]:
                            failures.append({
                                "type": FailureType.FAILURE_STATUS_CODE_ERROR.name,
                                "statusCode": resp["status"],
                                "message": f"Error in fetching drives for site {site_id}: {resp['body']['error']['message']}"
                            })
                    else:
                        failures.append({
                            "type": FailureType.NOT_FOUND.name,
                            "statusCode": None,
                            "message": f"No response found for drives API for site {req['headers']['siteId']}."
                        })

            while pending_next_items and not self.is_hard_stop_requested():
                batches = create_batches("{url}", pending_next_items, self.config.parallel_batches, True)
                
                next_futures_map: Dict[int, Future[List[Dict[str, Any]]]] = {}
                next_batch_id_to_batch_map: Dict[int, List[Dict[str, Any]]] = {}
                idx = 0
                for batch in batches:
                    next_futures_map[idx] = self.executor.submit(self.url_invoker.invoke, GRAPH_BASE_URL, batch, self.logger, self.stop_event, self.get_resource_type())
                    next_batch_id_to_batch_map[idx] = batch
                    idx += 1
                    
                from concurrent.futures import as_completed
                future_to_batch_id = {future: bid for bid, future in next_futures_map.items()}
                    
                new_pending_next_items = []
                
                for future in as_completed(next_futures_map.values()):
                    batch_id = future_to_batch_id[future]
                    responses = future.result()
                    batch = next_batch_id_to_batch_map[batch_id]
                    batch_responses_map = get_batch_responses_map(responses, self.logger)
                    filter_system_dls_for_one_drive(responses, batch, batch_responses_map)
                    new_pending_next_items.extend(process_pagination_responses(batch, responses, site_to_resp_map, "siteId", GRAPH_BASE_URL, failures, False, local_progress_callback))
                    
                pending_next_items = new_pending_next_items

            drive_type_to_count = { "documentLibrary": 0, "personal": 0, "business": 0, "unknown": 0 }
            for site_id, resp in site_to_resp_map.items():
                if "body" in resp and "value" in resp["body"]:
                    for entry in resp["body"]["value"]:
                        self.id_to_display[entry["id"]] = entry["webUrl"]
                        if "driveType" in entry:
                            if entry["driveType"] not in drive_type_to_count:
                                drive_type_to_count[entry["driveType"]] = 0
                            drive_type_to_count[entry["driveType"]] += 1
                        else:
                            drive_type_to_count["unknown"] += 1 
                    drives.extend(resp["body"]["value"])
                    if site_id not in subsite_to_drives:
                        subsite_to_drives[site_id] = []
                    subsite_to_drives[site_id].extend([drive["id"] for drive in resp["body"]["value"]])

            return drive_type_to_count
        except Exception as e:
            self._log_and_fail("Error in _get_drives", e, failures)
            return 0, 0

    def _log_range_ignored_once(self) -> None:
        """Logs a single non-PII warning per scan if a 200 OK response exceeded MAX_PROBE_BYTES."""
        with self.encryption_metrics_lock:
            if getattr(self, "_range_ignored_logged", False):
                return
            self._range_ignored_logged = True
        if self.logger:
            self.logger(
                "Warning: Server returned HTTP 200 (ignoring Range header) for a file larger "
                f"than {MAX_PROBE_BYTES} bytes during encrypted-file scanning; "
                f"response stream was truncated at {MAX_PROBE_BYTES} bytes."
            )

    def _log_encryption_check_skipped(self, drive_id: str, item_id: str, reason: str) -> None:
        """Logs a structured warning when a file's encryption check is skipped.

        The message carries only opaque Graph IDs and a short reason (an HTTP
        status or an exception class name), so tokens, URLs and response bodies
        stay out of the logs.
        """
        if self.logger:
            self.logger(
                "[WARNING] Encryption check skipped "
                f"(drive_id={drive_id}, item_id={item_id}, reason={reason})"
            )

    def _log_encryption_task_exception(self, drive_id: str, item_id: str, future: Future) -> None:
        """Done-callback that logs an exception raised by an encryption check task.

        Encryption checks are submitted without keeping their futures, so this
        keeps exceptions outside the handled request exceptions visible.
        """
        if future.cancelled():
            return
        exc = future.exception()
        if exc is not None:
            self._log_encryption_check_skipped(drive_id, item_id, type(exc).__name__)

    def _check_file_encryption(
        self,
        drive_id: str,
        item_id: str,
        file_size: int,
        failures: List[Dict[str, str]],
        drive_discovery_progress_metrics: ThreadSafeMap,
        completed_drives: AtomicInt,
        total_drives: int
    ):
        if self.is_hard_stop_requested():
            return

        try:
            url = f"{GRAPH_BASE_URL}/drives/{drive_id}/items/{item_id}/content"
            
            token_data = self.url_invoker.token_manager.get_valid_token_slot(self.logger)
            token = token_data["token"]
            session = self.url_invoker.token_manager.get_session()
            headers = {
                "Authorization": f"Bearer {token}",
                "Range": f"bytes=0-{MAX_PROBE_BYTES - 1}",  # 10 KB
            }
            
            try:
                with session.get(url, headers=headers, timeout=(10, 60), stream=True) as r:
                    if r.status_code in (200, 206):  # 206 Partial Content
                        buf = bytearray()
                        truncated = False
                        for chunk in r.iter_content(chunk_size=PROBE_CHUNK_SIZE):
                            if self.is_hard_stop_requested():
                                return
                            if not chunk:
                                continue
                            remaining = MAX_PROBE_BYTES - len(buf)
                            if len(chunk) > remaining:
                                buf.extend(chunk[:remaining])
                                truncated = True
                                break
                            buf.extend(chunk)
                            if len(buf) >= MAX_PROBE_BYTES:
                                resp_headers = getattr(r, "headers", None)
                                content_length = resp_headers.get("Content-Length") if resp_headers else None
                                try:
                                    server_len = int(content_length) if content_length is not None else 0
                                except (ValueError, TypeError):
                                    server_len = 0
                                if r.status_code == 200 and (file_size > MAX_PROBE_BYTES or server_len > MAX_PROBE_BYTES):
                                    truncated = True
                                break

                        if truncated and r.status_code == 200:
                            self._log_range_ignored_once()

                        content = bytes(buf)
                        status = file_encryption_detector.detect_encryption(content)
                        del content, buf
                        if file_encryption_detector.is_encrypted(status):
                            with self.encryption_metrics_lock:
                                self.drive_id_to_encrypted_file_count[drive_id] = self.drive_id_to_encrypted_file_count.get(drive_id, 0) + 1
                                self.drive_id_to_encrypted_file_size[drive_id] = self.drive_id_to_encrypted_file_size.get(drive_id, 0) + file_size
                            
                            drive_discovery_progress_metrics.increment("encryptedFileCount")
                    elif r.status_code != 416:
                        # 416 means the requested byte range starts beyond the end
                        # of the file (for example, an empty file), so there is
                        # nothing to inspect.
                        self._log_encryption_check_skipped(drive_id, item_id, f"HTTP {r.status_code}")
            finally:
                self.url_invoker.token_manager.return_token_slot(token_data)

            self.processed_encryption_count.increment()
            if self.processed_encryption_count.get_value() % 10 == 0 and self.progress_update_callback:
                self.progress_update_callback(
                    "drive_discovery",
                    count=completed_drives.get_value(),
                    total_drives=total_drives,
                    **drive_discovery_progress_metrics.get_all()
                )

        except requests.RequestException as exc:
            # Only the exception class is logged: Graph redirects content
            # downloads to pre-authenticated URLs, and exception text can
            # include them.
            self._log_encryption_check_skipped(drive_id, item_id, type(exc).__name__)

    def _fetch_file_versions_size(
        self,
        drive_id: str,
        item_id: str,
        failures: List[Dict[str, str]],
        drive_discovery_progress_metrics: ThreadSafeMap,
        completed_drives: AtomicInt,
        total_drives: int
    ):
        if self.is_hard_stop_requested():
            return

        try:
            url = f"/drives/{drive_id}/items/{item_id}/versions?$select=size,id"
            is_first_page = True
            
            while url and not self.is_hard_stop_requested():
                req = {
                    "id": 0,
                    "method": "GET",
                    "url": url,
                    "headers": {}
                }
                batch = [req]
                responses = self.url_invoker.invoke(GRAPH_BASE_URL, batch, self.logger, self.stop_event, self.get_resource_type())
                
                if not responses:
                    break

                resp = responses[0]
                if "body" in resp and "value" in resp["body"]:
                    versions = resp["body"]["value"]
                    
                    if is_first_page:
                        if len(versions) > 1: # Skip if only 1 version (current)
                            # Assuming reverse chronological order, skip the first one
                            extra_versions = versions[1:]
                            version_size = sum(v.get("size", 0) for v in extra_versions)
                            version_count = len(extra_versions)
                        else:
                            version_size = 0
                            version_count = 0
                        is_first_page = False
                    else:
                        # For subsequent pages, all versions are historical
                        version_size = sum(v.get("size", 0) for v in versions)
                        version_count = len(versions)

                    if version_count > 0:
                        with self.version_size_lock:
                            self.drive_id_to_version_size[drive_id] = self.drive_id_to_version_size.get(drive_id, 0) + version_size
                            self.drive_id_to_version_count[drive_id] = self.drive_id_to_version_count.get(drive_id, 0) + version_count
                        
                        drive_discovery_progress_metrics.increment("versionCount", version_count)

                    if "body" in resp and "@odata.nextLink" in resp["body"]:
                        next_url = resp["body"]["@odata.nextLink"]
                        url = get_relative_url(next_url, GRAPH_BASE_URL)
                    else:
                        url = None

                elif "body" in resp and "error" in resp["body"]:
                    if self.logger:
                        self.logger(f"DEBUG: Error in response for item {item_id}: {resp['body']['error']}")
                    failures.append({
                        "type": FailureType.FAILURE_STATUS_CODE_ERROR.name,
                        "statusCode": resp.get("status"),
                        "message": f"Error fetching versions for file {item_id} in drive {drive_id}: {resp['body']['error'].get('message')}"
                    })
                    break
                else:
                    if self.logger:
                        self.logger(f"DEBUG: Unexpected response structure for item {item_id}: {json.dumps(resp, indent=2)}")
                    break

            self.processed_versions_count.increment()
            if self.processed_versions_count.get_value() % 10 == 0:
                self.progress_update_callback(
                    "drive_discovery",
                    count=completed_drives.get_value(),
                    total_drives=total_drives,
                    **drive_discovery_progress_metrics.get_all()
                )

        except Exception as e:
            if self.logger:
                self.logger(f"DEBUG: Exception in _fetch_file_versions_size for item {item_id}: {str(e)}")
            failures.append({
                "type": FailureType.EXCEPTION.name,
                "statusCode": None,
                "message": f"Exception fetching versions for file {item_id} in drive {drive_id}: {str(e)}"
            })

    def _create_in_memory_tree(
        self, 
        drive_ids: List[str], 
        drive_discovery_progress_metrics: ThreadSafeMap,
        failures: List[Dict[str, str]],
        cumulative_completed_drives: Optional[AtomicInt] = None,
        total_drives_count: Optional[int] = None,
        creator_counts_by_drive: Optional[Dict[str, Counter]] = None,
        creator_completed_drives: Optional[set] = None,
        creator_metadata: Optional[Dict] = None,
    ):
        completed_drives = cumulative_completed_drives if cumulative_completed_drives is not None else AtomicInt(0)
        self.processed_versions_count = AtomicInt(0)
        self.processed_encryption_count = AtomicInt(0)
        total_drives = total_drives_count if total_drives_count is not None else len(drive_ids)
        
        adj_list: Dict[str, Dict[str, List[str]]] = {}
        parent_references: Dict[str, Dict[str, str]] = {}
        folder_nodes: Dict[str, Dict[str, FolderNode]] = {}
        drive_id_to_buckets: Dict[str, Dict[Tuple[int, float], int]] = {}
        drive_id_to_total_size: Dict[str, int] = {}
        
        for drive_id in drive_ids:
            adj_list[drive_id] = {}
            parent_references[drive_id] = {}
            folder_nodes[drive_id] = {}
            drive_id_to_total_size[drive_id] = 0
            drive_id_to_buckets[drive_id] = {size_range: 0 for size_range in self.config.bucket_ranges}

        if not hasattr(self, 'drive_id_to_version_size'):
            self.drive_id_to_version_size = {}
        if not hasattr(self, 'drive_id_to_version_count'):
            self.drive_id_to_version_count = {}
        if not hasattr(self, 'drive_id_to_encrypted_file_size'):
            self.drive_id_to_encrypted_file_size = {}
        if not hasattr(self, 'drive_id_to_encrypted_file_count'):
            self.drive_id_to_encrypted_file_count = {}
        self.version_size_lock = threading.Lock()
        self.encryption_metrics_lock = threading.Lock()
        self._range_ignored_logged = False
        self.tree_lock = threading.Lock()
        self.versions_executor = None
        self.encryption_executor = None
        if self.config.include_file_versions:
            self.versions_executor = ThreadPoolExecutor(max_workers=self.config.concurrency)
        if self.config.scan_encrypted_files:
            self.encryption_executor = ThreadPoolExecutor(max_workers=self.config.concurrency)

        try:
            # use delta api to fetch the folders
            delta_api = "/drives/{driveId}/root/delta?$top=1000&$select=id,parentReference,name,webUrl,folder,file,remoteItem,size"
            if creator_counts_by_drive is not None:
                delta_api += ",createdBy,deleted"
            batches = create_batches(delta_api, [{"driveId": drive_id} for drive_id in drive_ids], self.config.parallel_batches, True)

            futures_map: Dict[int, Future[List[Dict[str, Any]]]] = {}
            batch_id_to_batch_map: Dict[int, List[Dict[str, Any]]] = {}
            idx = 0
            for batch in batches:
                futures_map[idx] = self.executor.submit(self.url_invoker.invoke, GRAPH_BASE_URL, batch, self.logger, self.stop_event, self.get_resource_type())
                batch_id_to_batch_map[idx] = batch
                idx += 1

            from concurrent.futures import as_completed
            future_to_batch_id = {future: bid for bid, future in futures_map.items()}

            drive_to_resp_map: Dict[str, Dict[str, Any]] = {}
            pending_next_items = []
            seen_ids = set()

            def _is_root(resource):
                return "id" not in resource.get("parentReference", {})

            def local_progress_callback(responses: List, has_next=False):
                if not has_next:
                    completed_drives.increment()
                for curr_response in responses:
                    res_id = curr_response.get("id")
                    if not res_id:
                        continue

                    parent_ref = curr_response.get("parentReference", {})
                    drive_id = parent_ref.get("driveId")
                    parent_id = parent_ref.get("id")

                    if not drive_id or drive_id not in folder_nodes:
                        continue

                    item_key = (drive_id, res_id)
                    if item_key in seen_ids:
                        continue
                    seen_ids.add(item_key)

                    if _is_root(curr_response):
                        with self.tree_lock:
                            if res_id not in folder_nodes[drive_id]:
                                folder_nodes[drive_id][res_id] = FolderNode(
                                    id=res_id,
                                    parent_id=None,
                                    drive_id=drive_id,
                                    name="root",
                                    web_url=curr_response.get("webUrl", "")
                                )
                            else:
                                node = folder_nodes[drive_id][res_id]
                                node.name = "root"
                                node.web_url = curr_response.get("webUrl", "")
                                node.parent_id = None
                        continue

                    if "folder" in curr_response:
                        if (creator_counts_by_drive is not None
                                and drive_id in creator_counts_by_drive
                                and curr_response.get("deleted") is None):
                            creator_counts_by_drive[drive_id][(*creator_key(curr_response, creator_metadata), "folder")] += 1
                        drive_discovery_progress_metrics.increment("folderCount")
                        with self.tree_lock:
                            if res_id in folder_nodes[drive_id]:
                                node = folder_nodes[drive_id][res_id]
                                node.parent_id = parent_id
                                node.name = curr_response.get("name", "")
                                node.web_url = curr_response.get("webUrl", "")
                            else:
                                folder_nodes[drive_id][res_id] = FolderNode(
                                    id=res_id,
                                    parent_id=parent_id,
                                    drive_id=drive_id,
                                    name=curr_response.get("name", ""),
                                    web_url=curr_response.get("webUrl", "")
                                )
                            if parent_id:
                                parent_references[drive_id][res_id] = parent_id
                    elif "file" in curr_response:
                        if (creator_counts_by_drive is not None
                                and drive_id in creator_counts_by_drive
                                and curr_response.get("deleted") is None):
                            creator_counts_by_drive[drive_id][(*creator_key(curr_response, creator_metadata), "file")] += 1
                        drive_discovery_progress_metrics.increment("fileCount")
                        file_size = curr_response.get("size", 0)
                        size_in_kb = file_size / 1024
                        with self.tree_lock:
                            drive_id_to_total_size[drive_id] = drive_id_to_total_size.get(drive_id, 0) + file_size
                            if drive_id in drive_id_to_buckets:
                                for low, high in self.config.bucket_ranges:
                                    if low <= size_in_kb <= high:
                                        drive_id_to_buckets[drive_id][(low, high)] += 1
                                        break
                            if parent_id:
                                if parent_id not in folder_nodes[drive_id]:
                                    folder_nodes[drive_id][parent_id] = FolderNode(id=parent_id, drive_id=drive_id)
                                folder_nodes[drive_id][parent_id].direct_file_count += 1
                                folder_nodes[drive_id][parent_id].direct_file_size += file_size

                        if self.config.include_file_versions and self.versions_executor:
                            self.versions_executor.submit(self._fetch_file_versions_size, drive_id, res_id, failures, drive_discovery_progress_metrics, completed_drives, total_drives)

                        if self.config.scan_encrypted_files and self.encryption_executor:
                            encryption_future = self.encryption_executor.submit(self._check_file_encryption, drive_id, res_id, file_size, failures, drive_discovery_progress_metrics, completed_drives, total_drives)
                            encryption_future.add_done_callback(
                                functools.partial(self._log_encryption_task_exception, drive_id, res_id)
                            )

                    elif "remoteItem" in curr_response:
                        drive_discovery_progress_metrics.increment("shortcutCount")
                        with self.tree_lock:
                            if parent_id:
                                if parent_id not in folder_nodes[drive_id]:
                                    folder_nodes[drive_id][parent_id] = FolderNode(id=parent_id, drive_id=drive_id)
                                folder_nodes[drive_id][parent_id].direct_shortcut_count += 1

                self.progress_update_callback(
                    "drive_discovery",
                    count=completed_drives.get_value(),
                    total_drives=total_drives,
                    **drive_discovery_progress_metrics.get_all()
                )

            for future in as_completed(futures_map.values()):
                batch_id = future_to_batch_id[future]
                responses = future.result()
                batch = batch_id_to_batch_map[batch_id]
                batch_responses_map = get_batch_responses_map(responses, self.logger)
                for req in batch:
                    req_id = req["id"]
                    if req_id in batch_responses_map:
                        resp = batch_responses_map[req_id]
                        drive_id = req["headers"]["driveId"]
                        drive_to_resp_map[drive_id] = resp
                        if (creator_completed_drives is not None
                                and is_terminal_page(resp)):
                            creator_completed_drives.add(drive_id)

                        if "body" in resp and "value" in resp["body"]:
                            has_next = "@odata.nextLink" in resp["body"]
                            local_progress_callback(resp["body"]["value"], has_next)

                        if "body" in resp and "@odata.nextLink" in resp["body"]:
                            next_url = resp["body"]["@odata.nextLink"]
                            relative_url = get_relative_url(next_url, GRAPH_BASE_URL)
                            pending_next_items.append({
                                "driveId": drive_id,
                                "url": relative_url
                            })
                        elif "body" in resp and "error" in resp["body"]:
                            failures.append({
                                "type": FailureType.FAILURE_STATUS_CODE_ERROR.name,
                                "statusCode": resp["status"],
                                "message": f"Error in fetching delta for drive {drive_id}: {resp['body']['error']['message']}"
                            })
                    else:
                        failures.append({
                            "type": FailureType.NOT_FOUND.name,
                            "statusCode": None,
                            "message": f"No response found for delta API for drive {req['headers']['driveId']}."
                        })

            while pending_next_items and not self.is_hard_stop_requested():
                batches = create_batches("{url}", pending_next_items, self.config.parallel_batches, True)

                next_futures_map: Dict[int, Future[List[Dict[str, Any]]]] = {}
                next_batch_id_to_batch_map: Dict[int, List[Dict[str, Any]]] = {}
                idx = 0
                for batch in batches:
                    next_futures_map[idx] = self.executor.submit(self.url_invoker.invoke, GRAPH_BASE_URL, batch, self.logger, self.stop_event, self.get_resource_type())
                    next_batch_id_to_batch_map[idx] = batch
                    idx += 1

                from concurrent.futures import as_completed
                future_to_batch_id = {future: bid for bid, future in next_futures_map.items()}

                new_pending_next_items = []

                for future in as_completed(next_futures_map.values()):
                    batch_id = future_to_batch_id[future]
                    responses = future.result()
                    batch = next_batch_id_to_batch_map[batch_id]
                    if creator_completed_drives is not None:
                        response_map = get_batch_responses_map(responses, self.logger)
                        for req in batch:
                            resp = response_map.get(req["id"], {})
                            if is_terminal_page(resp):
                                creator_completed_drives.add(req["headers"]["driveId"])
                    new_pending_next_items.extend(
                        process_pagination_responses(
                            batch, responses, drive_to_resp_map, "driveId", GRAPH_BASE_URL,
                            failures, False, local_progress_callback, store_responses=False
                        )
                    )

                pending_next_items = new_pending_next_items

            # Build adj_list from parent_references
            for drive_id in drive_ids:
                for child_id, parent_id in parent_references[drive_id].items():
                    if parent_id not in adj_list[drive_id]:
                        adj_list[drive_id][parent_id] = []
                    adj_list[drive_id][parent_id].append(child_id)

            del seen_ids
            del drive_to_resp_map

            return adj_list, parent_references, folder_nodes, drive_id_to_total_size, drive_id_to_buckets
        except Exception as e:
            self._log_and_fail(f"Error in _create_in_memory_tree", e, failures)
            return {}, {}, {}, {}, {}
        finally:
            if self.config.include_file_versions and hasattr(self, "versions_executor") and self.versions_executor:
                self.versions_executor.shutdown(wait=True)
            if self.config.scan_encrypted_files and hasattr(self, "encryption_executor") and self.encryption_executor:
                self.encryption_executor.shutdown(wait=True)

    def _calculate_drive_metrics(
        self, 
        drive_ids: List[str], 
        drive_id_to_adj_list: Dict[str, Dict[str, List[str]]], 
        parent_references: Dict[str, Dict[str, str]], 
        folder_nodes: Dict[str, Dict[str, FolderNode]],
        drive_id_to_buckets: Dict[str, Dict[Tuple[int, float], int]],
        failures: List[Dict[str, str]]
    ) -> Dict[str, Any]:

        batch_resource_metrics = ThreadSafeMap()

        drive_metrics = self._calculate_metrics_using_upside_down_parsing(
            drive_ids,
            drive_id_to_adj_list,
            parent_references,
            folder_nodes,
            drive_id_to_buckets,
            failures,
            batch_resource_metrics
        )

        additional_metrics = self._calculate_metrics_using_regular_parsing(
            drive_ids,
            drive_id_to_adj_list,
            parent_references,
            folder_nodes,
            failures
        )

        for drive_id, metrics in additional_metrics.items():
            if drive_id not in drive_metrics:
                drive_metrics[drive_id] = metrics
            else:
                drive_metrics[drive_id].update(metrics)
        
        return drive_metrics

    def _calculate_metrics_using_regular_parsing(
        self, 
        drive_ids: List[str], 
        drive_id_to_adj_list: Dict[str, Dict[str, List[str]]], 
        parent_references: Dict[str, Dict[str, str]], 
        folder_nodes: Dict[str, Dict[str, FolderNode]],
        failures: List[Dict[str, str]]
    ) -> Dict[str, Any]:
        roots = {}

        for drive_id in drive_ids:
            drive_roots = []
            nodes = folder_nodes.get(drive_id, {})
            parent_refs = parent_references.get(drive_id, {})
            for folder_id, node in nodes.items():
                if not node.parent_id or node.parent_id not in nodes or node.name == "root":
                    drive_roots.append(folder_id)
            roots[drive_id] = drive_roots

        active_thread_count = AtomicInt(0)
        additional_metrics = {}
        for drive_id in drive_ids:
            additional_metrics[drive_id] = {
                "folderCountExceedingDepthLimit": AtomicInt(0),
                "fileCountExceedingDepthLimit": AtomicInt(0)
            }
        
        def _bfs(drive_id, node_id, current_depth = 1):
            try:
                node = folder_nodes.get(drive_id, {}).get(node_id)
                if current_depth > self.config.max_allowed_depth:
                    additional_metrics[drive_id]["folderCountExceedingDepthLimit"].increment()
                
                # If folder is at depth D >= max_allowed_depth, direct files are at depth D + 1 > max_allowed_depth
                if current_depth >= self.config.max_allowed_depth and node:
                    if node.direct_file_count > 0:
                        additional_metrics[drive_id]["fileCountExceedingDepthLimit"].increment(node.direct_file_count)

                children = set(drive_id_to_adj_list.get(drive_id, {}).get(node_id, []))
                for child in children:
                    active_thread_count.increment()
                    self.tree_executor.submit(_bfs, drive_id, child, current_depth + 1)
            finally:
                active_thread_count.decrement()
                with self.condition:
                    self.condition.notify_all()
        
        for drive_id in drive_ids:
            nodes = folder_nodes.get(drive_id, {})
            for root in roots.get(drive_id, []):
                root_node = nodes.get(root)
                start_depth = 0 if (root_node and not root_node.parent_id) else 1
                active_thread_count.increment()
                self.tree_executor.submit(_bfs, drive_id, root, start_depth)

        while active_thread_count.get_value() > 0:
            with self.condition:
                self.condition.wait()

        for drive_id in additional_metrics:
            additional_metrics[drive_id]["folderCountExceedingDepthLimit"] = additional_metrics[drive_id]["folderCountExceedingDepthLimit"].get_value()
            additional_metrics[drive_id]["fileCountExceedingDepthLimit"] = additional_metrics[drive_id]["fileCountExceedingDepthLimit"].get_value()

        return additional_metrics

    def _calculate_metrics_using_upside_down_parsing(
        self, 
        drive_ids: List[str], 
        drive_id_to_adj_list: Dict[str, Dict[str, List[str]]], 
        parent_references: Dict[str, Dict[str, str]], 
        folder_nodes: Dict[str, Dict[str, FolderNode]],
        drive_id_to_buckets: Dict[str, Dict[Tuple[int, float], int]],
        failures: List[Dict[str, str]],
        resource_metrics: ThreadSafeMap
    ) -> Dict[str, Any]:

        drive_metrics = {}
        for drive_id in drive_ids:
            drive_metrics[drive_id] = {
                "maxEffectiveDepth": 0,
                "folderCount": 0,
                "fileCount": 0,
                "shortcutCount": 0,
                "fileSizeDistribution": {"buckets": []},
                "largeResources": []
            }

            for size_range in self.config.bucket_ranges:
                count = drive_id_to_buckets.get(drive_id, {}).get(size_range, 0)
                drive_metrics[drive_id]["fileSizeDistribution"]["buckets"].append({
                    "sizeRange": size_range,
                    "count": count
                })
        
        try:
            dependency_set = ThreadSafeSortedSet()
            resource_to_dependency_count = ThreadSafeMap()

            for drive_id in drive_ids:
                if drive_id in parent_references:
                    edges = parent_references[drive_id]
                    for folder_id, parent_id in edges.items():
                        key = (drive_id, parent_id)
                        curr_value = resource_to_dependency_count.get(key, 0)
                        resource_to_dependency_count.update(key, curr_value + 1)
                        child_key = (drive_id, folder_id)
                        if not resource_to_dependency_count.contains(child_key):
                            resource_to_dependency_count.update(child_key, 0)
                if drive_id in folder_nodes:
                    for folder_id in folder_nodes[drive_id]:
                        key = (drive_id, folder_id)
                        if not resource_to_dependency_count.contains(key):
                            resource_to_dependency_count.update(key, 0)

            active_thread_count = AtomicInt(0)

            leaves = []
            for (d_id, f_id), count in resource_to_dependency_count.get_all().items():
                if count == 0:
                    leaves.append((d_id, f_id))
                else:
                    dependency_set.add((count, (d_id, f_id)))

            for d_id, leaf_id in leaves:
                try:
                    active_thread_count.increment()
                    self.tree_executor.submit(
                        self._extract_metrics_from_subtrees, 
                        d_id,
                        leaf_id, 
                        drive_id_to_adj_list, 
                        parent_references, 
                        folder_nodes, 
                        dependency_set, 
                        resource_to_dependency_count, 
                        resource_metrics, 
                        drive_metrics, 
                        active_thread_count
                    )
                except Exception as e:
                    active_thread_count.decrement()
                    self._log_and_fail(f"Error while submitting to executor in _calculate_drive_metrics", e, failures)
            
            with self.condition:
                while active_thread_count.get_value() > 0:
                    self.condition.wait()
            
            return drive_metrics
        except Exception as e:
            self._log_and_fail(f"Error in _calculate_drive_metrics for drive {drive_ids}", e, failures)
            
        return drive_metrics
    
    def _extract_metrics_from_subtrees(
        self, 
        drive_id: str,
        folder_id: str,
        drive_id_to_adj_list: Dict[str, Dict[str, List[str]]],
        parent_references: Dict[str, Dict[str, str]],
        folder_nodes: Dict[str, Dict[str, FolderNode]],
        dependency_set: ThreadSafeSortedSet,
        resource_to_dependency_count: ThreadSafeMap,
        resource_metrics: Dict[str, Any],
        drive_metrics: Dict[str, Dict[str, Any]],
        active_thread_count: AtomicInt
    ):       
        try:
            node = folder_nodes.get(drive_id, {}).get(folder_id)

            if not node or not drive_id:
                return

            subtree_count = node.direct_file_count + node.direct_shortcut_count
            max_depth = 1 if (node.direct_file_count > 0 or node.direct_shortcut_count > 0) else 0

            if folder_id in drive_id_to_adj_list.get(drive_id, {}):
                for child_id in drive_id_to_adj_list[drive_id][folder_id]:
                    child_metrics = resource_metrics.get((drive_id, child_id), None)
                    if child_metrics:
                        subtree_count += child_metrics["subTreeCount"]
                        max_depth = max(max_depth, child_metrics["maxDepth"] + 1)

            subtree_count += 1
            node.sub_tree_count = subtree_count
            node.max_depth = max_depth

            resource_metrics.update((drive_id, folder_id), {
                "subTreeCount": subtree_count,
                "maxDepth": max_depth
            })

            self._update_drive_metrics_from_resource(node, resource_metrics.get((drive_id, folder_id), {}), drive_metrics[drive_id])

            parent_resource_id = parent_references.get(drive_id, {}).get(folder_id)

            if not parent_resource_id:
                return

            parent_key = (drive_id, parent_resource_id)
            with self.condition:
                dependency_count_of_par = resource_to_dependency_count.get(parent_key, 0)
                dependency_set.remove((dependency_count_of_par, parent_key))

                dependency_count_of_par -= 1
                resource_to_dependency_count.update(parent_key, dependency_count_of_par)

                if dependency_count_of_par > 0:
                    dependency_set.add((dependency_count_of_par, parent_key))
                else:
                    self.tree_executor.submit(
                        self._extract_metrics_from_subtrees, 
                        drive_id,
                        parent_resource_id, 
                        drive_id_to_adj_list, 
                        parent_references, 
                        folder_nodes, 
                        dependency_set, 
                        resource_to_dependency_count, 
                        resource_metrics, 
                        drive_metrics, 
                        active_thread_count
                    )
                    active_thread_count.increment()

        except Exception as e:
            self._log_and_fail(f"Error while extracting metrics from subtrees for folder {folder_id} in drive {drive_id}", e, failures)
        finally:
            active_thread_count.decrement()
            with self.condition:
                self.condition.notify_all()

    def _generate_amr_map(
        self,
        metrics: Dict[str, Any],
        subsite_to_drives: Dict[str, List[str]],
        subsite_to_top_level_site: Dict[str, str]
    ) -> List[Dict[str, Any]]:
        amr_list = []
        limit = self.config.large_resource_count_limit

        # 1. Check Top Level Sites
        for site_id, s_data in metrics["siteMetrics"].items():
            if s_data.get("siteLevel", 0) != 0:
                continue

            total_items = s_data.get("fileCount", 0) + s_data.get("folderCount", 0) + s_data.get("shortcutCount", 0)
            if total_items <= limit:
                amr_list.append({
                    "Type": ResourceType.SITE.value,
                    "URL": self.id_to_display.get(site_id, site_id),
                    "Item Count": total_items,
                    "Is Large Resource": False
                })

        def get_subsite_item_count(subsite_id):
            count = 0
            for dl_id in subsite_to_drives.get(subsite_id, []):
                dl_metric = metrics["driveMetrics"].get(dl_id, {})
                count += dl_metric.get("fileCount", 0) + dl_metric.get("folderCount", 0) + dl_metric.get("shortcutCount", 0)
            return count

        # 2. Check Subsites
        for subsite_id, dl_ids in subsite_to_drives.items():
            top_level_site = subsite_to_top_level_site.get(subsite_id, subsite_id)
            if subsite_id == top_level_site:
                continue
            
            top_level_metric = metrics["siteMetrics"].get(top_level_site, {})
            if (top_level_metric.get("fileCount", 0) + top_level_metric.get("folderCount", 0) + top_level_metric.get("shortcutCount", 0)) <= limit:
                continue

            subsite_items = get_subsite_item_count(subsite_id)
            if subsite_items <= limit:
                amr_list.append({
                    "Type": ResourceType.SUBSITE.value,
                    "URL": self.id_to_display.get(subsite_id, subsite_id),
                    "Item Count": subsite_items,
                    "Is Large Resource": False
                })

        # 3. Check DLs
        for dl_id, dl_metric in metrics["driveMetrics"].items():
            parent_subsite = None
            for s_id, dl_ids in subsite_to_drives.items():
                if dl_id in dl_ids:
                    parent_subsite = s_id
                    break
            
            if not parent_subsite:
                continue

            top_level_site = subsite_to_top_level_site.get(parent_subsite, parent_subsite)
            top_level_metric = metrics["siteMetrics"].get(top_level_site, {})
            if (top_level_metric.get("fileCount", 0) + top_level_metric.get("folderCount", 0) + top_level_metric.get("shortcutCount", 0)) <= limit:
                continue

            if parent_subsite != top_level_site:
                subsite_items = get_subsite_item_count(parent_subsite)
                if subsite_items <= limit:
                    continue

            dl_items = dl_metric.get("fileCount", 0) + dl_metric.get("folderCount", 0) + dl_metric.get("shortcutCount", 0)
            if dl_items <= limit:
                amr_list.append({
                    "Type": ResourceType.DL.value,
                    "URL": self.id_to_display.get(dl_id, dl_id),
                    "Item Count": dl_items,
                    "Is Large Resource": False
                })
            else:
                amr_list.extend(self.drive_id_to_amr_folders.get(dl_id, []))

        # 4. Incorporate Large Resources
        for resource in metrics.get("tenantLevelLargeResources", []):
            amr_list.append({
                "Type": resource.get("type"),
                "URL": resource.get("webUrl") or self.id_to_display.get(resource["id"], resource["id"]),
                "Item Count": resource.get("subTreeCount"),
                "Is Large Resource": True
            })

        # Sort by URL
        amr_list.sort(key=lambda x: x.get("URL", ""))

        return amr_list

    def _traverse_folders_for_amr(
        self,
        dl_id: str,
        adj_list: Dict[str, List[str]],
        nodes: Dict[str, FolderNode],
        amr_list: List[Dict[str, Any]]
    ):
        all_children = set()
        for children in adj_list.values():
            all_children.update(children)
        
        roots = [node_id for node_id in nodes.keys() if node_id not in all_children or (nodes[node_id].name == "root")]

        active_thread_count = AtomicInt(0)
        
        def _bfs(node_id):
            try:
                res_details = nodes.get(node_id)
                if not res_details:
                    return

                is_root = not res_details.parent_id or res_details.name == "root"
                if is_root:
                    for child in adj_list.get(node_id, []):
                        active_thread_count.increment()
                        self.tree_executor.submit(_bfs, child)
                    return

                sub_tree_count = res_details.sub_tree_count
                if sub_tree_count <= self.config.large_resource_count_limit:
                    amr_list.append({
                        "Type": "FOLDER",
                        "URL": res_details.web_url if res_details.web_url else node_id,
                        "Item Count": sub_tree_count,
                        "Is Large Resource": False
                    })
                else:
                    for child in adj_list.get(node_id, []):
                        active_thread_count.increment()
                        self.tree_executor.submit(_bfs, child)
            finally:
                active_thread_count.decrement()
                with self.condition:
                    self.condition.notify_all()

        for root in roots:
            active_thread_count.increment()
            self.tree_executor.submit(_bfs, root)

        with self.condition:
            while active_thread_count.get_value() > 0:
                self.condition.wait()

    def _update_drive_metrics_from_resource(
        self,
        node: FolderNode,
        resource_metric: Dict[str, Any],
        drive_metric: Dict[str, Any]
    ):
        with self.condition:
            if node.parent_id:
                drive_metric["maxEffectiveDepth"] = max(drive_metric["maxEffectiveDepth"], resource_metric.get("maxDepth", 0))
                drive_metric["folderCount"] += 1
            drive_metric["fileCount"] += node.direct_file_count
            drive_metric["shortcutCount"] += node.direct_shortcut_count

            if node.parent_id:
                if resource_metric.get("subTreeCount", 0) > self.config.large_resource_count_limit:
                    drive_metric["largeResources"].append({
                        "type": ResourceType.FOLDER.value,
                        "id": node.id,
                        "subTreeCount": resource_metric["subTreeCount"],
                        "Limit": self.config.large_resource_count_limit,
                        "webUrl": node.web_url
                    })
                    if node.web_url:
                        self.id_to_display[node.id] = node.web_url

    def _log_and_fail(self, message: str, e: Exception, failures: List[Dict[str, str]]):
        if self.logger:
            self.logger(f"{message}: {e}")
        failures.append({
            "type": FailureType.UNKNOWN_ERROR.name,
            "statusCode": 500,
            "message": f"{message}: {str(e)}"
        })

    def shutdown(self):
        self.executor.shutdown(wait=False)
        self.tree_executor.shutdown(wait=False)

    def _get_sites_for_users(self, email_ids: List[str], site_discovery_progress_metrics: Dict[str, Any]) -> Dict[str, str]:
        from concurrent.futures import as_completed
        import urllib.parse
        
        mail_to_top_level_site = {}
        token_data = self.url_invoker.token_manager.get_valid_token_slot(self.logger)
        token = token_data["token"]
        session = self.url_invoker.token_manager.get_session()
        headers = {"Authorization": f"Bearer {token}"}
        
        def fetch_drives_ids(email):
            try:
                encoded_email = urllib.parse.quote(str(email).strip(), safe="")
                url = f"{GRAPH_BASE_URL}/users/{encoded_email}/drives?$select=sharePointIds"
                
                attempts = 0
                max_attempts = self.config.retries + 1
                while attempts < max_attempts and not self.is_hard_stop_requested():
                    try:
                        r = session.get(url, headers=headers, timeout=(10, 60))
                        if r.status_code == 200:
                            return email, r.json()
                        elif r.status_code == 404:
                            return email, None
                        else:
                            raise Exception(f"Graph API returned status {r.status_code}")
                    except security_validators.DisallowedHostError:
                        break
                    except Exception as e:
                        attempts += 1
                        if attempts == max_attempts:
                            break
                        wait_time = min(10, max(2, self.config.backoff) ** (attempts - 1))
                        time.sleep(wait_time)
            except Exception as e:
                pass
            return email, None

        try:
            future_to_email = {self.executor.submit(fetch_drives_ids, email): email for email in email_ids}
            
            for future in as_completed(future_to_email):
                email = future_to_email[future]
                upn, response_data = future.result()
                
                if response_data and "value" in response_data:
                    site_discovery_progress_metrics["siteCount"] += 1
                    site_discovery_progress_metrics["personalSiteCount"] += 1
                    drives_list = response_data["value"]
                    for drive in drives_list:
                        sp_ids = drive.get("sharePointIds")
                        if sp_ids and "siteId" in sp_ids and "siteUrl" in sp_ids:
                            site_id = sp_ids["siteId"]
                            site_url = sp_ids["siteUrl"]
                            
                            self.id_to_display[site_id] = site_url
                            mail_to_top_level_site[upn] = site_id
                            break
                            
                    self.progress_update_callback(
                        "site_discovery",
                        count=site_discovery_progress_metrics["siteCount"],
                        personalSiteCount=site_discovery_progress_metrics["personalSiteCount"],
                        teamSiteCount=site_discovery_progress_metrics["teamSiteCount"]
                    )
        finally:
            self.url_invoker.token_manager.return_token_slot(token_data)
            
        return mail_to_top_level_site

    def _get_sites_from_urls(self, site_urls: List[str], site_discovery_progress_metrics: Dict[str, Any], failures: List[Dict[str, str]]) -> Dict[str, str]:
        from concurrent.futures import as_completed
        import urllib.parse
        
        url_to_site_id = {}
        token_data = self.url_invoker.token_manager.get_valid_token_slot(self.logger)
        token = token_data["token"]
        session = self.url_invoker.token_manager.get_session()
        headers = {"Authorization": f"Bearer {token}"}
        
        def fetch_site_id(site_url):
            try:
                validated_url = security_validators.validate_sharepoint_url(
                    site_url,
                    policy=getattr(session, "cloud_host_policy", None),
                )
                parsed = urllib.parse.urlparse(validated_url)
                hostname = (parsed.hostname or "").lower()
                path = parsed.path
                if path.endswith("/"):
                    path = path[:-1]
                
                url = f"{GRAPH_BASE_URL}/sites/{hostname}:{path}?$select=id,isPersonalSite"
                
                attempts = 0
                max_attempts = self.config.retries + 1
                while attempts < max_attempts and not self.is_hard_stop_requested():
                    try:
                        r = session.get(url, headers=headers, timeout=(10, 60))
                        if r.status_code == 200:
                            return site_url, r.json()
                        elif r.status_code == 404:
                            return site_url, None
                        else:
                            raise Exception(f"Graph API returned status {r.status_code}")
                    except security_validators.DisallowedHostError:
                        break
                    except Exception as e:
                        attempts += 1
                        if attempts == max_attempts:
                            break
                        wait_time = min(10, max(2, self.config.backoff) ** (attempts - 1))
                        time.sleep(wait_time)
            except Exception as e:
                pass
            return site_url, None

        try:
            future_to_url = {self.executor.submit(fetch_site_id, u): u for u in site_urls}
            
            for future in as_completed(future_to_url):
                site_url = future_to_url[future]
                url, response_data = future.result()
                
                if response_data and "id" in response_data:
                    site_id = response_data["id"]
                    is_personal = response_data.get("isPersonalSite", False)
                    url_to_site_id[url] = site_id
                    
                    self.site_to_metadata[site_id] = {"isPersonalSite": is_personal}
                    if is_personal:
                        site_discovery_progress_metrics["personalSiteCount"] += 1
                    else:
                        site_discovery_progress_metrics["teamSiteCount"] += 1
                    site_discovery_progress_metrics["siteCount"] += 1
                    
                    self.id_to_display[site_id] = site_url
                else:
                    failures.append({
                        "siteUrl": site_url,
                        "type": FailureType.NOT_FOUND.name,
                        "message": "Site collection not found."
                    })
                    
                self.progress_update_callback(
                    "site_discovery",
                    count=site_discovery_progress_metrics["siteCount"],
                    personalSiteCount=site_discovery_progress_metrics["personalSiteCount"],
                    teamSiteCount=site_discovery_progress_metrics["teamSiteCount"]
                )
        finally:
            self.url_invoker.token_manager.return_token_slot(token_data)
            
        return url_to_site_id
