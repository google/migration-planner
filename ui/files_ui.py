from ui.exchange_online_ui import MigrationEstimatorTool
from ui import utils as ui_utils
from ui.files_shallow import shallow_ui_helpers
from util.constants import *
from util import files_batch_planner
from datetime import timedelta, datetime
import os
import customtkinter as ctk
import time
import psutil
from tkinter import messagebox, filedialog
import threading
from util.monitoring import ResourceMonitor
from estimators.factory import EstimatorFactory
from util.enums import FailureType
from util import csv_utils
from util import local_storage
from util.scope_validator import ScopeRequirement, TEARDOWN_REMINDER
from util.scope_validator import PermissionsNotConfirmedError
from util import dependency_guard
from util import provenance
from util import run_logger
from util import security_validators
import json
import pandas as pd
import math
import re

ENCRYPTED_FILES_TOOLTIP_TEXT = (
    "Deep Scan only. Enabling this option temporarily downloads up to the "
    "first 10 KB of each file's content into memory to check RMS/MIP "
    "encryption headers and discards those bytes immediately without writing "
    "them to disk. Causes performance degradation."
)

ENCRYPTED_FILES_CONSENT_TITLE = "Data Access & Performance Consent"
ENCRYPTED_FILES_CONSENT_MSG = (
    "Enabling 'Scan for Encrypted Files (RMS/MIP)' goes beyond standard "
    "metadata-only scanning.\n\n"
    "Data Access Notice: To detect RMS/MIP protection, this tool temporarily "
    "downloads up to the first 10 KB (10,240 bytes) of each file's content "
    "into local memory to inspect encryption headers. Those bytes are "
    "discarded immediately after inspection and are never written to disk "
    "or transmitted externally.\n\n"
    "Performance Impact: This requires an additional request per file and "
    "will cause significant performance degradation. Enable this only if you "
    "need to identify RMS/MIP protected files.\n\n"
    "Do you consent to this file content inspection and wish to continue?"
)

def format_range(low, high):
  def format_boundary(kb_val):
    if kb_val >= 1024**4:
      pb = kb_val / (1024**4)
      if pb.is_integer():
        return f"{int(pb)} PB"
      return f"{pb:.2f} PB"
    elif kb_val >= 1024**3:
      tb = kb_val / (1024**3)
      if tb.is_integer():
        return f"{int(tb)} TB"
      return f"{tb:.2f} TB"
    elif kb_val >= 1024**2:
      gb = kb_val / (1024**2)
      if gb.is_integer():
        return f"{int(gb)} GB"
      return f"{gb:.2f} GB"
    elif kb_val >= 1024:
      mb = kb_val / 1024
      if mb.is_integer():
        return f"{int(mb)} MB"
      return f"{mb:.2f} MB"
    else:
      return f"{kb_val} KB"

  if low == 0:
    return f"< {format_boundary(high)}"
  elif high == float("inf"):
    return f">= {format_boundary(low)}"
  else:
    adjusted_low = low - 1 if low % 1024 == 1 else low
    return f"{format_boundary(adjusted_low)} - {format_boundary(high)}"

def get_bucket_column_header(low, high):
  return f"Files {format_range(low, high)}"


def get_total_license_count(license_metrics):
  """Returns total enabled SharePoint license units (User + Company)."""
  units = (license_metrics or {}).get("totalAllotedUnits", {})
  return int(units.get("User", 0) or 0) + int(units.get("Company", 0) or 0)


def get_license_fallback_banner_text(data):
  """Returns the dashboard warning when licenses could not be determined, else None.

  Applies to live scans and site report uploads alike: ETAs then assume the
  lowest license tier.
  """
  reason = (data.get("licenseMetrics") or {}).get("fetchError")
  if not reason:
    return None
  return (
      f"⚠️ License count could not be determined ({reason}). ETAs assume the lowest"
      " license tier (≤1,000 licenses) and may be overestimated."
  )


# Graph permissions a Files scan may use, for every sign-in of a Files run.
FILES_ALLOWED_ROLES = frozenset({
    "Sites.Read.All",
    "Sites.Selected",
    "LicenseAssignment.Read.All",
})


def required_site_scope(config):
  """Returns the Graph site permission a Files scan sign-in must carry.

  Sites.Selected is enough only when the scan reads the sites listed in a CSV.
  A tenant-wide scan needs Sites.Read.All, even if a CSV path is still filled
  in from an earlier run.
  """
  if getattr(config, "user_source", None) == "csv" and getattr(
      config, "csv_path", None
  ):
    return ScopeRequirement("Sites.Selected", alternatives=("Sites.Read.All",))
  return "Sites.Read.All"


class FileMigrationEstimatorTool(MigrationEstimatorTool):
  def __init__(self):
    try:
      self.show_eta = os.environ.get("SHOW_ETA", "true").lower() == "true"
    except:
      self.show_eta = False

    super().__init__()
    self.factory = None
    self._runtime_summary_logged = False
    # Certificates used by the current run, for the completion reminder.
    self.certificate_reminders = []
    self.pending_legacy_certificates = []
    self.certificate_local_copies_removed = False

  def setup_variables(self):
    super().setup_variables()
    self.shallow_scan = ctk.BooleanVar(value=True)
    self.include_personal_sites = ctk.BooleanVar(value=True)
    self.include_team_sites = ctk.BooleanVar(value=False)
    self.include_recycle_bin_contents = ctk.BooleanVar(value=False)
    self.include_file_versions = ctk.BooleanVar(value=False)
    self.scan_encrypted_files = ctk.BooleanVar(value=False)
    self.generate_folder_amr_map = ctk.BooleanVar(value=False)
    self.eta_max_users = ctk.IntVar(value=5000)
    self.parallel_batches = ctk.IntVar(value=5)

  def _is_valid_email(self, val):
    return isinstance(val, str) and bool(
        re.fullmatch(r'[^@\s:/\\?]+@[^@\s:/\\?#]+\.[^@\s:/\\?#]+', val)
    )

  def _is_valid_url(self, val):
    try:
      security_validators.validate_sharepoint_url(val)
      return True
    except ValueError:
      return False

  # ==========================
  # VIEW: CONFIGURATION
  # ==========================
  def build_config_view(self):
    # Clean up orphaned CTkEntry write traces on variables from any previously destroyed config view
    for attr in self.__dict__.values():
      if isinstance(attr, ctk.Variable):
        for mode, cb_name in list(attr.trace_info()):
          if "textvariable_callback" in cb_name:
            try:
              attr.trace_remove(mode, cb_name)
            except Exception:
              pass

    ui_utils.build_configuration_view(self, ctk)

    # Header
    ui_utils.build_header(self, ctk)

    # Status Line
    ui_utils.build_status_line(self, ctk)

    # Main Content
    ui_utils.build_mail_input_frame(self, ctk)

    ctk.CTkLabel(
      self.scroll_connect,
      text="Source:",
      font=FONT_BODY_BOLD,
      text_color=COLOR_TEXT_SUB,
    ).pack(anchor="w", pady=(15, 5))

    source_selection_frame = ctk.CTkFrame(
      self.scroll_connect, fg_color="transparent"
    )
    source_selection_frame.pack(fill="x", anchor="w")
    self.rb_scan_all = ctk.CTkRadioButton(
      source_selection_frame,
      text="Scan All Sites",
      variable=self.user_source,
      value="tenant",
      border_color=COLOR_TEXT_SUB,
    )
    self.rb_scan_all.pack(side="left", padx=20)
    self.rb_upload_csv = ctk.CTkRadioButton(
      source_selection_frame,
      text="Upload CSV",
      variable=self.user_source,
      value="csv",
      border_color=COLOR_TEXT_SUB,
    )
    self.rb_upload_csv.pack(side="left")
    self.btn_browse_csv = ctk.CTkButton(
      source_selection_frame,
      text="Browse",
      command=self.browse_user_csv,
      width=80,
      fg_color="transparent",
      hover_color=COLOR_SURFACE_HOVER,
      border_width=1,
      text_color=COLOR_PRIMARY,
      corner_radius=16,
    )
    self.btn_browse_csv.pack(side="left", padx=10)
    ctk.CTkLabel(
      source_selection_frame,
      textvariable=self.user_csv_path,
      text_color=COLOR_TEXT_SUB,
    ).pack(side="left")

    # Advanced Settings
    ui_utils.build_advanced_settings_frame(self, ctk)

    # Shallow Scan Toggle
    shallow_ui_helpers.build_shallow_scan_toggle(self, ctk)
    
    # Site Options
    ctk.CTkLabel(
        self.adv_frame,
        text="Site Types to Scan",
        font=FONT_BODY_BOLD,
        text_color=COLOR_TEXT_MAIN,
    ).pack(anchor="w", padx=15, pady=(10, 5))
    
    site_options_frame = ctk.CTkFrame(self.adv_frame, fg_color="transparent")
    site_options_frame.pack(fill="x", padx=15)
    
    self.cb_personal_sites = ctk.CTkCheckBox(
        site_options_frame,
        text="Personal Sites (OneDrive)",
        variable=self.include_personal_sites,
        corner_radius=4,
        fg_color=COLOR_PRIMARY,
        border_color=COLOR_TEXT_SUB,
    )
    self.cb_personal_sites.pack(side="left", padx=10)
    
    self.cb_sharepoint_sites = ctk.CTkCheckBox(
        site_options_frame,
        text="SharePoint Sites",
        variable=self.include_team_sites,
        corner_radius=4,
        fg_color=COLOR_PRIMARY,
        border_color=COLOR_TEXT_SUB,
    )
    self.cb_sharepoint_sites.pack(side="left", padx=10)

    # Additional Settings
    ctk.CTkLabel(
        self.adv_frame,
        text="Additional Settings",
        font=FONT_BODY_BOLD,
        text_color=COLOR_TEXT_MAIN,
    ).pack(anchor="w", padx=15, pady=(10, 5))

    additional_settings_frame = ctk.CTkFrame(self.adv_frame, fg_color="transparent")
    additional_settings_frame.pack(fill="x", padx=15)

    self.cb_recycle_bin = ctk.CTkCheckBox(
        additional_settings_frame,
        text="Include Recycle Bin Contents",
        variable=self.include_recycle_bin_contents,
        corner_radius=4,
        fg_color=COLOR_PRIMARY,
        border_color=COLOR_TEXT_SUB,
    )
    self.cb_recycle_bin.pack(side="left", padx=10)

    self.cb_file_versions = ctk.CTkCheckBox(
        additional_settings_frame,
        text="Include Historical File Versions in Corpus Size",
        variable=self.include_file_versions,
        corner_radius=4,
        fg_color=COLOR_PRIMARY,
        border_color=COLOR_TEXT_SUB,
    )
    self.cb_file_versions.pack(side="left", padx=10)

    self.cb_encrypted_files = ctk.CTkCheckBox(
        additional_settings_frame,
        text="Scan for Encrypted Files (RMS/MIP)",
        variable=self.scan_encrypted_files,
        corner_radius=4,
        fg_color=COLOR_PRIMARY,
        border_color=COLOR_TEXT_SUB,
    )
    self.cb_encrypted_files.pack(side="left", padx=10)
    self.cb_encrypted_files_tooltip = ui_utils.ToolTip(
        self.cb_encrypted_files, ENCRYPTED_FILES_TOOLTIP_TEXT
    )

    self.cb_depth_report = ctk.CTkCheckBox(
        additional_settings_frame,
        text="Generate Depth Report for Large Resources",
        variable=self.generate_folder_amr_map,
        corner_radius=4,
        fg_color=COLOR_PRIMARY,
        border_color=COLOR_TEXT_SUB,
    )
    self.cb_depth_report.pack(side="left", padx=10)

    shallow_ui_helpers.on_shallow_scan_toggle(self)
    
    # Concurrency settings
    ui_utils.build_concurrency_settings_slider(self, ctk, useConcurrencyHeading=True)

    # Migration Plan Options
    ui_utils.build_migration_plan_options(
        self,
        ctk,
        max_parallel_batches=7,
        parallel_batches_disclaimer=(
            "* 6 parallel batches are only supported for 15k+ licenses; "
            "7 parallel batches are only supported for 50k+ licenses."
        ),
    )

  def update_progress(self, msg):
    if isinstance(msg, str):
      self.log_msg(msg)
    elif isinstance(msg, dict):
      mtype = msg.get("type")
      if mtype == "site_discovery":
        if getattr(self, "scan_runtime_start", None) is None:
          self.scan_runtime_start = time.time()
        if not self.view_progress.winfo_viewable():
          self.show_progress_view()
        count = msg.get("count", 0)
        team_site_count = msg.get("teamSiteCount", 0)
        personal_site_count = msg.get("personalSiteCount", 0)
        list_count = msg.get("listCount", 0)
        drive_count = msg.get("driveCount", 0)
        license_count = msg.get("licenseCount", 0)
        recycle_bin_item_count = msg.get("recycleBinItemCount", 0)
        status = msg.get("status", "Scanning...")
        if "sites" in self.prog_widgets:
          widget = self.prog_widgets["sites"]["lbl"]
          bar = self.prog_widgets["sites"]["bar"]
          if status == "Fetching...":
            bar.configure(mode="indeterminate")
            bar.start()
          if widget.winfo_exists():
            text = f"Sites: {count}"
            if team_site_count > 0:
              text += f" | SharePoint Sites: {team_site_count}"
            if personal_site_count > 0:
              text += f" | Personal (OneDrive) Sites: {personal_site_count}"
            if list_count > 0:
              text += f" | Lists: {list_count}"
            if drive_count > 0:
              text += f" | Drives: {drive_count}"
            if license_count > 0:
              text += f" | Licenses: {license_count}"
            if recycle_bin_item_count > 0:
              text += f" | Recycle Bin Items: {recycle_bin_item_count}"
            widget.configure(
                text=text
            )
          if not self.spinners_active.get("sites"):
            self.spinners_active["sites"] = True
            self.animate_spinner("sites")
        if status == "Done":
          self.spinners_active["sites"] = False
          if "sites" in self.prog_widgets:
            widget_icon = self.prog_widgets["sites"]["icon"]
            if widget_icon.winfo_exists():
              widget_icon.configure(
                  text="✓", text_color=COLOR_SUCCESS
              )
            widget_bar = self.prog_widgets["sites"]["bar"]
            if widget_bar.winfo_exists():
              widget_bar.stop()
              widget_bar.configure(mode="determinate")
              widget_bar.set(1.0)
      elif mtype == "drive_discovery":
        count = msg.get("count", 0)
        failed = msg.get("failed", 0)
        folder_count = msg.get("folderCount", 0)
        file_count = msg.get("fileCount", 0)
        shortcut_count = msg.get("shortcutCount", 0)
        version_count = msg.get("versionCount", 0)
        encrypted_file_count = msg.get("encryptedFileCount", 0)
        extra_text = msg.get("extra_text", "")
        progress = msg.get("progress", None)
        status = msg.get("status", "Scanning...")
        if "drives" in self.prog_widgets:
          widget = self.prog_widgets["drives"]["lbl"]
          bar = self.prog_widgets["drives"]["bar"]
          if status == "Fetching...":
            if bar.cget("mode") != "indeterminate":
              bar.configure(mode="indeterminate")
              bar.start()
          elif progress is not None and bar.winfo_exists():
            if bar.cget("mode") == "indeterminate":
              bar.stop()
              bar.configure(mode="determinate")
            bar.set(progress)

          is_shallow = getattr(self, "val_shallow_scan", False)
          if extra_text and count == 0:
            text = extra_text
          else:
            if failed > 0 or is_shallow:
              succeeded = max(0, count - failed)
              text = f"Drives: {succeeded} succeeded | {failed} failed"
            else:
              text = f"Drives: {count}"
            if is_shallow or folder_count > 0 or file_count > 0:
              text += f" | Folders: {folder_count} | Files: {file_count}"
            if isinstance(shortcut_count, (int, float)) and shortcut_count > 0:
              text += f" | Shortcuts: {shortcut_count}"
            if version_count > 0:
              text += f" | Versions: {version_count}"
            if encrypted_file_count > 0:
              text += f" | Encrypted Files: {encrypted_file_count}"
          if widget.winfo_exists():
            widget.configure(
                text=text
            )
          if not self.spinners_active.get("drives"):
            self.spinners_active["drives"] = True
            self.animate_spinner("drives")
        if status == "Done":
          self.spinners_active["drives"] = False
          if "drives" in self.prog_widgets:
            widget_icon = self.prog_widgets["drives"]["icon"]
            if widget_icon.winfo_exists():
              widget_icon.configure(
                  text="✓", text_color=COLOR_SUCCESS
              )
            widget_bar = self.prog_widgets["drives"]["bar"]
            if widget_bar.winfo_exists():
              widget_bar.stop()
              widget_bar.configure(mode="determinate")
              widget_bar.set(1.0)
      elif mtype == "phase_status":
        source = msg.get("source")
        status = msg.get("status")
        if status == "running":
          self.spinners_active[source] = True
          self.animate_spinner(source)
        elif status == "complete":
          self.spinners_active[source] = False
          if source in self.prog_widgets:
            widget_icon = self.prog_widgets[source]["icon"]
            if widget_icon.winfo_exists():
              widget_icon.configure(
                  text="✓", text_color=COLOR_SUCCESS
              )
            widget_bar = self.prog_widgets[source]["bar"]
            if widget_bar.winfo_exists():
              if widget_bar.cget("mode") == "indeterminate":
                widget_bar.stop()
                widget_bar.configure(mode="determinate")
              widget_bar.set(1.0)
            if source == "plan_generation":
              widget_lbl = self.prog_widgets[source]["lbl"]
              if widget_lbl.winfo_exists():
                if self.show_eta:
                  plan_text = "Plan generated, please wait while we prepare the final dashboard..."
                else:
                  plan_text = "Report generated, please wait while we prepare the final dashboard..."
                widget_lbl.configure(
                    text=plan_text
                )
      elif mtype == "scan_progress":
        source = msg.get("source")
        val = msg.get("progress", 0.0)
        cumulative = msg.get("cumulative", 0)
        users_proc = msg.get("processed", 0)
        users_fail = msg.get("failed", 0)
        users_partially_failed = msg.get("partially_failed", 0)
        users_tot = msg.get("total", 0)
        entity_type = msg.get("entity_type", "Drives")
        main_part = [
            f"{entity_type}: {users_proc - users_fail - users_partially_failed} succeeded",
            f"{users_fail} failed"
        ]

        if source in self.prog_widgets:
          widget = self.prog_widgets[source]["bar"]
          if widget.winfo_exists():
            widget.set(val)
          if source == "drive_parsing":
            folder_count = msg.get("folderCount", 0)
            file_count = msg.get("fileCount", 0)
            max_depth = msg.get("maxDepth", 0)
            folder_exceeding = msg.get("folderCountExceedingDepthLimit", 0)
            file_exceeding = msg.get("fileCountExceedingDepthLimit", 0)
            
            text_parts = []
            if folder_count > 0 or file_count > 0:
                text_parts.append(f"Folders: {folder_count}")
                text_parts.append(f"Files: {file_count}")
                text_parts.append(f"Max Depth: {max_depth}")
            
            if folder_exceeding > 0 or file_exceeding > 0:
                text_parts.append(f"Folders with Depth > Limit: {folder_exceeding}")
                text_parts.append(f"Files with Depth > Limit: {file_exceeding}")
                
            skipped_folders = msg.get("skippedFolderCount", 0)
            if skipped_folders > 0:
                text_parts.append(f"Skipped Roots: {skipped_folders}")
                
            final_text = " | ".join(main_part + text_parts)
            widget_lbl = self.prog_widgets[source]["lbl"]
            if widget_lbl.winfo_exists():
                widget_lbl.configure(text=final_text)

      elif mtype == "complete":
        self.show_results_content(msg["data"])
      elif mtype == "error":
        messagebox.showerror(
            "Operation Failed", msg.get("message", "An unknown error occurred")
        )
        self.show_config_view()

  def _try_get_metrics_from_csv_report(self, config):
    if self.user_source.get() != "csv" or not config.csv_path or not os.path.exists(config.csv_path):
      return None
      
    try:
      df = pd.read_csv(config.csv_path, keep_default_na=False)
    except Exception:
      return None

    df.columns = df.columns.str.strip()

    req_cols = {
        "Subsite Count",
        "DL Count",
        "List Count",
        "Folder Count",
        "File Count",
        "Shortcut Count",
        "Folder Count > Depth Limit 100",
        "File Count > Depth Limit 100",
        "Entities with > 500k item count",
        "Corpus Size",
    }
    id_col = "Site URL/Name" if "Site URL/Name" in df.columns else ("Site Id" if "Site Id" in df.columns else ("Entity" if "Entity" in df.columns else None))
    if not id_col or not req_cols.issubset(df.columns):
      return None

    # Removed strict '/personal/' check to support SharePoint sites

    def _safe_int(val, default=0):
      num = pd.to_numeric(val, errors="coerce")
      if pd.isna(num):
        return default
      return int(num)

    def _parse_size_str(val):
      if isinstance(val, (int, float)):
        return float(val)
      s = str(val).strip()
      match = re.match(r'^([\d\.]+)\s*([A-Za-z]+)$', s)
      if not match:
        try:
          return float(s)
        except Exception:
          return 0.0
      num, unit = float(match.group(1)), match.group(2).upper()
      multipliers = {
          "PB": 1024**5, "TB": 1024**4, "GB": 1024**3,
          "MB": 1024**2, "KB": 1024, "BYTES": 1
      }
      return num * multipliers.get(unit, 1)

    na_cols = [
        "Shortcut Count",
        "Folder Count > Depth Limit 100",
        "File Count > Depth Limit 100",
    ]
    # Detection is based on CSV content only and drives display (N/A columns,
    # Failed DL Count). ETA exclusions follow the Shallow Scan toggle instead.
    is_shallow_report = (
        "Failed DL Count" in df.columns
        or any(
            df[col].astype(str).str.strip().str.upper().str.startswith("N/A").any()
            for col in na_cols
            if col in df.columns
        )
    )

    site_metrics = {}
    personal_dl_total = 0
    team_dl_total = 0
    versions_corpus_col = shallow_ui_helpers.VERSIONS_CORPUS_COL
    versions_files_col = shallow_ui_helpers.VERSIONS_FILE_COUNT_COL
    has_version_cols = versions_corpus_col in df.columns and versions_files_col in df.columns
    version_rows = 0
    version_fallback_rows = 0
    
    for _, row in df.iterrows():
      site_id = str(row[id_col]).strip()
      folder_cnt = _safe_int(row.get("Folder Count", 0))
      file_cnt = _safe_int(row.get("File Count", 0))
      shortcut_cnt = _safe_int(row.get("Shortcut Count", 0))
      res_cnt = _safe_int(
          row.get("Resource Count"),
          default=folder_cnt + file_cnt + shortcut_cnt,
      )
      dl_cnt = _safe_int(row.get("DL Count", 0))
      failed_dl_cnt = _safe_int(row.get("Failed DL Count", 0))
      
      if "/personal/" in site_id.lower():
        personal_dl_total += dl_cnt
      else:
        team_dl_total += dl_cnt
        
      site_metrics[site_id] = {
          "subsiteCount": _safe_int(row.get("Subsite Count", 0)),
          "dlCount": dl_cnt,
          "failedDlCount": failed_dl_cnt,
          "listCount": _safe_int(row.get("List Count", 0)),
          "folderCount": folder_cnt,
          "fileCount": file_cnt,
          "shortcutCount": "N/A" if is_shallow_report else shortcut_cnt,
          "folderCountExceedingDepthLimit": (
              "N/A"
              if is_shallow_report
              else _safe_int(row.get("Folder Count > Depth Limit 100", 0))
          ),
          "fileCountExceedingDepthLimit": (
              "N/A"
              if is_shallow_report
              else _safe_int(row.get("File Count > Depth Limit 100", 0))
          ),
          "largeResourceCount": _safe_int(row.get("Entities with > 500k item count", 0)),
          "totalSize": _parse_size_str(row.get("Corpus Size", 0)),
          "resourceCount": res_cnt,
      }

      if has_version_cols:
        # Optional Shallow Scan versions columns; blank/N/A rows fall back to active values.
        raw_corpus = str(row.get(versions_corpus_col, "")).strip()
        versions_files = pd.to_numeric(row.get(versions_files_col), errors="coerce")
        s_entry = site_metrics[site_id]
        if raw_corpus and not raw_corpus.upper().startswith("N/A") and not pd.isna(versions_files):
          s_entry["versionsCorpusSize"] = _parse_size_str(raw_corpus)
          s_entry["versionsEstimatedFileCount"] = int(versions_files)
          version_rows += 1
        else:
          s_entry["versionsCorpusSize"] = s_entry["totalSize"]
          s_entry["versionsEstimatedFileCount"] = file_cnt
          version_fallback_rows += 1

    self.skipped_actual_scan = True
    dl_total = personal_dl_total + team_dl_total
    
    report_metrics = {
        "isShallowScan": is_shallow_report,
        "siteMetrics": site_metrics,
        "siteCount": len(df),
        "subsiteCount": int(pd.to_numeric(df.get("Subsite Count", pd.Series([0])), errors="coerce").fillna(0).sum()),
        "personalSiteCount": len([k for k in site_metrics.keys() if "/personal/" in k.lower()]),
        "teamSiteCount": len([k for k in site_metrics.keys() if "/personal/" not in k.lower()]),
        "driveCounts": {"documentLibrary": dl_total},
        "failedDlCount": int(pd.to_numeric(df.get("Failed DL Count", pd.Series([0])), errors="coerce").fillna(0).sum()),
        "personalSiteDLCount": personal_dl_total,
        "teamSiteDLCount": team_dl_total,
        "folderCount": int(pd.to_numeric(df.get("Folder Count", pd.Series([0])), errors="coerce").fillna(0).sum()),
        "fileCount": int(pd.to_numeric(df.get("File Count", pd.Series([0])), errors="coerce").fillna(0).sum()),
        "shortcutCount": (
            "N/A"
            if is_shallow_report
            else int(pd.to_numeric(df.get("Shortcut Count", pd.Series([0])), errors="coerce").fillna(0).sum())
        ),
        "listCount": int(pd.to_numeric(df.get("List Count", pd.Series([0])), errors="coerce").fillna(0).sum()),
        "folderCountExceedingDepthLimit": (
            "N/A"
            if is_shallow_report
            else int(pd.to_numeric(df.get("Folder Count > Depth Limit 100", pd.Series([0])), errors="coerce").fillna(0).sum())
        ),
        "fileCountExceedingDepthLimit": (
            "N/A"
            if is_shallow_report
            else int(pd.to_numeric(df.get("File Count > Depth Limit 100", pd.Series([0])), errors="coerce").fillna(0).sum())
        ),
        "tenantLevelLargeResourceCount": int(pd.to_numeric(df.get("Entities with > 500k item count", pd.Series([0])), errors="coerce").fillna(0).sum()),
        "siteClassification": {site_id: "personal" if "/personal/" in site_id.lower() else "teams" for site_id in site_metrics.keys()},
        "licenseMetrics": {},
        "tenantLevelFileSizeDistribution": {},
        "tenantLevelLargeResources": [],
    }
    if version_rows > 0:
      report_metrics.update({
          "hasVersionEstimates": True,
          "versionsCorpusSize": sum(s.get("versionsCorpusSize", 0) for s in site_metrics.values()),
          "versionsEstimatedFileCount": sum(
              s.get("versionsEstimatedFileCount", 0) for s in site_metrics.values()
          ),
          "versionFallbackRows": version_fallback_rows,
      })
    return report_metrics

  def _get_license_metrics_for_report_upload(self, config, failures):
    """Fetches tenant licenses so uploaded site report ETAs use the real license tier.

    Credentials are optional for site report uploads. When they are blank,
    incomplete, invalid, lack LicenseAssignment.Read.All, or the license API
    fails, the returned metrics carry a 'fetchError' reason and ETAs fall back
    to the lowest license tier.
    """
    if not (config.tenant_id or config.client_ids or config.client_secrets):
      return {"fetchError": "no credentials provided"}
    if (
        not (config.tenant_id and config.client_ids and config.client_secrets)
        or len(config.client_ids) != len(config.client_secrets)
    ):
      return {"fetchError": "incomplete credentials"}

    self.log_msg("Fetching tenant licenses for ETA calculation...")
    try:
      manager = self.factory.get_manager()
      # For an uploaded site report this is the only sign-in of the run, so
      # it compares the token against the Files permissions as well.
      # Read from __dict__: a plain attribute lookup on a Tk widget falls
      # through to the Tcl interpreter when the attribute is not set.
      manager.authenticate_all(
          self.log_msg,
          required_scopes=["LicenseAssignment.Read.All"],
          allowed_scopes=set(FILES_ALLOWED_ROLES),
          confirm_overprivileged=self.__dict__.get("_confirm_overprivileged"),
      )
    except PermissionsNotConfirmedError:
      # The user chose to stop; execute_migration_scan ends the run.
      raise
    except ValueError as err:
      self.log_msg(f"[ERROR] License fetch skipped: {err}")
      return {"fetchError": "app is missing the LicenseAssignment.Read.All permission"}
    except Exception as err:
      self.log_msg(f"[ERROR] License fetch skipped: {err}")
      return {"fetchError": "sign-in failed; verify Tenant ID, Client ID and Client Secret"}

    # Created after sign-in so its URL invoker uses the authenticated token manager.
    estimator = self.factory.get_files_estimator(
        progress_update_callback=self.ui_update, hard_reset=True
    )
    license_metrics = estimator.get_license_metrics(failures)
    if not license_metrics.get("fetchError"):
      self.log_msg(f"Licenses fetched: {get_total_license_count(license_metrics):,}")
    return license_metrics

  def _get_input_from_csv_if_uploaded(self, config):
    if self.user_source.get() != "csv":
      return {}
      
    if not config.csv_path or not os.path.exists(config.csv_path):
      raise Exception("CSV path invalid or file not found.")
    
    df_input = pd.read_csv(config.csv_path)
    df_input.columns = df_input.columns.str.strip()
    
    include_personal = self.include_personal_sites.get()
    include_team = self.include_team_sites.get()
    
    email_ids = []
    site_urls = []

    def _get_entity_type(val):
      val = str(val).strip().lower()
      if self._is_valid_email(val):
        return "onedrive"
      elif self._is_valid_url(val):
        return "sharepoint"
      else:
        raise ValueError(f"Invalid entity type: {val}")
    
    for _, row in df_input.iterrows():
      entity = str(row["Entity"]).strip()
      row_type = _get_entity_type(entity)
      if row_type == "onedrive":
        email_ids.append(entity)
      elif row_type == "sharepoint":
        site_urls.append(entity)
        
    return {"emailIds": email_ids, "siteUrls": site_urls}

  def _get_display_name(
    self,
    id
  ):
    return self.id_to_display_name.get(id, id)

  def execute_migration_scan(self, config):
    """Orchestrates the end-to-end migration estimation scan."""
    monitor = None
    try:
      self.log_msg("--- Starting Batch Scan ---")
      self.log_msg(
          dependency_guard.format_run_log_line(
              dependency_guard.check_dependencies(use_cache=True)
          )
      )
      monitor = ResourceMonitor()
      monitor.start()
      start_time = time.time()

      # # 2. Authentication
      id_to_display = {
        "maxEffectiveDepth": "Max Effective Depth",
        "maxFolderDepth": "Max Folder Depth",
        "maxSubsiteDepth": "Max Subsite Depth",
        "subsiteCount": "Subsite Count",
        "shortcutCount": "Shortcut Count",
        "listCount": "List Count",
        "siteCount": "Site Collection Count",
        "documentLibrary": "Document Library",
        "personalDrive": "Personal Drive",
        "businessDrive": "Business Drive",
        "unknownDrive": "Unknown Drive",
        "folderCount": "Folder Count",
        "fileCount": "File Count",
        "folderCountExceedingDepthLimit": "Folder Count > Depth Limit",
        "fileCountExceedingDepthLimit": "File Count > Depth Limit",
        "tenantLevelLargeResourceCount": "Tenant Level Large Resource Count"
      }

      self.id_to_display_name = id_to_display
      # One confirmer per scan run, shared by every sign-in of the run.
      self._confirm_overprivileged = ui_utils.make_overprivilege_confirmer(
          self, self.__dict__.get("stop_scan_event")
      )
      self.factory = EstimatorFactory(
          config,
          logger=self.log_msg,
          stop_event=self.stop_scan_event,
          id_to_display_name=id_to_display,
          confirm_overprivileged=self._confirm_overprivileged,
      )
      
      self.skipped_actual_scan = False
      self._last_manifest_path = None
      self._provenance_workload = "files"
      self._last_execution_mode = "shallow_scan" if config.shallow_scan else "deep_scan"
      self._last_source = config.user_source
      self._last_scan_mode = provenance.SCAN_MODE_LIVE
      self._last_watermark = None
      file_metrics = self._try_get_metrics_from_csv_report(config)
      loaded_from_csv_report = file_metrics is not None
      if loaded_from_csv_report:
        self._last_execution_mode = "csv_recalculate"
        self._last_scan_mode = provenance.SCAN_MODE_PREFILLED_CSV_BYPASS
        self._last_watermark = provenance.UPLOADED_REPORT_WATERMARK
        self.log_msg(
            f"Scan provenance: {self._last_scan_mode} "
            f"({provenance.UPLOADED_REPORT_WATERMARK})"
        )
      failures = []
      if file_metrics is None:
        manager = self.factory.get_manager()
        manager.authenticate_all(
            self.log_msg,
            required_scopes=[required_site_scope(config)],
            allowed_scopes=set(FILES_ALLOWED_ROLES),
            confirm_overprivileged=self._confirm_overprivileged,
        )
        if config.shallow_scan:
          estimator = self.factory.get_shallow_files_estimator(
              progress_update_callback=self.ui_update, hard_reset=True
          )
        else:
          estimator = self.factory.get_files_estimator(
              progress_update_callback=self.ui_update, hard_reset=True
          )

        # Calculate resource metrics for the tenant. Progress update to be made directly in the backend.
        input_map = self._get_input_from_csv_if_uploaded(config)
        if getattr(self, "scan_runtime_start", None) is None:
          self.scan_runtime_start = time.time()
        file_metrics = estimator.calculate_resource_metrics(input_map, failures)
      else:
        if getattr(self, "scan_runtime_start", None) is None:
          self.scan_runtime_start = time.time()
        self.ui_update("site_discovery", status="Fetching...", count=0)
        file_metrics["licenseMetrics"] = self._get_license_metrics_for_report_upload(
            config, failures
        )
        estimator = self.factory.get_files_estimator(progress_update_callback=self.ui_update, hard_reset=True)
        self.ui_update(
            "site_discovery",
            status="Done",
            count=file_metrics.get("siteCount", 0),
            licenseCount=get_total_license_count(file_metrics["licenseMetrics"]),
        )
        self.ui_update(
            "drive_discovery",
            status="Done",
            count=sum(file_metrics.get("driveCounts", {}).values()),
            folderCount=file_metrics.get("folderCount", 0),
            fileCount=file_metrics.get("fileCount", 0),
            progress=1.0,
        )
        self.ui_update("scan_progress", source="drive_parsing", progress=1.0)
        self.ui_update("phase_status", source="drive_parsing", status="complete")

      license_fetch_error = (file_metrics.get("licenseMetrics") or {}).get("fetchError")
      if license_fetch_error:
        self.log_msg(
            f"[WARNING] License count could not be determined ({license_fetch_error})."
            " ETAs assume the lowest license tier (≤1,000 licenses) and may be overestimated."
        )

      self.log_msg("\n" + "=" * 60)
      self.log_msg("📊 Failures and Warnings:")
      for failure in failures:
        prefix = "[WARNING] " if failure.get("type", None) == FailureType.NOT_FOUND.name else "[ERROR] "
        self.log_msg(prefix + str(failure))

      self.log_msg("=" * 60)
      # ==========================================
      # PHASE 3: MIGRATION PLAN GENERATION
      # ==========================================
      t_plan_gen_start = time.time()
      self.ui_update("scan_progress", source="plan_generation", progress=0.5, status="running", extra_text="Calculating migration batches...")
      
      # Extract siteMetrics and build DataFrame
      site_metrics = file_metrics.get("siteMetrics", {})
      if not site_metrics:
        raise Exception("No sites were scanned successfully. Please check Azure app permissions or organization access policies.")
      if not file_metrics.get("folderCount") and site_metrics:
        file_metrics["folderCount"] = sum(
            int(s.get("folderCount", 0) or 0) for s in site_metrics.values()
        )
      if not file_metrics.get("fileCount") and site_metrics:
        file_metrics["fileCount"] = sum(
            int(s.get("fileCount", 0) or 0) for s in site_metrics.values()
        )
      if not file_metrics.get("failedDlCount") and site_metrics:
        file_metrics["failedDlCount"] = sum(
            int(s.get("failedDlCount", 0) or 0) for s in site_metrics.values()
        )
      is_shallow_mode = bool(file_metrics.get("isShallowScan"))
      if (
          getattr(self, "val_include_file_versions", False)
          and self.skipped_actual_scan
          and not file_metrics.get("hasVersionEstimates")
      ):
        self.log_msg(
            "[WARNING] 'Include Historical File Versions in Corpus Size' is enabled, but the"
            f" uploaded site report has no '{shallow_ui_helpers.VERSIONS_CORPUS_COL}' /"
            f" '{shallow_ui_helpers.VERSIONS_FILE_COUNT_COL}' values. Proceeding without"
            " file versions."
        )
        self.val_include_file_versions = False
      use_version_estimates = shallow_ui_helpers.uses_version_estimates(self, file_metrics)
      if use_version_estimates and file_metrics.get("versionFallbackRows"):
        self.log_msg(
            f"[WARNING] {file_metrics['versionFallbackRows']} site(s) in the uploaded site report"
            " have no file versions values; their current Corpus Size and File Count are"
            " used instead."
        )
      site_data = []
      for site_id, s_data in site_metrics.items():
        row_data = {
            "Site Id": site_id,
            "Subsite Count": s_data.get("subsiteCount", 0),
            "DL Count": s_data.get("dlCount", 0),
        }
        if is_shallow_mode:
          row_data["Failed DL Count"] = s_data.get("failedDlCount", 0)
        row_data.update({
            "List Count": s_data.get("listCount", 0),
            "Folder Count": s_data.get("folderCount", 0),
            "File Count": s_data.get("fileCount", 0),
            "Shortcut Count": s_data.get("shortcutCount", 0),
            "Folder Count > Depth Limit 100": s_data.get("folderCountExceedingDepthLimit", 0),
            "File Count > Depth Limit 100": s_data.get("fileCountExceedingDepthLimit", 0),
            "Entities with > 500k item count": s_data.get("largeResourceCount", 0),
            "Corpus Size": s_data.get("totalSize", 0),
            "Resource Count": s_data.get("resourceCount", 0),
        })
        if use_version_estimates:
            # Placed after Corpus Size once Resource Count is dropped on export.
            row_data[shallow_ui_helpers.VERSIONS_CORPUS_COL] = s_data.get(
                "versionsCorpusSize", s_data.get("totalSize", 0)
            )
            row_data[shallow_ui_helpers.VERSIONS_FILE_COUNT_COL] = s_data.get(
                "versionsEstimatedFileCount", s_data.get("fileCount", 0)
            )
        if getattr(self, "val_include_recycle_bin_contents", False):
            row_data["Recycle Bin Item Count"] = s_data.get("recycleBinCount", 0)
            row_data["Recycle Bin Size"] = s_data.get("recycleBinSize", 0)
        if getattr(self, "val_include_file_versions", False) and not use_version_estimates:
            row_data["Historical File Version Count"] = s_data.get("versionCount", 0)
            row_data["Historical File Version Size"] = s_data.get("versionSize", 0)
        if getattr(self, "val_scan_encrypted_files", False):
            row_data["Encrypted File Count"] = s_data.get("encryptedFileCount", 0)
            row_data["Encrypted File Size"] = s_data.get("encryptedFileSize", 0)
            
        site_data.append(row_data)
      df = pd.DataFrame(site_data)
      
      if self.show_eta:
        df_final, batches_list, total_eta, buckets = (
            shallow_ui_helpers.calculate_shallow_scan_batches(
                self, df, file_metrics.get("licenseMetrics", {})
            )
        )
        
        file_metrics["batches"] = batches_list
        file_metrics["buckets"] = buckets
        file_metrics["total_eta"] = total_eta
        file_metrics["df"] = df_final
        base_df = df_final
      else:
        base_df = df

      t_plan_gen_end = time.time()
      plan_gen_duration = t_plan_gen_end - t_plan_gen_start
      self.log_msg(
          f"[Phase 3: Migration Plan Generation] Completed in {plan_gen_duration:.2f}s"
          f" ({timedelta(seconds=int(round(plan_gen_duration)))})"
      )

      # ==========================================
      # PHASE 4: FINAL DASHBOARD PREPARATION
      # ==========================================
      t_dash_prep_start = time.time()
      if "phase_runtimes" not in file_metrics:
        file_metrics["phase_runtimes"] = {}
      file_metrics["phase_runtimes"]["plan_generation_seconds"] = plan_gen_duration
      file_metrics["phase_runtimes"]["dash_prep_start"] = t_dash_prep_start

      self.ui_update(
          "scan_progress",
          source="plan_generation",
          progress=0.66,
          status="running",
          extra_text="Generating reports..."
      )
      
      ts = datetime.now().strftime("%Y%m%d_%H%M%S")
      output_dir = local_storage.get_outputs_dir(ts)
      
      report_path = os.path.join(output_dir, f"site_report_{ts}.csv")

      monitor.stop()
      monitor.join()
      avg_cpu, max_cpu, avg_ram, max_ram = monitor.get_stats()
      total_ram_gb = psutil.virtual_memory().total / (1024**3)
      total_cpu_cores = psutil.cpu_count(logical=True)

      total_corpus = sum([s_data.get("totalSize", 0) for s_data in site_metrics.values()])
      self.log_msg("\n" + "=" * 40)
      shortcuts_summary = shallow_ui_helpers.format_stat_value(
          file_metrics.get("shortcutCount", 0)
      )
      failed_dls_log = (
          f" | Failed DLs: {file_metrics.get('failedDlCount', 0):,}"
          if is_shallow_mode
          else ""
      )
      self.log_msg(
          f"Site Collections: {file_metrics.get('siteCount', 0):,} | Subsites: {file_metrics.get('subsiteCount', 0):,} | DLs: {sum(file_metrics.get('driveCounts', {}).values()):,}{failed_dls_log} |"
          f" Folders: {file_metrics.get('folderCount', 0):,} | Files: {file_metrics.get('fileCount', 0):,} |"
          f" Shortcuts: {shortcuts_summary} | Lists: {file_metrics.get('listCount', 0):,}"
      )
      self.log_msg(f"Total Size: {self.format_size(total_corpus)}")
      self.log_msg(f"System: {total_cpu_cores} Cores, {total_ram_gb:.1f}GB RAM")
      self.log_msg(f"CPU Avg/Peak: {avg_cpu:.1f}% / {max_cpu:.1f}%")
      self.log_msg(f"RAM Avg/Peak: {avg_ram:.1f}% / {max_ram:.1f}%")
      self.log_msg("=" * 40)
      
      # Create resolved copy of DataFrame for export to CSV and batches
      df_output = base_df.copy()
      original_site_ids = df_output["Site Id"].copy()
      df_output["Site Id"] = df_output["Site Id"].apply(self._get_display_name)
      df_output["Corpus Size"] = df_output["Corpus Size"].apply(self.format_size)
      if shallow_ui_helpers.VERSIONS_CORPUS_COL in df_output.columns:
        df_output[shallow_ui_helpers.VERSIONS_CORPUS_COL] = df_output[
            shallow_ui_helpers.VERSIONS_CORPUS_COL
        ].apply(self.format_size)
      if "Recycle Bin Size" in df_output.columns:
        df_output["Recycle Bin Size"] = df_output["Recycle Bin Size"].apply(self.format_size)
      if "Historical File Version Size" in df_output.columns:
        df_output["Historical File Version Size"] = df_output["Historical File Version Size"].apply(self.format_size)
      if "Encrypted File Size" in df_output.columns:
        df_output["Encrypted File Size"] = df_output["Encrypted File Size"].apply(self.format_size)
      df_output.rename(columns={"Site Id": "Site URL/Name"}, inplace=True)
      if "Resource Count" in df_output.columns:
        df_output.drop(columns=["Resource Count"], inplace=True)
      
      csv_utils.safe_to_csv(df_output, report_path, index=False)
      local_storage.restrict_file_permissions(report_path)
      if "creatorCountReport" in file_metrics:
        try:
          from util.creator_counts import write_creator_report
          creator_report = file_metrics["creatorCountReport"]
          coverage = creator_report["coverage"]
          prefix = "[WARNING] " if coverage["status"] == "partial" else ""
          self.log_msg(
              f"{prefix}Creator counts: {coverage['status']}; "
              f"drives completed {coverage['completed_drives']:,}/{coverage['discovered_drives']:,}; "
              f"observed items {coverage['observed_items']:,}; "
              f"items with user GUIDs {coverage['items_with_user_guid']:,}; "
              f"items with resolved user emails {coverage['items_with_user_email']:,}."
          )
          if coverage["unresolved_user_items"] or coverage["non_user_or_unknown_items"]:
            self.log_msg(
                f"[WARNING] Creator CSV retains {coverage['unresolved_user_items']:,} "
                "items without resolved user emails and "
                f"{coverage['non_user_or_unknown_items']:,} non-user or unknown items "
                "under labeled rows; combined rows may represent multiple creators."
            )
          if coverage["status"] == "partial":
            self.log_msg("[WARNING] Creator counts are incomplete; do not treat them as tenant-wide totals.")
          creator_path = write_creator_report(output_dir, creator_report, ts)
          local_storage.restrict_file_permissions(creator_path)
          self.log_msg(f"Creator count report exported to: {creator_path}")
        except Exception as e:
          self.log_msg(f"[WARNING] Could not export creator count report: {e}")
      
      batches_dir = local_storage.ensure_private_dir(
          os.path.join(output_dir, "suggested_batches")
      )

      # Export AMR map if available
      if "folderAmrBatchSplit" in file_metrics and file_metrics["folderAmrBatchSplit"]:
          amr_path = os.path.join(batches_dir, "depth_report.csv")
          amr_df = pd.DataFrame(file_metrics["folderAmrBatchSplit"])
          csv_utils.safe_to_csv(amr_df, amr_path, index=False)
          local_storage.restrict_file_permissions(amr_path)
          self.log_msg(f"Depth report exported to: {amr_path}")
      
      def _build_entity_export(rows):
        mapping = file_metrics.get("siteIdToMail")
        if mapping:
          row_orig_ids = original_site_ids.loc[rows.index]
          entities = row_orig_ids.map(mapping).fillna(rows["Site URL/Name"])
          return pd.DataFrame({"Entity": entities})
        return rows[["Site URL/Name"]].rename(columns={"Site URL/Name": "Entity"})

      if "Suggested Batch" in df_output.columns:
        unique_batches = df_output["Suggested Batch"].dropna().unique()
        for batch in unique_batches:
          if not batch:
            continue
          batch_data = df_output[df_output["Suggested Batch"] == batch].copy()
          batch_export = _build_entity_export(batch_data)
          safe_name = batch.replace(" ", "")
          batch_path = os.path.join(batches_dir, f"{safe_name}.csv")
          csv_utils.safe_to_csv(batch_export, batch_path, index=False)
          local_storage.restrict_file_permissions(batch_path)

      # Sites with >500k-item entities are planned into regular batches above and
      # additionally listed here, since those entities must be split before migration.
      deep_scan_mask = shallow_ui_helpers.get_deep_scan_recommended_mask(self, df_output)
      if deep_scan_mask.any():
        deep_scan_path = os.path.join(
            batches_dir, shallow_ui_helpers.DEEP_SCAN_RECOMMENDED_FILENAME
        )
        csv_utils.safe_to_csv(
            _build_entity_export(df_output[deep_scan_mask]),
            deep_scan_path,
            index=False,
        )
        local_storage.restrict_file_permissions(deep_scan_path)
        self.log_msg(f"Deep Scan recommended sites exported to: {deep_scan_path}")

      if loaded_from_csv_report:
        exec_mode = "csv_recalculate"
        scan_mode = provenance.SCAN_MODE_PREFILLED_CSV_BYPASS
        watermark = provenance.UPLOADED_REPORT_WATERMARK
      elif is_shallow_mode:
        exec_mode = "shallow_scan"
        scan_mode = provenance.SCAN_MODE_LIVE
        watermark = None
      else:
        exec_mode = "deep_scan"
        scan_mode = provenance.SCAN_MODE_LIVE
        watermark = None
      self._last_execution_mode = exec_mode
      self._last_scan_mode = scan_mode
      self._last_watermark = watermark
      file_metrics["scan_mode"] = scan_mode
      if watermark:
        file_metrics["watermark"] = watermark
      try:
        self._last_manifest_path = provenance.write_provenance_manifest(
            output_dir,
            workload="files",
            execution_mode=exec_mode,
            source=config.user_source,
            scan_mode=scan_mode,
            watermark=watermark,
        )
        self.log_msg(
            "Provenance manifest written to:"
            f" {os.path.join(output_dir, provenance.MANIFEST_FILENAME)}"
        )
      except Exception as manifest_err:  # pylint: disable=broad-except
        # Provenance is a support signal only; never fail a completed scan over it.
        self.log_msg(f"[WARNING] Could not write provenance manifest: {manifest_err}")
      
      self.log_msg(TEARDOWN_REMINDER)
      for reminder_line in shallow_ui_helpers.certificate_reminder_lines(self):
        self.log_msg(reminder_line)
      self.ui_update("phase_status", source="plan_generation", status="complete")
      time.sleep(2)
      self.ui_update("complete", data=file_metrics)

    except PermissionsNotConfirmedError as e:
      # The user answered No to the extra-permissions question: end the scan
      # with that message, without a traceback or a report.
      self.log_msg(str(e))
      self.ui_update("error", message=str(e))
    except Exception as e:
      self.log_msg(f"Process failed: {e}")
      self.ui_update("error", message=str(e))
    finally:
      if monitor is not None:
        monitor.stop()
      shallow_ui_helpers.close_scan_certificate_manager(self)
    
  # ==========================
  # VIEW: PROGRESS
  # ==========================
  def build_progress_view(self):
    super().build_progress_view()

  def show_progress_view(self):
    self.view_config.pack_forget()
    self.view_results.pack_forget()
    self.view_progress.pack(fill="both", expand=True)

    self._clear_log_footer_controls()

    self.btn_action_secondary.pack_forget()
    self.btn_action_primary.configure(
        text="Stop scan",
        command=self.stop_scan_logic,
        fg_color=COLOR_ERROR,
        hover_color=COLOR_ERROR_HOVER,
        width=180,
    )
    self.btn_action_primary.pack(side="right", padx=25, pady=15)

    self._mount_export_log_controls()

  def stop_scan_logic(self):
    self.btn_action_primary.configure(state="disabled", text="Stopping scan...")
    self.stop_scan_event.set()
    self.log_msg("Scan Stopped.")




  # ==========================
  # VIEW: RESULTS
  # ==========================
  def build_results_view(self):
    super().build_results_view()

  def calculate_migration_batches(self, df, licenseMetrics):
    """Plans migration batches using the P90-tail algorithm.

    1. Compute each site's ETA and sort sites in descending ETA order.
    2. Sites with ETA strictly above the P90 ETA form the tail. They are grouped
       n_tail = clamp(floor(tail / lanes), 1, k) at a time, where k is set by
       license tier (<=1,000 -> 1, 1,001-5,000 -> 2, >5,000 -> 3), and greedily
       assigned to the least-loaded lane as orange "P90" batches (merged per
       lane while <= the max sites per batch).
    3. Remaining sites are greedily assigned site by site to the least-loaded
       lane, then cut into batches of up to the max sites per batch in
       descending ETA order.

    See util/files_batch_planner.py for the lane/batch planning details.
    """
    # Ensure numeric columns
    if "Resource Count" not in df.columns:
      df["Resource Count"] = 0
    else:
      df["Resource Count"] = pd.to_numeric(df["Resource Count"], errors="coerce").fillna(0)

    if "Corpus Size" not in df.columns:
      df["Corpus Size"] = 0
    else:
      df["Corpus Size"] = pd.to_numeric(df["Corpus Size"], errors="coerce").fillna(0)

    num_lanes = max(1, int(self.val_parallel_batches))
    max_sites_per_batch = max(1, int(self.val_eta_max_users))

    def _get_qps_from_license_count():
      # Calculate number of licenses required
      is_sp = getattr(self, "val_include_team_sites", False)
      base_qps = 4.4 if is_sp else 4.8

      license_count = (
          licenseMetrics.get("totalAllotedUnits", {}).get("User", 0)
          + licenseMetrics.get("totalAllotedUnits", {}).get("Company", 0)
      )

      if license_count <= 1000:
        qps = base_qps
      elif license_count <= 5000:
        qps = base_qps * 2
      elif license_count <= 15000:
        qps = base_qps * 3
      elif license_count <= 50000:
        qps = base_qps * 4
      else:
        qps = base_qps * 5

      return qps * 0.8

    estimator = self.factory.get_files_estimator()
    qps_limit = _get_qps_from_license_count()
    has_enc_files = "Encrypted File Count" in df.columns
    has_enc_size = "Encrypted File Size" in df.columns

    def _eta_from_totals(total_size, total_files, total_enc_files=0, total_enc_size=0.0):
      data = {
          "items": [{
              "size": total_size,
              "files": total_files,
              "encrypted_files": total_enc_files,
              "encrypted_size": total_enc_size,
          }],
          "FILES_GLOBAL_COUNT_LIMIT": qps_limit,
          "FILES_GLOBAL_CORPUS_SIZE_LIMIT": FILES_GLOBAL_CORPUS_SIZE_LIMIT,
      }
      return estimator.calculate_migration_eta(data)

    # 1. Per-site ETA, then sort sites in descending ETA order (stable on ties)
    rows = [row for _, row in df.iterrows()]
    sizes = [row.get("Corpus Size", 0) for row in rows]
    files = [int(row.get("File Count", 0)) for row in rows]
    enc_files = [int(row.get("Encrypted File Count", 0)) if has_enc_files else 0 for row in rows]
    enc_sizes = [float(row.get("Encrypted File Size", 0)) if has_enc_size else 0.0 for row in rows]
    etas = [
        _eta_from_totals(sizes[i], files[i], enc_files[i], enc_sizes[i])
        for i in range(len(rows))
    ]
    order = sorted(range(len(rows)), key=lambda i: etas[i], reverse=True)

    df_sorted_base = df.iloc[order].copy()
    sizes = [sizes[i] for i in order]
    files = [files[i] for i in order]
    enc_files = [enc_files[i] for i in order]
    enc_sizes = [enc_sizes[i] for i in order]
    sorted_etas = [etas[i] for i in order]

    def _positions_eta(positions):
      return _eta_from_totals(
          sum(sizes[p] for p in positions),
          sum(files[p] for p in positions),
          sum(enc_files[p] for p in positions),
          sum(enc_sizes[p] for p in positions),
      )

    # 2-3. P90 tail batches + greedy lane assignment of remaining sites.
    # n_tail is capped by license tier (k): <=1,000 -> 1, 1,001-5,000 -> 2, >5,000 -> 3.
    max_tail_group_size = files_batch_planner.get_max_tail_group_size(
        get_total_license_count(licenseMetrics)
    )
    plan = files_batch_planner.plan_p90_lanes(
        sorted_etas,
        num_lanes,
        max_sites_per_batch,
        list(zip(sizes, files, enc_files, enc_sizes)),
        lambda totals: _eta_from_totals(*totals),
        max_tail_group_size,
    )

    def _build_batch(positions, is_p90):
      subset = df_sorted_base.iloc[positions]
      batch = {
          "sites": len(subset),
          "dl_count": int(subset["DL Count"].sum()) if "DL Count" in subset.columns else 0,
          "resource_count": int(subset["Resource Count"].sum()),
          "folder_count": int(subset["Folder Count"].sum()) if "Folder Count" in subset.columns else 0,
          "file_count": int(subset["File Count"].sum()) if "File Count" in subset.columns else 0,
          "shortcut_count": int(subset["Shortcut Count"].sum()) if "Shortcut Count" in subset.columns else 0,
          "corpus_size": float(subset["Corpus Size"].sum()) if "Corpus Size" in subset.columns else 0.0,
          "eta": _positions_eta(positions),
          "df_subset": subset,
          "is_p90": is_p90,
      }
      if is_p90:
        batch["color"] = COLOR_P90_BATCH
        batch["text_color"] = COLOR_P90_BATCH_TEXT
        batch["legend"] = "P90 (largest sites) batches"
      return batch

    buckets = []
    for lane_idx, lane_batches in enumerate(plan.lanes):
      if not lane_batches:
        continue
      chunks = [_build_batch(positions, is_p90) for positions, is_p90 in lane_batches]
      buckets.append({
          "id": lane_idx + 1,
          "total": sum(c["eta"] for c in chunks),
          "batches": chunks,
      })

    # 4. Consolidation & Naming (numbered by proposed start time)
    total_eta = max(b["total"] for b in buckets) if buckets else 0

    all_chunks_with_time = []
    for b_idx, b in enumerate(buckets):
      current_time = 0.0
      for chunk in b["batches"]:
        chunk["start_time"] = current_time
        chunk["bucket_idx"] = b_idx
        current_time += chunk["eta"]
        all_chunks_with_time.append(chunk)

    all_chunks_with_time.sort(key=lambda x: (x["start_time"], x["bucket_idx"]))

    final_batches_list = []
    for i, chunk in enumerate(all_chunks_with_time):
      chunk["name"] = f"Batch {i+1}"
      final_batches_list.append(chunk)

    num_p90_batches = sum(1 for c in final_batches_list if c["is_p90"])
    self.log_msg(
        f"[Batch Planning] {len(rows):,} sites | P90 ETA threshold:"
        f" {self.format_eta(plan.p90_threshold)} | P90 sites: {plan.tail_count:,}"
        f" (n_tail={plan.tail_group_size}, k={max_tail_group_size}) | {num_lanes} lanes | Generated"
        f" {len(final_batches_list)} batches ({num_p90_batches} P90) | Total ETA:"
        f" {self.format_eta(total_eta)}"
    )

    df_final = df_sorted_base.copy()
    site_to_batch = {}
    for chunk in final_batches_list:
      batch_name = chunk["name"]
      for site_id in chunk["df_subset"]["Site Id"]:
        site_to_batch[site_id] = batch_name
    df_final["Suggested Batch"] = df_final["Site Id"].map(
        lambda sid: site_to_batch.get(sid, "")
    )

    return df_final, final_batches_list, total_eta, buckets

  def format_metric(self, value):
    if isinstance(value, str):
      return value
    return super().format_metric(value)

  def format_size(self, size_in_bytes):
    if isinstance(size_in_bytes, str):
      return size_in_bytes
    if size_in_bytes >= 1024**5:
      return f"{size_in_bytes / (1024**5):.2f} PB"
    elif size_in_bytes >= 1024**4:
      return f"{size_in_bytes / (1024**4):.2f} TB"
    elif size_in_bytes >= 1024**3:
      return f"{size_in_bytes / (1024**3):.2f} GB"
    elif size_in_bytes >= 1024**2:
      return f"{size_in_bytes / (1024**2):.2f} MB"
    elif size_in_bytes >= 1024:
      return f"{size_in_bytes / 1024:.2f} KB"
    else:
      return f"{size_in_bytes} Bytes"

  def create_batch_bar(self, parent, batch, max_eta):
    f = ctk.CTkFrame(parent, fg_color="transparent")
    f.pack(fill="x", padx=20, pady=8)
    
    sites_str = self.format_metric(batch.get("sites", 0))
    dl_count = self.format_metric(batch.get("dl_count", 0))
    folders_str = self.format_metric(batch.get("folder_count", 0))
    files_str = self.format_metric(batch.get("file_count", 0))
    shortcuts_str = self.format_metric(batch.get("shortcut_count", 0))
    size_str = self.format_size(batch.get("corpus_size", 0))
    
    info = (
        f"{batch['name']} - {sites_str} 🏢  |  {dl_count} 📦  |  {folders_str} 📁  |  {files_str} 📄  |  {shortcuts_str} 🔗  |  {size_str} 💾"
    )
    ctk.CTkLabel(
        f,
        text=info,
        width=350,
        anchor="w",
        font=FONT_BODY_MEDIUM,
        text_color=COLOR_TEXT_MAIN,
    ).pack(side="left")

    if max_eta > 0:
      pixel_width = int((batch["eta"] / max_eta) * 350)
    else:
      pixel_width = 0

    w_width = max(20, pixel_width)

    bar = ctk.CTkFrame(
        f,
        width=w_width,
        height=16,
        fg_color=batch.get("color", COLOR_BATCH_BAR),
        corner_radius=8,
    )
    bar.pack(side="left", padx=10)
    ctk.CTkLabel(
        f,
        text=self.format_eta(batch["eta"]),
        font=FONT_BODY_BOLD,
        text_color=COLOR_TEXT_MAIN,
    ).pack(side="left")

  def show_results_content(self, data):
    try:
      self.last_scan_data = data
      self.view_config.pack_forget()
      self.view_progress.pack_forget()

      for w in self.view_results.winfo_children():
        w.destroy()

      # Data Corpus Report Header
      ctk.CTkLabel(
          self.view_results,
          text="Data Corpus Report",
          font=FONT_HEADER_SMALL,
          text_color=COLOR_TEXT_MAIN,
      ).pack(anchor="w", padx=10, pady=(10, 0))
      ctk.CTkLabel(
          self.view_results,
          text="Review the analyzed data.",
          font=FONT_BODY_MEDIUM,
          text_color=COLOR_TEXT_SUB,
      ).pack(anchor="w", padx=10, pady=(0, 5))

      include_recycle = getattr(self, "val_include_recycle_bin_contents", False)

      note_parts = []
      if include_recycle:
          note_parts.append("Recycle Bin contents")

      if note_parts:
          note_text = f"Note: {' and '.join(note_parts)} are accounted for in Corpus Size calculations but will not be migrated."
          ctk.CTkLabel(
              self.view_results,
              text=note_text,
              font=FONT_BODY_BOLD,
              text_color=COLOR_TEXT_MAIN,
          ).pack(anchor="w", padx=10, pady=(0, 10))

      if data.get("scan_mode") == provenance.SCAN_MODE_PREFILLED_CSV_BYPASS:
          ui_utils.render_unverified_input_banner(
              self.view_results,
              ctk,
              watermark_text=data.get(
                  "watermark", provenance.UPLOADED_REPORT_WATERMARK
              ),
          )

      rec_text = shallow_ui_helpers.get_large_resource_banner_text(self, data)
      if rec_text:
          ctk.CTkLabel(
              self.view_results,
              text=rec_text,
              font=FONT_BODY_BOLD,
              text_color=COLOR_TEXT_MAIN,
              justify="left",
          ).pack(anchor="w", padx=10, pady=(0, 10))

      license_text = get_license_fallback_banner_text(data) if self.show_eta else None
      if license_text:
          ctk.CTkLabel(
              self.view_results,
              text=license_text,
              font=FONT_BODY_BOLD,
              text_color=COLOR_TEXT_MAIN,
              justify="left",
          ).pack(anchor="w", padx=10, pady=(0, 10))

      shallow_ui_helpers.build_certificate_reminder_banner(
          self, self.view_results, ctk
      )

      # Cards for simple metrics
      card_frame = ctk.CTkFrame(self.view_results, fg_color="transparent")
      card_frame.pack(fill="x", pady=10)

      use_version_estimates = shallow_ui_helpers.uses_version_estimates(self, data)
      if use_version_estimates:
        versions_corpus = data.get("versionsCorpusSize") or sum(
            entry.get("versionsCorpusSize", 0) for entry in data.get("siteMetrics", {}).values()
        )
        self.create_stat_card(card_frame, "Total Corpus Size\n(incl. Versions)", f"{self.format_size(versions_corpus)}", "🏢")
      else:
        self.create_stat_card(card_frame, "Total Corpus Size", f"{self.format_size(sum([entry.get('totalSize', 0) for entry in data.get('siteMetrics', {}).values()]))}", "🏢")
      if getattr(self, "val_include_recycle_bin_contents", False):
        self.create_stat_card(card_frame, "Total Recycle Bin Size", f"{self.format_size(sum([entry.get('recycleBinSize', 0) for entry in data.get('siteMetrics', {}).values()]))}", "🗑️")
        self.create_stat_card(card_frame, "Total Recycle Bin Item Count", f"{sum([entry.get('recycleBinCount', 0) for entry in data.get('siteMetrics', {}).values()]):,}", "🗑️")
      if getattr(self, "val_include_file_versions", False) and not use_version_estimates:
        self.create_stat_card(card_frame, "Total Historical File Version Size", f"{self.format_size(sum([entry.get('versionSize', 0) for entry in data.get('siteMetrics', {}).values()]))}", "📄")
        self.create_stat_card(card_frame, "Total Historical File Version Count", f"{sum([entry.get('versionCount', 0) for entry in data.get('siteMetrics', {}).values()]):,}", "📄")
      self.create_stat_card(card_frame, "Site Collection\nCount", f"{data.get('siteCount'):,}", "🏢")
      self.create_stat_card(card_frame, "Subsite Count", f"{data.get('subsiteCount'):,}", "🏢")
      self.create_stat_card(card_frame, "Document\nLibrary Count", f"{sum(data.get('driveCounts', {}).values()):,}", "📁")
      if data.get("isShallowScan"):
        failed_dl_count = data.get("failedDlCount", 0)
        if not failed_dl_count and data.get("siteMetrics"):
          failed_dl_count = sum(
              int(s.get("failedDlCount", 0) or 0)
              for s in data["siteMetrics"].values()
          )
        self.create_stat_card(
            card_frame,
            "Failed Document\nLibrary Count",
            f"{failed_dl_count:,}",
            "⚠️",
        )
      folder_count = data.get("folderCount", 0)
      if not folder_count and data.get("siteMetrics"):
        folder_count = sum(int(s.get("folderCount", 0) or 0) for s in data["siteMetrics"].values())
      file_count = data.get("fileCount", 0)
      if not file_count and data.get("siteMetrics"):
        file_count = sum(int(s.get("fileCount", 0) or 0) for s in data["siteMetrics"].values())
      self.create_stat_card(card_frame, "Folder Count", f"{folder_count:,}", "📁")
      self.create_stat_card(card_frame, "File Count", f"{file_count:,}", "📄")
      if use_version_estimates:
        versions_files = data.get("versionsEstimatedFileCount") or sum(
            int(entry.get("versionsEstimatedFileCount", 0) or 0)
            for entry in data.get("siteMetrics", {}).values()
        )
        self.create_stat_card(card_frame, "Estimated Files\n(incl. Versions)", f"{int(versions_files):,}", "📄")
      if getattr(self, "val_scan_encrypted_files", False):
        self.create_stat_card(card_frame, "Total Encrypted\nFile Count", f"{sum([entry.get('encryptedFileCount', 0) for entry in data.get('siteMetrics', {}).values()]):,}", "🔒")
        self.create_stat_card(card_frame, "Total Encrypted\nFile Size", f"{self.format_size(sum([entry.get('encryptedFileSize', 0) for entry in data.get('siteMetrics', {}).values()]))}", "🔒")
      self.create_stat_card(card_frame, "Shortcut Count", shallow_ui_helpers.format_stat_value(data.get('shortcutCount', 0)), "🔗")
      self.create_stat_card(card_frame, "List Count", f"{data.get('listCount', 0):,}", "🗃️")
      self.create_stat_card(card_frame, "Folder count beyond\ndepth limit 100", shallow_ui_helpers.format_stat_value(data.get('folderCountExceedingDepthLimit', 0)), "📁")
      self.create_stat_card(card_frame, "File count beyond\ndepth limit 100", shallow_ui_helpers.format_stat_value(data.get('fileCountExceedingDepthLimit', 0)), "📄")
      self.create_stat_card(card_frame, "Large Resource Count\n(Entities with >500k items)", f"{data.get('tenantLevelLargeResourceCount', 0):,}", "📄")

      if self.show_eta:
        # Timeline
        ctk.CTkLabel(
            self.view_results,
            text="Timeline Estimates",
            font=FONT_HEADER_SMALL,
            text_color=COLOR_TEXT_MAIN,
        ).pack(anchor="w", padx=10, pady=(20, 5))
        ctk.CTkLabel(
            self.view_results,
            text=(
                "Projected migration timeline based on the proposed execution"
                " plan."
            ),
            font=FONT_BODY_MEDIUM,
            text_color=COLOR_TEXT_SUB,
        ).pack(anchor="w", padx=10, pady=(0, 10))

      # Total Footer (Estimated Time & Total Scan Runtime)
      foot = ctk.CTkFrame(self.view_results, fg_color="transparent")
      foot.pack(fill="x", pady=10)
      if self.show_eta:
        self.create_summary_box(
            foot, self.format_eta(data["total_eta"]), "Estimated Time"
        )

      runtime_box = ctk.CTkFrame(
          foot,
          fg_color=COLOR_SURFACE,
          height=90,
          corner_radius=12,
          border_color=COLOR_OUTLINE_LIGHT,
          border_width=1,
      )
      runtime_box.pack(side="left", padx=10, expand=True, fill="x")
      self.lbl_scan_runtime_val = ctk.CTkLabel(
          runtime_box,
          text=data.get("total_runtime", "0:00:00"),
          font=FONT_HEADER_MEDIUM,
          text_color=COLOR_TEXT_MAIN,
      )
      self.lbl_scan_runtime_val.pack(pady=(20, 0))
      ctk.CTkLabel(
          runtime_box,
          text="Total Scan Runtime",
          font=FONT_BODY_MEDIUM,
          text_color=COLOR_TEXT_SUB,
      ).pack(pady=(0, 20))

      # Container for Paginated Content
      self.paginated_frame = ctk.CTkFrame(
          self.view_results, fg_color="transparent"
      )
      self.paginated_frame.pack(fill="x", expand=True)

      # File Size Distribution
      dist_data = data.get("tenantLevelFileSizeDistribution", data.get("fileSizeDistribution"))
      if dist_data and not data.get("isShallowScan"):
          ctk.CTkLabel(
              self.view_results,
              text="File Size Distribution",
              font=FONT_HEADER_SMALL,
              text_color=COLOR_TEXT_MAIN,
          ).pack(anchor="w", padx=10, pady=(20, 5))
          
          dist_frame = ctk.CTkFrame(self.view_results, fg_color=COLOR_SURFACE, corner_radius=12, border_color=COLOR_OUTLINE_LIGHT, border_width=1)
          dist_frame.pack(fill="x", padx=10, pady=5)
          
          buckets = dist_data.get("Buckets", dist_data.get("buckets", []))
          
          # Header Row
          header_frame = ctk.CTkFrame(dist_frame, fg_color="transparent")
          header_frame.pack(fill="x", padx=15, pady=(10, 5))
          ctk.CTkLabel(header_frame, text="Range", font=FONT_BODY_BOLD, text_color=COLOR_TEXT_MAIN, width=200, anchor="w").pack(side="left")
          ctk.CTkLabel(header_frame, text="Count", font=FONT_BODY_BOLD, text_color=COLOR_TEXT_MAIN, width=150, anchor="w").pack(side="left")
          
          # Data Rows
          for bucket in buckets:
              range_vals = bucket.get("sizeRange", (0, 0))
              range_str = format_range(range_vals[0], range_vals[1])
              file_ids = bucket.get("fileIDs", [])
              count = bucket.get("count", len(file_ids))
              
              row_frame = ctk.CTkFrame(dist_frame, fg_color="transparent")
              row_frame.pack(fill="x", padx=15, pady=3)
              
              ctk.CTkLabel(row_frame, text=range_str, font=FONT_BODY_MEDIUM, text_color=COLOR_TEXT_SUB, width=200, anchor="w").pack(side="left")
              ctk.CTkLabel(row_frame, text=f"{count:,}", font=FONT_BODY_MEDIUM, text_color=COLOR_TEXT_SUB, width=150, anchor="w").pack(side="left")

      # Resources
      ctk.CTkLabel(
          self.view_results,
          text="RESOURCES",
          font=FONT_BODY_BOLD,
          text_color=COLOR_TEXT_SUB,
      ).pack(anchor="w", padx=10, pady=(10, 10))

      res_frame = ctk.CTkFrame(self.view_results, fg_color="transparent")
      res_frame.pack(fill="x", pady=0)
      res_frame.grid_columnconfigure(0, weight=1)
      res_frame.grid_columnconfigure(1, weight=1)

      # Disclaimer
      disclaimer = (
          "* The estimations provided by this tool are calculated projections"
          " intended for preliminary planning only. Actual migration timelines"
          " (ETAs) and batch execution may vary based on, for example,"
          " real-time network conditions, source/target throttling policies,"
          " migration configurations, and the volume of delta migrations. The"
          " estimations do not constitute a performance guarantee or a binding"
          " service level agreement (SLA)."
      )
      ctk.CTkLabel(
          self.view_results,
          text=disclaimer,
          font=FONT_BODY_SMALL,
          text_color=COLOR_TEXT_SUB,
          wraplength=800,
          justify="left",
      ).pack(anchor="w", padx=10, pady=(10, 20))

      self.create_resource_card(
          res_frame,
          0,
          "🚀",
          "Data migration (New)",
          "Our new migration platform for enterprise - totally free.",
          "Learn more",
          "https://support.google.com/a/answer/14012274?hl=en&ref_topic=14012345&sjid=3864823775656113447-NC",
      )
      self.create_resource_card(
          res_frame,
          1,
          "☑️",
          "Best Practices Guide",
          "Essential tips for a smooth transition to Google Workspace.",
          "Read guide",
          "https://support.google.com/a/topic/14012345?hl=en&ref_topic=13002773&sjid=3864823775656113447-NC",
      )

      self.view_results.pack(fill="both", expand=True)

      # Footer Config
      self.btn_action_primary.pack_forget()
      self.btn_action_secondary.pack_forget()
      self._clear_log_footer_controls()

      self.btn_action_primary.configure(
          text="Export full report",
          command=self.export_current_report,
          fg_color=COLOR_PRIMARY,
          hover_color=COLOR_PRIMARY_HOVER,
          width=160,
          state="normal",
      )
      self.btn_action_primary.pack(side="right", padx=25, pady=15)

      self._mount_export_log_controls()

      self.btn_action_secondary.configure(
          text="Start new search", command=self.show_config_view, width=140
      )
      self.btn_action_secondary.pack(side="left", padx=(25, 0), pady=15)

      if self.show_eta:
        self.selected_page_size = "50"
        self.render_paginated_view(0)

      self.update_idletasks()
      end_time = time.time()
      if "total_runtime" not in data:
        start_t = getattr(self, "scan_runtime_start", None)
        if start_t is not None:
          total_seconds = max(0, int(round(end_time - start_t)))
          data["total_runtime"] = str(timedelta(seconds=total_seconds))
        else:
          data["total_runtime"] = "0:00:00"

      if hasattr(self, "lbl_scan_runtime_val") and self.lbl_scan_runtime_val.winfo_exists():
        self.lbl_scan_runtime_val.configure(text=data["total_runtime"])

      phase_runtimes = data.get("phase_runtimes", {})
      dash_prep_start = phase_runtimes.get("dash_prep_start")
      if dash_prep_start is not None:
        dash_prep_sec = max(0.0, end_time - dash_prep_start)
        phase_runtimes["dash_prep_seconds"] = dash_prep_sec
      else:
        dash_prep_sec = phase_runtimes.get("dash_prep_seconds", 0.0)

      if not self._runtime_summary_logged:
        self._runtime_summary_logged = True
        self.log_msg(
            f"[Phase 4: Final Dashboard Preparation] Completed in {dash_prep_sec:.2f}s"
            f" ({timedelta(seconds=int(round(dash_prep_sec)))})"
        )

        site_disc_sec = phase_runtimes.get("site_discovery_seconds", 0.0)
        drive_disc_sec = phase_runtimes.get("drive_discovery_seconds", 0.0)
        plan_gen_sec = phase_runtimes.get("plan_generation_seconds", 0.0)

        self.log_msg("\n" + "=" * 50)
        self.log_msg("⏱️ Scan Runtime Breakdown:")
        self.log_msg(f"  • Site Discovery:            {timedelta(seconds=int(round(site_disc_sec)))} ({site_disc_sec:.2f}s)")
        self.log_msg(f"  • Drive Discovery:           {timedelta(seconds=int(round(drive_disc_sec)))} ({drive_disc_sec:.2f}s)")
        self.log_msg(f"  • Migration Plan Generation: {timedelta(seconds=int(round(plan_gen_sec)))} ({plan_gen_sec:.2f}s)")
        self.log_msg(f"  • Final Dashboard Prep:      {timedelta(seconds=int(round(dash_prep_sec)))} ({dash_prep_sec:.2f}s)")
        self.log_msg("-" * 50)
        self.log_msg(f"TOTAL TIME: {data['total_runtime']}")
        self.log_msg("=" * 50)

    except Exception as e:
      for w in self.view_results.winfo_children():
        w.destroy()
      ctk.CTkLabel(
          self.view_results,
          text=f"Error displaying results: {e}",
          wraplength=700,
      ).pack(padx=20, pady=20)
      self.view_results.pack(fill="both", expand=True)

  def _validate_csv(self):
    csv_path = self.user_csv_path.get()
    if not csv_path or not os.path.exists(csv_path):
      messagebox.showerror("Validation Error", "CSV path invalid or file not found.")
      raise ValueError("CSV path invalid or file not found.")

    try:
      df = pd.read_csv(csv_path, keep_default_na=False)
    except Exception as e:
      messagebox.showerror("Validation Error", f"Failed to read CSV file: {e}")
      raise ValueError(f"Failed to read CSV file: {e}")

    df.columns = df.columns.str.strip()

    # 1. No empty rows
    if df.empty:
      messagebox.showerror("Validation Error", "CSV file is empty.")
      raise ValueError("CSV file is empty.")

    # 2. Check columns and identify whether this is a site report CSV
    include_personal = self.include_personal_sites.get()
    include_team = self.include_team_sites.get()

    if "Site URL/Name" in df.columns:
      df.rename(columns={"Site URL/Name": "Entity"}, inplace=True)
    elif "Site Id" in df.columns and "Entity" not in df.columns:
      df.rename(columns={"Site Id": "Entity"}, inplace=True)

    expected_cols = {"Entity"}
    report_cols = {
        "Subsite Count",
        "DL Count",
        "List Count",
        "Folder Count",
        "File Count",
        "Shortcut Count",
        "Folder Count > Depth Limit 100",
        "File Count > Depth Limit 100",
        "Entities with > 500k item count",
        "Corpus Size",
    }
    is_report_csv = "Entity" in df.columns and report_cols.issubset(df.columns)

    # 3. No empty/null fields/cells present in required columns
    cols_to_check = ({"Entity"} | report_cols) if is_report_csv else set(df.columns)
    if is_report_csv and "Failed DL Count" in df.columns:
      cols_to_check.add("Failed DL Count")
    shallow_na_cols = {
        "Shortcut Count",
        "Folder Count > Depth Limit 100",
        "File Count > Depth Limit 100",
    }
    invalid_null_tokens = {"", "null", "nan", "none", "#n/a", "#na", "<na>"}
    for col in df.columns:
      if col not in cols_to_check:
        continue
      cleaned = df[col].astype(str).str.strip()
      lowered = cleaned.str.lower()
      bad_tokens = set(invalid_null_tokens)
      if not (is_report_csv and col in shallow_na_cols):
        bad_tokens.update({"n/a", "na"})
      if lowered.isin(bad_tokens).any():
        messagebox.showerror("Validation Error", "CSV contains empty or null values.")
        raise ValueError("CSV contains empty or null values.")

    if set(df.columns) != expected_cols and not is_report_csv:
      messagebox.showerror("Validation Error", "CSV must contain exactly the 'Entity' column or valid site report columns.")
      raise ValueError("CSV must contain exactly the 'Entity' column or valid site report columns.")

    if not is_report_csv:
      for idx, row in df.iterrows():
        entity = str(row["Entity"]).strip()
        if not self._is_valid_email(entity) and not self._is_valid_url(entity):
          messagebox.showerror("Validation Error", f"Row {idx+2}: Entity '{entity}' is not a valid UPN/Email ID or Site Collection URL.")
          raise ValueError(f"Invalid Email ID / Site Collection Url at row {idx+2}")
        
        if self._is_valid_email(entity) and not include_personal:
          messagebox.showerror("Validation Error", f"Row {idx+2}: Entity '{entity}' is a UPN/Email ID. Please enable Include Personal Sites in the config.")
          raise ValueError(f"Unexpected Email ID at row {idx+2}")
        
        if self._is_valid_url(entity) and not include_team:
          messagebox.showerror("Validation Error", f"Row {idx+2}: Entity '{entity}' is a Site Collection URL. Please enable Include Sharepoint Sites in the config.")
          raise ValueError(f"Unexpected Site Collection URL at row {idx+2}")

  def export_current_report(self):
    if not hasattr(self, "last_scan_data"):
      return
    
    data = self.last_scan_data
    
    # Exclude complex structures for summary
    summary_data = {k: v for k, v in data.items() if k not in [
        "driveMetrics", 
        "licenseMetrics", 
        "siteMetrics", 
        "tenantLevelFileSizeDistribution", 
        "tenantLevelLargeResources",
        "maxFolderDepth",
        "maxSubsiteDepth",
        "subsiteCount",
        "batches",
        "buckets",
        "total_eta",
        "df"
      ]
    }
    
    from tkinter import filedialog
    from datetime import datetime
    import csv
    import json
    
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    f = filedialog.asksaveasfilename(
        initialfile=f"migration_report_{ts}.csv", defaultextension=".csv"
    )
    
    if not f:
      return
        
    with open(f, "w", newline="", encoding="utf-8") as csvfile:
      writer = csv_utils.SafeCsvWriter(csv.writer(csvfile))
      
      # Section 1: Summary Metrics
      writer.writerow(["Summary Metrics", "Value"])
      include_recycle = getattr(self, "val_include_recycle_bin_contents", False)
      use_version_estimates = shallow_ui_helpers.uses_version_estimates(self, data)

      note_parts = []
      if include_recycle:
          note_parts.append("Recycle Bin contents")

      if note_parts:
          note_text = f"Note: {' and '.join(note_parts)} are accounted for in Corpus Size calculations but will not be migrated."
          writer.writerow([note_text])
      
      total_corpus_size = sum([entry.get('totalSize', 0) for entry in data.get('siteMetrics', {}).values()])
      summary_rows = [
          ("Total Corpus Size", self.format_size(total_corpus_size)),
      ]
      if use_version_estimates:
          summary_rows.extend([
              (
                  "Total Corpus Size (incl. Versions)",
                  self.format_size(sum(entry.get("versionsCorpusSize", 0) for entry in data.get("siteMetrics", {}).values())),
              ),
              (
                  "Estimated File Count (incl. Versions)",
                  sum(int(entry.get("versionsEstimatedFileCount", 0) or 0) for entry in data.get("siteMetrics", {}).values()),
              ),
          ])
      if getattr(self, "val_include_recycle_bin_contents", False):
          total_recycle_bin_size = sum([entry.get('recycleBinSize', 0) for entry in data.get('siteMetrics', {}).values()])
          total_recycle_bin_count = sum([entry.get('recycleBinCount', 0) for entry in data.get('siteMetrics', {}).values()])
          summary_rows.extend([
              ("Total Recycle Bin Size", self.format_size(total_recycle_bin_size)),
              ("Total Recycle Bin Item Count", total_recycle_bin_count),
          ])
      if getattr(self, "val_include_file_versions", False) and not use_version_estimates:
          total_version_size = sum([entry.get('versionSize', 0) for entry in data.get('siteMetrics', {}).values()])
          total_version_count = sum([entry.get('versionCount', 0) for entry in data.get('siteMetrics', {}).values()])
          summary_rows.extend([
              ("Total Historical File Version Size", self.format_size(total_version_size)),
              ("Total Historical File Version Count", total_version_count),
          ])
      if getattr(self, "val_scan_encrypted_files", False):
          total_encrypted_size = sum([entry.get('encryptedFileSize', 0) for entry in data.get('siteMetrics', {}).values()])
          total_encrypted_count = sum([entry.get('encryptedFileCount', 0) for entry in data.get('siteMetrics', {}).values()])
          summary_rows.extend([
              ("Total Encrypted File Size", self.format_size(total_encrypted_size)),
              ("Total Encrypted File Count", total_encrypted_count),
          ])
      
      is_shallow_export = bool(data.get("isShallowScan"))
      summary_rows.extend([
          ("Site Collection Count", data.get("siteCount", 0)),
          ("Subsite Count", data.get("subsiteCount", 0)),
          ("Personal (OneDrive) Site / Subsite Count", data.get("personalSiteCount", 0)),
          ("SharePoint Site / Subsite Count", data.get("teamSiteCount", 0)),
          ("DL Count", sum(data.get("driveCounts", {}).values())),
      ])
      if is_shallow_export:
        failed_dl_total = data.get("failedDlCount", 0)
        if not failed_dl_total and data.get("siteMetrics"):
          failed_dl_total = sum(
              int(s.get("failedDlCount", 0) or 0)
              for s in data["siteMetrics"].values()
          )
        summary_rows.append(("Failed DL Count", failed_dl_total))
      summary_rows.extend([
          ("Personal (OneDrive) DL Count", data.get("personalSiteDLCount", 0)),
          ("SharePoint DL Count", data.get("teamSiteDLCount", 0)),
          ("List Count", data.get("listCount", 0)),
          ("Folder Count", data.get("folderCount", 0)),
          ("File Count", data.get("fileCount", 0)),
          ("Shortcut Count", data.get("shortcutCount", 0)),
          ("Folder count beyond depth limit 100", data.get("folderCountExceedingDepthLimit", 0)),
          ("File count beyond depth limit 100", data.get("fileCountExceedingDepthLimit", 0)),
          ("Large Resource Count (Entities with >500k items)", data.get("tenantLevelLargeResourceCount", 0)),
          ("Total Scan Runtime", data.get("total_runtime", "N/A"))
      ])
      if data.get("scan_mode") == provenance.SCAN_MODE_PREFILLED_CSV_BYPASS:
        watermark_text = data.get(
            "watermark", provenance.UPLOADED_REPORT_WATERMARK
        )
        summary_rows.append((
            "Scan Provenance",
            f"{provenance.SCAN_MODE_PREFILLED_CSV_BYPASS} - {watermark_text}",
        ))
      
      for label, val in summary_rows:
          writer.writerow([label, val])
      
      writer.writerow([]) # Blank line separator
      
      # Section 2: License Metrics
      license_data = data.get("licenseMetrics", {})
      writer.writerow(["Total License Count", license_data.get("totalAllotedUnits", {}).get("User", 0) + license_data.get("totalAllotedUnits", {}).get("Company", 0)])
      license_note = get_license_fallback_banner_text(data)
      if license_note:
        writer.writerow([license_note.replace("⚠️ ", "Note: ", 1)])
      
      writer.writerow([]) # Blank line separator
      
      # Section 3: File Size Distribution
      if not data.get("isShallowScan"):
        writer.writerow(["File Size Distribution", ""])
        writer.writerow(["Range", "Count"])
        dist_data = data.get("tenantLevelFileSizeDistribution", {})
        buckets = dist_data.get("buckets", [])
        for bucket in buckets:
          range_vals = bucket.get("sizeRange", (0, 0))
          range_str = format_range(range_vals[0], range_vals[1])
          count = bucket.get("count", 0)
          writer.writerow([range_str, count])
          
        writer.writerow([]) # Blank line separator
      
      # Section 4: Large Resources
      if len(data.get("tenantLevelLargeResources", [])) > 0:
        weights = {
          "SITE COLLECTION": 1,
          "SUBSITE": 2,
          "DOCUMENT LIBRARY": 3,
          "FOLDER": 4
        }
        sorted_large_resources = sorted(data.get("tenantLevelLargeResources", []), key=lambda x: weights.get(x.get("Type", x.get("type", "")), 0), reverse=False)
        writer.writerow(["Large Resources (Entities with >500k items)", ""])
        writer.writerow(["Type", "URL", "Item Count"])
        for res in sorted_large_resources:
          writer.writerow([
            res.get("Type", res.get("type", "")),
            self._get_display_name(res.get("Id", res.get("id", ""))),
            res.get("subTreeCount", 0)
        ])
        
        writer.writerow([]) # Blank line separator

      if len(data.get("siteMetrics", {}).items()) > 0:
        # Section 5: Site Details
        writer.writerow(["Site Details", ""])
        dl_cols = ["DL Count", "Failed DL Count"] if is_shallow_export else ["DL Count"]
        if "siteIdToMail" not in data:
          row = ["Site Collection", "Subsite Count"] + dl_cols + ["List Count", "Folder Count", "File Count", "Shortcut Count", "Folder Count > Depth Limit 100", "File Count > Depth Limit 100", "Entities with > 500k item count", "Corpus Size"]
        else:
          row = ["Site Collection", "Email Id", "Subsite Count"] + dl_cols + ["List Count", "Folder Count", "File Count", "Shortcut Count", "Folder Count > Depth Limit 100", "File Count > Depth Limit 100", "Entities with > 500k item count", "Corpus Size"]
        corpus_col_idx = len(row) - 1

        if use_version_estimates:
          row.extend([shallow_ui_helpers.VERSIONS_CORPUS_COL, shallow_ui_helpers.VERSIONS_FILE_COUNT_COL])

        if getattr(self, "val_include_recycle_bin_contents", False):
          row.extend(["Recycle Bin Item Count", "Recycle Bin Size"])

        if getattr(self, "val_include_file_versions", False) and not use_version_estimates:
          row.extend(["Historical File Version Count", "Historical File Version Size"])

        if getattr(self, "val_scan_encrypted_files", False):
          row.extend(["Encrypted File Count", "Encrypted File Size"])

        if self.show_eta:
          row.append("Suggested Batch")

        writer.writerow(row)
        site_metrics = data.get("siteMetrics", {})

        personal_site_metrics = {}
        team_site_metrics = {}

        for key, value in site_metrics.items():
          if data.get("siteClassification", {}).get(key, "") == "personal":
            personal_site_metrics[key] = value
          elif data.get("siteClassification", {}).get(key, "") == "teams":
            team_site_metrics[key] = value
          else:
            raise Exception(f"Invalid Site Type found for site {key}")

        df = data.get("df")
        
        site_metric_arr = [personal_site_metrics, team_site_metrics]
        headers_arr = ["Personal (OneDrive) Sites", "SharePoint Sites"]

        for idx in range(0, len(site_metric_arr)):
          if len(site_metric_arr[idx]) == 0:
            continue
            
          writer.writerow([headers_arr[idx]])
          curr_site_metrics = site_metric_arr[idx]

          for site_id, s_data in curr_site_metrics.items():
            batch_name = ""
            if df is not None:
                match = df[df["Site Id"] == site_id]
                if not match.empty and self.show_eta:
                    batch_name = match["Suggested Batch"].iloc[0]

            site_dl_vals = (
                [s_data.get("dlCount", 0), s_data.get("failedDlCount", 0)]
                if is_shallow_export
                else [s_data.get("dlCount", 0)]
            )
            if "siteIdToMail" not in data:
              row = [
                  self._get_display_name(site_id), 
                  s_data.get("subsiteCount", 0),
                  *site_dl_vals,
                  s_data.get("listCount", 0),
                  s_data.get("folderCount", 0),
                  s_data.get("fileCount", 0),
                  s_data.get("shortcutCount", 0),
                  s_data.get("folderCountExceedingDepthLimit", 0),
                  s_data.get("fileCountExceedingDepthLimit", 0),
                  s_data.get("largeResourceCount", 0),
                  self.format_size(s_data.get("totalSize", 0))
              ]
              if getattr(self, "val_include_recycle_bin_contents", False):
                row.extend([
                    s_data.get("recycleBinCount", 0),
                    self.format_size(s_data.get("recycleBinSize", 0))
                ])
            else:
              row = [
                self._get_display_name(site_id), 
                data.get("siteIdToMail", {}).get(site_id, ""),
                s_data.get("subsiteCount", 0),
                *site_dl_vals,
                s_data.get("listCount", 0),
                s_data.get("folderCount", 0),
                s_data.get("fileCount", 0),
                s_data.get("shortcutCount", 0),
                s_data.get("folderCountExceedingDepthLimit", 0),
                s_data.get("fileCountExceedingDepthLimit", 0),
                s_data.get("largeResourceCount", 0),
                self.format_size(s_data.get("totalSize", 0))
            ]
            if getattr(self, "val_include_recycle_bin_contents", False):
              row.extend([
                  s_data.get("recycleBinCount", 0),
                  self.format_size(s_data.get("recycleBinSize", 0))
              ])

            if use_version_estimates:
              row[corpus_col_idx + 1:corpus_col_idx + 1] = [
                  self.format_size(s_data.get("versionsCorpusSize", s_data.get("totalSize", 0))),
                  s_data.get("versionsEstimatedFileCount", s_data.get("fileCount", 0)),
              ]

            if getattr(self, "val_include_file_versions", False) and not use_version_estimates:
              row.extend([
                  s_data.get("versionCount", 0),
                  self.format_size(s_data.get("versionSize", 0))
              ])

            if getattr(self, "val_scan_encrypted_files", False):
              row.extend([
                  s_data.get("encryptedFileCount", 0),
                  self.format_size(s_data.get("encryptedFileSize", 0))
              ])

            if self.show_eta:
              row.append(batch_name)
            writer.writerow(row)
          
          writer.writerow([]) # Blank line separator

  def _get_scan_configuration(self):
    config = super()._get_scan_configuration()
    config.parallel_batches = 10
    config.includePersonalSites = self.val_include_personal_sites
    config.includeTeamSites = self.val_include_team_sites
    config.include_recycle_bin_contents = self.val_include_recycle_bin_contents
    config.include_file_versions = self.val_include_file_versions
    config.scan_encrypted_files = self.val_scan_encrypted_files
    config.generate_folder_amr_map = self.val_generate_folder_amr_map
    config.shallow_scan = getattr(self, "val_shallow_scan", False)
    return config

  def start_scan(self):    
    if not self.include_personal_sites.get() and not self.include_team_sites.get():
      messagebox.showerror("Validation Error", "At least one site type (Personal (OneDrive) or SharePoint) must be selected!")
      return

    if self.include_personal_sites.get() and self.include_team_sites.get():
      warning_msg = (
          "You have selected both Personal Sites (OneDrive) and SharePoint Sites.\n\n"
          "OneDrive and SharePoint have slight differences in throughput. "
          "For the best predictions, it is recommended to proceed with their estimations separately.\n\n"
          "If you proceed, all OneDrive sites will be considered as SharePoint sites for the ETA estimation.\n\n"
          "Do you still want to proceed with both?"
      )
      should_continue = messagebox.askyesno(
          title="Mixed Site Types Warning",
          message=warning_msg,
          icon="warning",
          parent=self
      )
      if not should_continue:
        return

    # ETA to be shown for all combinations now
    self.show_eta = os.environ.get("SHOW_ETA", "true").lower() == "true"
    
    if self.user_source.get() == "csv":
      self._validate_csv()

    # Save values to regular variables to avoid thread-safety issues in Tkinter
    self.val_shallow_scan = self.shallow_scan.get()
    self.val_include_personal_sites = self.include_personal_sites.get()
    self.val_include_team_sites = self.include_team_sites.get()
    self.val_include_recycle_bin_contents = self.include_recycle_bin_contents.get()
    self.val_include_file_versions = self.include_file_versions.get()
    self.val_scan_encrypted_files = self.scan_encrypted_files.get()
    self.val_generate_folder_amr_map = self.generate_folder_amr_map.get()
    self.val_eta_max_users = self.eta_max_users.get()
    self.val_parallel_batches = self.parallel_batches.get()

    config = self._get_scan_configuration()
    # Detection only: restore the flag this parse sets so that cancelling below
    # leaves no stale state (the scan thread recomputes it).
    prev_skipped_actual_scan = getattr(self, "skipped_actual_scan", False)
    is_report_upload = self._try_get_metrics_from_csv_report(config) is not None
    self.skipped_actual_scan = prev_skipped_actual_scan
    if not is_report_upload:
      cred_error = shallow_ui_helpers.validate_credentials(config)
      if cred_error:
        messagebox.showerror("Validation Error", cred_error, parent=self)
        return

    # Shallow Scan estimates versions from StorageMetrics at no extra cost.
    if self.val_include_file_versions and not self.val_shallow_scan:
        warning_msg = (
            "Enabling 'Include Historical File Versions in Corpus Size' will cause severe performance degradation "
            "as it requires fetching versions for every single file. "
            "It is highly recommended to only enable this for a very small corpus (e.g., one SharePoint site or OneDrive site).\n\n"
            "Would you still like to continue?"
        )
        should_continue = messagebox.askyesno(
            title="Performance Warning",
            message=warning_msg,
            icon="warning",
            parent=self
        )
        if not should_continue:
            return

    encrypted_scan_consented = False
    if self.val_scan_encrypted_files and not self.val_shallow_scan and not is_report_upload:
        should_continue = messagebox.askyesno(
            title=ENCRYPTED_FILES_CONSENT_TITLE,
            message=ENCRYPTED_FILES_CONSENT_MSG,
            icon="warning",
            parent=self
        )
        if not should_continue:
            return
        encrypted_scan_consented = True
      
    disclaimer_text = (
        "The estimations provided by this tool are calculated projections"
        " intended for preliminary planning only. Actual migration timelines"
        " (ETAs) and batch execution may vary based on real-time network"
        " conditions, source/target throttling policies, migration"
        " configurations, and the volume of delta migrations. The estimates do"
        " not constitute a performance guarantee or a binding service level"
        " agreement (SLA)."
    )
    should_proceed = messagebox.askokcancel(
        title="Estimation Disclaimer",
        message=disclaimer_text,
        parent=self,
    )
    if not should_proceed:
      return

    # Start a new run log before certificate steps so their messages land in it.
    run_logger.start_run("files")
    if encrypted_scan_consented:
      run_logger.log(
          "Encrypted file scanning (RMS/MIP) enabled: user consented to "
          "temporary in-memory inspection of up to 10 KB per file "
          "(discarded immediately; never written to disk)."
      )
    self._runtime_summary_logged = False

    self.certificate_reminders = []
    self.pending_legacy_certificates = []
    if getattr(self, "val_shallow_scan", False) and not is_report_upload:
      if not shallow_ui_helpers.ensure_certificates_and_prompt(self, config, ctk):
        return
      if not shallow_ui_helpers.run_certificate_auth_check(self, config, ctk):
        return

    self.stop_scan_event.clear()
    self.scan_runtime_start = None
    self.spinners_active = {}
    self.spinner_indices = {}
    for w in self.scan_container.winfo_children():
      w.destroy()
      
    self.prog_widgets = {}

    self.create_progress_row(self.scan_container, "sites", "Site Discovery", mode="determinate")
    self.create_progress_row(self.scan_container, "drives", "Drive Discovery", mode="determinate")
    if not self.val_shallow_scan:
      self.create_progress_row(self.scan_container, "drive_parsing", "Metrics Calculation", mode="determinate")

    if self.show_eta:
      plan_text = "Generating Migration Plan"
    else:
      plan_text = "Generating Estimation Report"
      
    self.create_progress_row(self.scan_container, "plan_generation", plan_text, mode="determinate")

    self.show_progress_view()

    import threading
    threading.Thread(target=self.execute_migration_scan, args=(config,)).start()

if __name__ == "__main__":
  """Application entry point."""
  dependency_guard.run_startup_check()
  run_logger.capture_startup_logs()
  from util.tls import configure_os_truststore

  configure_os_truststore()

  # Configure High DPI scaling if necessary (Windows)
  try:
    from ctypes import windll

    windll.shcore.SetProcessDpiAwareness(1)
  except Exception:
    pass
  
  app = FileMigrationEstimatorTool()
  app.mainloop()