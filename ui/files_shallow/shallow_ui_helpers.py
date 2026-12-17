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

"""UI helpers, certificate modal prompt, and Shallow Scan formatting utilities."""

import dataclasses
import datetime
import email.utils
import logging
import math
import threading
from tkinter import messagebox
from typing import Optional
from urllib.parse import urlparse
import pandas as pd
import requests
from urllib3.util.retry import Retry
from core import cert_auth
from util import credential_store
from util import identifiers
from util import redactor
from util import security_validators
from util.auth_manager import TokenManager
from util.constants import (
    COLOR_BACKGROUND,
    COLOR_ERROR,
    COLOR_OUTLINE,
    COLOR_OUTLINE_LIGHT,
    COLOR_PRIMARY,
    COLOR_PRIMARY_HOVER,
    COLOR_SECONDARY_HOVER,
    COLOR_SURFACE,
    COLOR_TEXT_MAIN,
    COLOR_TEXT_SUB,
    COLOR_TONAL_BG,
    COLOR_TONAL_HOVER,
    COLOR_TONAL_TEXT,
    FONT_BODY_BOLD,
    FONT_BODY_MEDIUM,
    FONT_BODY_SMALL,
    FONT_HEADER_MEDIUM,
    FONT_HEADER_SMALL,
    GRAPH_BASE_URL,
    THROTTLING_STATUS_CODES,
)
from util.files_shallow.cert_token_manager import CertTokenManager

logger = logging.getLogger(__name__)


def format_stat_value(val) -> str:
  """Formats numeric stat values with commas, or returns string as-is (e.g. 'N/A')."""
  if isinstance(val, (int, float)) and not isinstance(val, bool):
    return f"{int(val):,}"
  return str(val)


def build_shallow_scan_toggle(tool, ctk):
  """Builds the Shallow Scan toggle switch at the top of Advanced Settings."""
  shallow_frame = ctk.CTkFrame(tool.adv_frame, fg_color="transparent")
  shallow_frame.pack(fill="x", padx=15, pady=(12, 5))

  tool.switch_shallow_scan = ctk.CTkSwitch(
      shallow_frame,
      text="Shallow Scan",
      variable=tool.shallow_scan,
      command=lambda: on_shallow_scan_toggle(tool),
      font=FONT_BODY_BOLD,
      text_color=COLOR_TEXT_MAIN,
      progress_color=COLOR_PRIMARY,
  )
  tool.switch_shallow_scan.pack(side="left", padx=(5, 10))

  ctk.CTkLabel(
      shallow_frame,
      text=(
          "* Fast estimation using SharePoint REST StorageMetrics and ItemCounts."
      ),
      font=FONT_BODY_SMALL,
      text_color=COLOR_TEXT_SUB,
  ).pack(side="left", padx=5)


def on_shallow_scan_toggle(tool):
  """Handles enabling/disabling UI controls when Shallow Scan is toggled.

  Shallow Scan reads aggregate StorageMetrics and ItemCounts only, so settings
  that require per-file requests or a folder tree are cleared and disabled.
  'Include Historical File Versions' stays available: Shallow Scan estimates
  versions from the same StorageMetrics response at no extra cost.
  Source selection is left untouched: OneDrive, SharePoint, or both are all
  supported, since every document library is scanned through the same
  per-library REST path.
  """
  is_shallow = tool.shallow_scan.get()

  additional_checkboxes = [
      (tool.include_recycle_bin_contents, getattr(tool, "cb_recycle_bin", None)),
      (tool.scan_encrypted_files, getattr(tool, "cb_encrypted_files", None)),
      (tool.generate_folder_amr_map, getattr(tool, "cb_depth_report", None)),
  ]

  for var, widget in additional_checkboxes:
    if is_shallow:
      var.set(False)
    if widget is not None:
      widget.configure(state="disabled" if is_shallow else "normal")


@dataclasses.dataclass(frozen=True)
class CertificateReminder:
  """A certificate used by the current run, listed in the completion reminder."""

  tenant_id: str
  client_id: str
  info: cert_auth.CertificateInfo


def _tool_attr(tool, name: str, default=None):
  """Reads an attribute stored on the tool instance, without Tk lookups."""
  try:
    return vars(tool).get(name, default)
  except TypeError:
    return default


def _app_label(client_id: str) -> str:
  return f"App {str(client_id)[:5]}..."


def _format_date(value: datetime.datetime) -> str:
  return value.strftime("%d %b %Y")


def _center_on_parent(window, parent, width: int, height: int) -> None:
  """Sizes a dialog and positions it over the middle of its parent window."""
  x = parent.winfo_rootx() + (parent.winfo_width() - width) // 2
  y = parent.winfo_rooty() + (parent.winfo_height() - height) // 2
  window.geometry(f"{width}x{height}+{x}+{y}")


class CertificateUnlockDialog:
  """Offers a new certificate when the saved one cannot be unlocked."""

  def __init__(self, parent, error_message: str, ctk):
    self.result = None  # "generate" or None.
    self.dialog = ctk.CTkToplevel(parent)
    self.dialog.title("Certificate Unavailable")
    self.dialog.resizable(False, False)
    self.dialog.transient(parent)
    self.dialog.grab_set()
    self.dialog.configure(fg_color=COLOR_SURFACE)
    _center_on_parent(self.dialog, parent, 500, 260)

    pad_frame = ctk.CTkFrame(self.dialog, fg_color="transparent")
    pad_frame.pack(fill="both", expand=True, padx=24, pady=24)

    ctk.CTkLabel(
        pad_frame,
        text=(
            "The saved certificate can't be unlocked on this device. Generate"
            " a new certificate? You will upload it to Microsoft Entra ID and"
            " can then remove the previous one."
        ),
        font=FONT_BODY_MEDIUM,
        text_color=COLOR_TEXT_MAIN,
        wraplength=450,
        justify="left",
        anchor="w",
    ).pack(anchor="w", pady=(0, 10))

    ctk.CTkLabel(
        pad_frame,
        text=f"Details: {error_message}",
        font=FONT_BODY_SMALL,
        text_color=COLOR_ERROR,
        wraplength=450,
        justify="left",
        anchor="w",
    ).pack(anchor="w", pady=(0, 24))

    btn_frame = ctk.CTkFrame(pad_frame, fg_color="transparent")
    btn_frame.pack(fill="x", side="bottom")

    ctk.CTkButton(
        btn_frame,
        text="Cancel",
        font=FONT_BODY_BOLD,
        width=140,
        height=36,
        fg_color="transparent",
        border_width=1,
        border_color=COLOR_OUTLINE,
        text_color=COLOR_PRIMARY,
        hover_color=COLOR_SECONDARY_HOVER,
        command=self._on_close,
    ).pack(side="left")

    ctk.CTkButton(
        btn_frame,
        text="Generate new certificate",
        font=FONT_BODY_BOLD,
        width=200,
        height=36,
        fg_color=COLOR_PRIMARY,
        text_color="white",
        hover_color=COLOR_PRIMARY_HOVER,
        command=self._on_generate,
    ).pack(side="right")

    self.dialog.protocol("WM_DELETE_WINDOW", self._on_close)

  def _on_generate(self):
    self.result = "generate"
    self.dialog.grab_release()
    self.dialog.destroy()

  def _on_close(self):
    self.result = None
    self.dialog.grab_release()
    self.dialog.destroy()


class PassphraseDialog:
  """Asks for the certificate passphrase when no OS credential store exists.

  In create mode the user chooses a passphrase (entered twice) or keeps the
  certificate in memory for this session only. In unlock mode the user enters
  the passphrase chosen earlier or asks for a new certificate.
  """

  def __init__(
      self,
      parent,
      ctk,
      *,
      client_id: str,
      create: bool,
      error_message: Optional[str] = None,
  ):
    self.action = None  # "submit", "session_only", "generate" or None.
    self.passphrase = None
    self._create = create
    self.dialog = ctk.CTkToplevel(parent)
    self.dialog.title("Protect Certificate" if create else "Unlock Certificate")
    self.dialog.resizable(False, False)
    self.dialog.transient(parent)
    self.dialog.grab_set()
    self.dialog.configure(fg_color=COLOR_SURFACE)
    _center_on_parent(self.dialog, parent, 540, 380 if create else 300)

    pad_frame = ctk.CTkFrame(self.dialog, fg_color="transparent")
    pad_frame.pack(fill="both", expand=True, padx=24, pady=20)

    if create:
      intro = (
          "No OS credential store is available on this system. Choose a"
          " passphrase to protect the certificate for"
          f" {_app_label(client_id)} on this device; you will enter it again"
          " in later sessions.\n\nOr keep the certificate in memory for this"
          " session only and upload a new one next time."
      )
    else:
      intro = (
          "Enter the passphrase that protects the certificate for"
          f" {_app_label(client_id)}."
      )
    ctk.CTkLabel(
        pad_frame,
        text=intro,
        font=FONT_BODY_MEDIUM,
        text_color=COLOR_TEXT_MAIN,
        wraplength=490,
        justify="left",
        anchor="w",
    ).pack(anchor="w", pady=(0, 12))

    self._entry = ctk.CTkEntry(
        pad_frame,
        show="\u2022",
        width=490,
        placeholder_text=(
            f"Passphrase (at least {cert_auth.MIN_PASSPHRASE_LENGTH}"
            " characters)"
            if create
            else "Passphrase"
        ),
    )
    self._entry.pack(anchor="w", pady=(0, 8))
    self._confirm_entry = None
    if create:
      self._confirm_entry = ctk.CTkEntry(
          pad_frame,
          show="\u2022",
          width=490,
          placeholder_text="Confirm passphrase",
      )
      self._confirm_entry.pack(anchor="w", pady=(0, 8))

    self._error_label = ctk.CTkLabel(
        pad_frame,
        text=error_message or "",
        font=FONT_BODY_SMALL,
        text_color=COLOR_ERROR,
        wraplength=490,
        justify="left",
        anchor="w",
    )
    self._error_label.pack(anchor="w", pady=(0, 8))

    btn_frame = ctk.CTkFrame(pad_frame, fg_color="transparent")
    btn_frame.pack(fill="x", side="bottom")
    ctk.CTkButton(
        btn_frame,
        text="Session only" if create else "Generate new certificate",
        font=FONT_BODY_BOLD,
        width=200,
        height=36,
        fg_color="transparent",
        border_width=1,
        border_color=COLOR_OUTLINE,
        text_color=COLOR_PRIMARY,
        hover_color=COLOR_SECONDARY_HOVER,
        command=self._on_secondary,
    ).pack(side="left")
    ctk.CTkButton(
        btn_frame,
        text="Use passphrase" if create else "Unlock",
        font=FONT_BODY_BOLD,
        width=160,
        height=36,
        fg_color=COLOR_PRIMARY,
        text_color="white",
        hover_color=COLOR_PRIMARY_HOVER,
        command=self._on_submit,
    ).pack(side="right")

    for entry in (self._entry, self._confirm_entry):
      if entry is not None:
        entry.bind("<Return>", lambda _event: self._on_submit())
    self.dialog.protocol("WM_DELETE_WINDOW", self._on_close)
    self.dialog.after(100, self._entry.focus_set)

  def _close(self):
    self.dialog.grab_release()
    self.dialog.destroy()

  def _on_submit(self):
    value = self._entry.get()
    if self._create:
      try:
        cert_auth.validate_passphrase(value)
      except ValueError as err:
        self._error_label.configure(text=str(err))
        return
      if value != self._confirm_entry.get():
        self._error_label.configure(text="The passphrases do not match.")
        return
    elif not value:
      self._error_label.configure(text="Enter the passphrase.")
      return
    self.passphrase = value
    self.action = "submit"
    self._close()

  def _on_secondary(self):
    self.action = "session_only" if self._create else "generate"
    self._close()

  def _on_close(self):
    self.action = None
    self._close()


def _run_with_progress(tool, ctk, title: str, message: str, func):
  """Runs func on a worker thread behind a small progress dialog.

  Returns:
    Tuple (result, error): the value returned by func, or the exception it
    raised.
  """
  outcome = {}
  dialog = ctk.CTkToplevel(tool)
  dialog.title(title)
  dialog.resizable(False, False)
  dialog.configure(fg_color=COLOR_SURFACE)
  dialog.transient(tool)
  dialog.grab_set()
  _center_on_parent(dialog, tool, 440, 130)
  # The work cannot be interrupted, so the close button is ignored.
  dialog.protocol("WM_DELETE_WINDOW", lambda: None)

  pad_frame = ctk.CTkFrame(dialog, fg_color="transparent")
  pad_frame.pack(fill="both", expand=True, padx=24, pady=24)
  ctk.CTkLabel(
      pad_frame,
      text=message,
      font=FONT_BODY_BOLD,
      text_color=COLOR_TEXT_MAIN,
      anchor="w",
  ).pack(anchor="w", pady=(0, 16))
  progress = ctk.CTkProgressBar(
      pad_frame, mode="indeterminate", progress_color=COLOR_PRIMARY
  )
  progress.pack(fill="x")
  progress.start()

  def _worker():
    try:
      outcome["result"] = func()
    except Exception as error:  # pylint: disable=broad-except
      # Forward any worker callback failure to the caller so the modal always closes.
      outcome["error"] = error
    finally:
      outcome["done"] = True

  def _poll():
    if outcome.get("done"):
      progress.stop()
      dialog.grab_release()
      dialog.destroy()
    else:
      dialog.after(100, _poll)

  threading.Thread(target=_worker, daemon=True).start()
  dialog.after(100, _poll)
  tool.wait_window(dialog)
  return outcome.get("result"), outcome.get("error")


def _upload_intro_text(
    reason: str,
    loaded: cert_auth.LoadedCertificate,
    previous: Optional[cert_auth.CertificateInfo],
) -> str:
  expires = _format_date(loaded.info.not_valid_after)
  now = datetime.datetime.now(datetime.timezone.utc)
  if reason == "renewal" and previous is not None:
    verb = "expired" if previous.not_valid_after <= now else "expires"
    lead = (
        f"The current certificate for this app {verb} on"
        f" {_format_date(previous.not_valid_after)}. A replacement has been"
        " generated."
    )
  elif reason == "legacy":
    lead = (
        "Certificates are now kept in your user profile. A replacement"
        " certificate has been generated for this app."
    )
  elif reason == "replacement":
    lead = "A replacement certificate has been generated for this app."
  elif reason == "pending":
    lead = (
        "The certificate generated earlier for this app is waiting to be"
        " uploaded."
    )
  else:
    lead = "A new certificate has been generated for SharePoint app-only access."
  return f"{lead} It is valid until {expires}."


def _upload_steps_text(
    loaded: cert_auth.LoadedCertificate,
    client_id: str,
    previous: Optional[cert_auth.CertificateInfo],
) -> str:
  steps = [
      "1. Locate the certificate file generated at:\n"
      f"   {loaded.pem_path}\n"
      "   Tip: paste the copied path into the file name box of the upload"
      " dialog (on macOS, press \u2318\u21e7G first).",
      "2. Log in to the Microsoft Azure portal and navigate to the App"
      f" Registration with Client ID:\n   {client_id}",
      "3. Upload the certificate under:\n"
      "   Certificates & secrets -> Certificates -> Upload certificate",
      "4. Check that the thumbprint shown in the portal is:\n"
      f"   {loaded.info.sha1_thumbprint}",
  ]
  if previous is not None:
    steps.append(
        "5. Delete the previous certificate with thumbprint:\n"
        f"   {previous.sha1_thumbprint}"
    )
  return "\n\n".join(steps)


def _show_cert_upload_instructions_modal(
    parent,
    loaded: cert_auth.LoadedCertificate,
    client_id: str,
    ctk,
    *,
    reason: str = "new",
    previous: Optional[cert_auth.CertificateInfo] = None,
) -> bool:
  """Shows upload instructions for a certificate that is waiting for upload.

  Returns:
    True once the user confirms the upload and certificate.pem still matches
    the generated certificate.
  """
  confirmed = {"proceed": False}
  width, height = 740, (700 if previous is not None else 640)

  modal = ctk.CTkToplevel(parent)
  modal.title("Certificate Upload")
  modal.configure(fg_color=COLOR_SURFACE)
  modal.transient(parent)
  modal.grab_set()
  _center_on_parent(modal, parent, width, height)

  cert_container = ctk.CTkFrame(modal, fg_color="transparent")
  cert_container.pack(pady=24, padx=36, fill="both", expand=True)

  ctk.CTkLabel(
      cert_container,
      text="Certificate Upload",
      font=FONT_HEADER_MEDIUM,
      text_color=COLOR_PRIMARY,
  ).pack(anchor="w", pady=(0, 10))

  ctk.CTkLabel(
      cert_container,
      text=_upload_intro_text(reason, loaded, previous),
      font=FONT_BODY_MEDIUM,
      text_color=COLOR_TEXT_MAIN,
      justify="left",
      wraplength=660,
  ).pack(anchor="w", pady=(0, 8))

  cert_info_card = ctk.CTkFrame(
      cert_container,
      fg_color=COLOR_TONAL_BG,
      border_width=1,
      border_color=COLOR_OUTLINE_LIGHT,
      corner_radius=8,
  )
  cert_info_card.pack(fill="x", pady=(10, 14))

  header_row = ctk.CTkFrame(cert_info_card, fg_color="transparent")
  header_row.pack(fill="x", padx=15, pady=(15, 5))

  ctk.CTkLabel(
      header_row,
      text="Upload Instructions",
      font=FONT_BODY_BOLD,
      text_color=COLOR_TONAL_TEXT,
      justify="left",
  ).pack(side="left")

  def _copy(btn, value: str, label: str):
    parent.clipboard_clear()
    parent.clipboard_append(value)
    btn.configure(text="Copied \u2713")
    modal.after(1500, lambda: btn.configure(text=label))

  btn_thumbprint = ctk.CTkButton(
      header_row,
      text="Copy Thumbprint",
      width=130,
      height=28,
      fg_color=COLOR_SURFACE,
      text_color=COLOR_PRIMARY,
      hover_color=COLOR_SECONDARY_HOVER,
      font=FONT_BODY_SMALL,
  )
  btn_thumbprint.configure(
      command=lambda b=btn_thumbprint: _copy(
          b, loaded.info.sha1_thumbprint, "Copy Thumbprint"
      )
  )
  btn_thumbprint.pack(side="right", padx=(8, 0))

  btn_copy = ctk.CTkButton(
      header_row,
      text="Copy Path",
      width=95,
      height=28,
      fg_color=COLOR_SURFACE,
      text_color=COLOR_PRIMARY,
      hover_color=COLOR_SECONDARY_HOVER,
      font=FONT_BODY_SMALL,
  )
  btn_copy.configure(
      command=lambda b=btn_copy: _copy(b, str(loaded.pem_path), "Copy Path")
  )
  btn_copy.pack(side="right")

  ctk.CTkLabel(
      cert_info_card,
      text=_upload_steps_text(loaded, client_id, previous),
      font=FONT_BODY_MEDIUM,
      text_color=COLOR_TEXT_MAIN,
      justify="left",
      wraplength=640,
  ).pack(anchor="w", padx=15, pady=(0, 15))

  if not loaded.pfx_written:
    ctk.CTkLabel(
        cert_container,
        text=(
            "This certificate is kept in memory for this session only. You"
            " will be asked to upload a new certificate next time."
        ),
        font=FONT_BODY_SMALL,
        text_color=COLOR_TEXT_SUB,
        justify="left",
        wraplength=660,
    ).pack(anchor="w", pady=(0, 8))

  def on_cert_continue_clicked():
    """Confirms the upload after checking that certificate.pem is unchanged."""
    if not cert_auth.verify_public_certificate_file(loaded):
      logger.error(
          "certificate.pem for %s no longer matches the generated certificate.",
          _app_label(client_id),
      )
      messagebox.showerror(
          "Certificate File Changed",
          "The certificate file no longer matches the certificate generated"
          " for this app. Remove the certificate you uploaded from Microsoft"
          " Entra ID, then start the scan again to generate a new one.",
          parent=modal,
      )
      confirmed["proceed"] = False
    else:
      confirmed["proceed"] = True
    modal.grab_release()
    modal.destroy()

  def on_cancel():
    confirmed["proceed"] = False
    modal.grab_release()
    modal.destroy()

  modal.protocol("WM_DELETE_WINDOW", on_cancel)

  ctk.CTkButton(
      cert_container,
      text="I have uploaded the Certificate",
      command=on_cert_continue_clicked,
      height=40,
      corner_radius=20,
      font=FONT_BODY_BOLD,
      fg_color=COLOR_PRIMARY,
      hover_color=COLOR_PRIMARY_HOVER,
  ).pack(fill="x", side="bottom")

  parent.wait_window(modal)
  return confirmed["proceed"]


def validate_credentials(config) -> Optional[str]:
  """Checks that credentials are provided, paired, and well-formed."""
  tenant_id = (getattr(config, "tenant_id", "") or "").strip()
  client_ids = getattr(config, "client_ids", None) or []
  client_secrets = getattr(config, "client_secrets", None) or []
  if not tenant_id or not client_ids or not client_secrets:
    return (
        "Please provide valid Tenant ID, Client ID, and Client Secret"
        " credentials before starting the scan."
    )
  if len(client_ids) != len(client_secrets):
    return "The number of Client IDs and Client Secrets must match."
  return identifiers.find_identifier_error(tenant_id, client_ids)


def _confirm_renewal(tool, client_id: str, info: cert_auth.CertificateInfo) -> bool:
  """Asks whether to replace a certificate that is close to expiry now."""
  now = datetime.datetime.now(datetime.timezone.utc)
  days_left = max(0, (info.not_valid_after - now).days)
  return messagebox.askyesno(
      title="Certificate Renewal",
      message=(
          f"The certificate for {_app_label(client_id)} expires on"
          f" {_format_date(info.not_valid_after)} ({days_left} days left).\n\n"
          "Generate a replacement now? You will upload it to Microsoft Entra"
          " ID and remove the current one.\n\nChoose No to keep using the"
          " current certificate for this scan."
      ),
      parent=tool,
  )


def _unlock_saved_certificate(tool, tenant_id: str, client_id: str, ctk):
  """Loads the saved certificate, asking for a passphrase when needed.

  Returns:
    Tuple (certificate, action) where action is "loaded", "generate" (the
    user asked for a new certificate) or "cancel".
  """
  passphrase = None
  while True:
    try:
      loaded = cert_auth.load_certificate(
          tenant_id, client_id, passphrase=passphrase
      )
      return loaded, "loaded"
    except cert_auth.CertificateSetupRequired:
      return None, "generate"
    except cert_auth.CertificateLocked as err:
      logger.warning("Saved certificate is unavailable: %s", err)
      store = credential_store.get_credential_store()
      if store.mode is credential_store.StoreMode.SESSION:
        dialog = PassphraseDialog(
            tool,
            ctk,
            client_id=client_id,
            create=False,
            error_message=str(err) if passphrase else None,
        )
        tool.wait_window(dialog.dialog)
        if dialog.action == "submit":
          passphrase = dialog.passphrase
          continue
        return None, ("generate" if dialog.action == "generate" else "cancel")
      dialog = CertificateUnlockDialog(tool, str(err), ctk)
      tool.wait_window(dialog.dialog)
      return None, ("generate" if dialog.result == "generate" else "cancel")
    except (OSError, ValueError) as err:
      logger.error("Saved certificate could not be loaded: %s", err)
      messagebox.showerror(
          "Certificate Error",
          f"Unable to load the saved certificate.\n\nError: {err}",
          parent=tool,
      )
      return None, "cancel"


def _generate_app_certificate(tool, tenant_id: str, client_id: str, ctk):
  """Generates a certificate for an app, asking for a passphrase if needed.

  Returns:
    The new certificate, or None when cancelled or generation failed.
  """
  passphrase = None
  if credential_store.get_credential_store().mode is (
      credential_store.StoreMode.SESSION
  ):
    dialog = PassphraseDialog(tool, ctk, client_id=client_id, create=True)
    tool.wait_window(dialog.dialog)
    if dialog.action == "submit":
      passphrase = dialog.passphrase
    elif dialog.action != "session_only":
      return None

  label = _app_label(client_id)
  loaded, error = _run_with_progress(
      tool,
      ctk,
      "Generating Certificate",
      f"Generating a certificate for {label}",
      lambda: cert_auth.generate_certificate(
          tenant_id, client_id, passphrase=passphrase, upload_pending=True
      ),
  )
  if isinstance(error, credential_store.CredentialStoreError):
    logger.warning("OS credential store is unavailable: %s", error)
    tool.log_msg(
        "The OS credential store is unavailable; continuing with session"
        " storage."
    )
    credential_store.use_session_store()
    return _generate_app_certificate(tool, tenant_id, client_id, ctk)
  if error is not None:
    logger.error("Certificate generation failed: %s", error, exc_info=error)
    messagebox.showerror(
        "Certificate Generation Error",
        f"Unable to generate certificate: {error}",
        parent=tool,
    )
    return None
  tool.log_msg(
      f"Generated a certificate for {label} (thumbprint"
      f" {loaded.info.sha1_thumbprint}, expires"
      f" {_format_date(loaded.info.not_valid_after)})."
  )
  return loaded


def _log_legacy_reminder(tool, legacy) -> None:
  """Logs the thumbprint of a certificate created by an earlier version."""
  if legacy is None or legacy.info is None:
    return
  tool.log_msg(
      "[REMINDER] A certificate created by an earlier version (thumbprint"
      f" {legacy.info.sha1_thumbprint}) was found in the project folder. It"
      " is removed after the certificate check succeeds; also delete it from"
      " Microsoft Entra ID if it is still listed there."
  )


def _record_upload_confirmed(tool, tenant_id: str, client_id: str, loaded) -> None:
  """Records and logs that the user confirmed the certificate upload."""
  label = _app_label(client_id)
  try:
    cert_auth.confirm_certificate_upload(tenant_id, client_id)
  except (OSError, ValueError) as err:
    # The upload instructions are shown again on the next run.
    logger.warning(
        "Could not record the certificate upload for %s: %s", label, err
    )
  tool.log_msg(
      f"Certificate upload confirmed for {label} (thumbprint"
      f" {loaded.info.sha1_thumbprint})."
  )


def _prepare_app_certificate(tool, tenant_id: str, client_id: str, ctk):
  """Returns a ready certificate for one app, or None if the user cancels."""
  label = _app_label(client_id)
  try:
    status = cert_auth.get_certificate_status(tenant_id, client_id)
  except (OSError, ValueError) as err:
    logger.error("Certificate status check failed for %s: %s", label, err)
    messagebox.showerror(
        "Certificate Storage Error",
        f"Unable to prepare the certificate folder for {label}.\n\nError: {err}",
        parent=tool,
    )
    return None

  # A folder left by an earlier version is removed once the check succeeds.
  legacy = cert_auth.find_legacy_certificate(tenant_id, client_id)
  if legacy is not None:
    pending = _tool_attr(tool, "pending_legacy_certificates")
    if isinstance(pending, list):
      pending.append(legacy)

  previous = status.info
  reason = "replacement"
  if status.state in cert_auth.USABLE_STATES:
    loaded, action = _unlock_saved_certificate(tool, tenant_id, client_id, ctk)
    if action == "cancel":
      return None
    if action == "loaded":
      if status.upload_pending:
        # The upload of this certificate was not confirmed in an earlier run,
        # so the instructions are shown again before it is used.
        if not _show_cert_upload_instructions_modal(
            tool, loaded, client_id, ctk, reason="pending", previous=None
        ):
          return None
        _record_upload_confirmed(tool, tenant_id, client_id, loaded)
        _log_legacy_reminder(tool, legacy)
        return loaded
      if status.state is cert_auth.CertificateState.VALID or not (
          _confirm_renewal(tool, client_id, loaded.info)
      ):
        tool.log_msg(
            f"Using the saved certificate for {label} (thumbprint"
            f" {loaded.info.sha1_thumbprint}, expires"
            f" {_format_date(loaded.info.not_valid_after)})."
        )
        _log_legacy_reminder(tool, legacy)
        return loaded
      previous = loaded.info
      reason = "renewal"
  elif status.state is cert_auth.CertificateState.EXPIRED:
    reason = "renewal"
  elif status.state is cert_auth.CertificateState.MISSING:
    previous = legacy.info if legacy is not None else None
    reason = "legacy" if legacy is not None else "new"

  loaded = _generate_app_certificate(tool, tenant_id, client_id, ctk)
  if loaded is None:
    return None
  if not _show_cert_upload_instructions_modal(
      tool, loaded, client_id, ctk, reason=reason, previous=previous
  ):
    return None
  _record_upload_confirmed(tool, tenant_id, client_id, loaded)
  if reason != "legacy":
    _log_legacy_reminder(tool, legacy)
  return loaded


def ensure_certificates_and_prompt(tool, config, ctk) -> bool:
  """Makes sure every app has a usable certificate before a Shallow Scan.

  - A valid saved certificate is unlocked from the OS credential store and
    used without prompting.
  - A saved certificate whose upload was not confirmed in an earlier run is
    kept, and its upload instructions are shown again before it is used.
  - A certificate within the renewal window can be replaced now or kept for
    this scan.
  - A missing, expired or unusable certificate is generated again and the
    upload instructions are shown, listing the previous thumbprint to remove
    from Microsoft Entra ID. A certificate folder left in the project folder
    by an earlier version is removed once the certificate check succeeds.
  - Without an OS credential store, the user chooses a passphrase or keeps
    the certificate in memory for this session only.

  Returns:
    True when every app has a certificate ready to use.
  """
  cred_error = validate_credentials(config)
  if cred_error:
    messagebox.showerror("Check Credentials", cred_error, parent=tool)
    return False

  reminders = []
  tool.certificate_reminders = reminders
  tool.pending_legacy_certificates = []
  tool.certificate_local_copies_removed = False
  for client in config.client_ids:
    loaded = _prepare_app_certificate(tool, config.tenant_id, client, ctk)
    if loaded is None:
      return False
    reminders.append(
        CertificateReminder(
            tenant_id=config.tenant_id, client_id=client, info=loaded.info
        )
    )
  return True


def _remove_pending_legacy_certificates(tool) -> None:
  """Removes legacy certificate folders once the new certificates work."""
  pending = _tool_attr(tool, "pending_legacy_certificates")
  if not isinstance(pending, list):
    return
  for legacy in pending:
    try:
      if cert_auth.remove_legacy_certificate(legacy):
        tool.log_msg(
            "Removed the previous certificate files from the project folder."
        )
    except (OSError, ValueError) as err:
      logger.warning(
          "Could not remove the previous certificate folder %s: %s",
          legacy.directory,
          err,
      )
  pending.clear()


def certificate_reminder_lines(tool) -> list[str]:
  """Returns run-log lines that list the certificates to remove later."""
  reminders = _tool_attr(tool, "certificate_reminders")
  if not isinstance(reminders, list):
    return []
  return [
      "[REMINDER] When your assessment is finished, delete the certificate"
      f" with thumbprint {item.info.sha1_thumbprint} (expires"
      f" {_format_date(item.info.not_valid_after)}) for"
      f" {_app_label(item.client_id)} from Microsoft Entra ID (App"
      " registrations > Certificates & secrets > Certificates)."
      for item in reminders
  ]


def _remove_local_certificates(tool, button) -> None:
  """Deletes this run's certificates and saved passphrases from this device."""
  reminders = _tool_attr(tool, "certificate_reminders") or []
  if not messagebox.askyesno(
      title="Remove Certificate",
      message=(
          "Delete the certificate and its saved passphrase from this device?"
          "\n\nThe next Shallow Scan will generate a new certificate to"
          " upload. The certificate uploaded to Microsoft Entra ID is not"
          " changed; delete it in the Azure portal."
      ),
      parent=tool,
  ):
    return
  failures = []
  for item in reminders:
    try:
      cert_auth.remove_local_certificate(item.tenant_id, item.client_id)
    except (OSError, ValueError) as err:
      failures.append(f"{_app_label(item.client_id)}: {err}")
  close_scan_certificate_manager(tool)
  if failures:
    logger.error("Local certificate removal incomplete: %s", failures)
    messagebox.showerror(
        "Remove Certificate",
        "Some certificate files could not be removed:\n\n" + "\n".join(failures),
        parent=tool,
    )
    return
  tool.certificate_local_copies_removed = True
  tool.log_msg("Removed the local certificate and saved passphrase from this device.")
  button.configure(text="Removed from this device", state="disabled")


def build_certificate_reminder_banner(tool, parent, ctk) -> None:
  """Adds the certificate cleanup reminder to the results view, if relevant."""
  reminders = _tool_attr(tool, "certificate_reminders")
  if not isinstance(reminders, list) or not reminders:
    return
  details = "\n".join(
      f"{_app_label(item.client_id)} thumbprint {item.info.sha1_thumbprint},"
      f" expires {_format_date(item.info.not_valid_after)}"
      for item in reminders
  )
  frame = ctk.CTkFrame(parent, fg_color="transparent")
  frame.pack(fill="x", padx=10, pady=(0, 10))
  ctk.CTkLabel(
      frame,
      text=(
          "Certificate cleanup: when your assessment is finished, delete the"
          " uploaded certificate from Microsoft Entra ID (App registrations >"
          f" Certificates & secrets > Certificates).\n{details}"
      ),
      font=FONT_BODY_BOLD,
      text_color=COLOR_TEXT_MAIN,
      justify="left",
      anchor="w",
      wraplength=760,
  ).pack(side="left", anchor="w")
  removed = bool(_tool_attr(tool, "certificate_local_copies_removed", False))
  button = ctk.CTkButton(
      frame,
      text=(
          "Removed from this device"
          if removed
          else "Remove certificate from this device"
      ),
      width=250,
      height=32,
      state="disabled" if removed else "normal",
      fg_color=COLOR_SURFACE,
      text_color=COLOR_PRIMARY,
      hover_color=COLOR_SECONDARY_HOVER,
      border_width=1,
      border_color=COLOR_OUTLINE,
      font=FONT_BODY_SMALL,
  )
  button.configure(command=lambda: _remove_local_certificates(tool, button))
  button.pack(side="right", padx=(10, 0))


def close_scan_certificate_manager(tool) -> None:
  """Closes the scan's SharePoint certificate token manager, if any."""
  factory = _tool_attr(tool, "factory")
  close = getattr(factory, "close_cert_token_manager", None)
  if callable(close):
    try:
      close()
    except Exception as err:  # pylint: disable=broad-except
      # Best-effort UI cleanup must not mask scan completion or raise on close.
      logger.debug("Closing the certificate token manager failed: %s", err)


# Transient 5xx retries allowed during the pre-flight check. Throttling
# (THROTTLING_STATUS_CODES) is never retried here; it is reported instead.
PREFLIGHT_MAX_RETRIES = 2

# Pre-flight stages, phrased to complete "Stopped while ...".
_STAGE_SIGN_IN = "signing in to Microsoft Entra ID"
_STAGE_RESOLVE_DOMAIN = "looking up the SharePoint address via Microsoft Graph"
_STAGE_CERT_TOKEN = "requesting the certificate-based SharePoint token"
_STAGE_SHAREPOINT = "calling the SharePoint REST API"


class ThrottledError(Exception):
  """Raised when Microsoft throttles a pre-flight request (HTTP 429/503).

  Attributes:
    status_code: HTTP status returned by Microsoft.
    retry_after_seconds: Seconds from the Retry-After header, or None if absent.
    retry_at: Local time when retrying is expected to succeed, or None.
    stage: Pre-flight step that was throttled (see _STAGE_* constants).
    diagnostics: Error codes and request id, for logs and support only.
  """

  def __init__(
      self,
      status_code: int,
      retry_after_seconds: Optional[int],
      stage: str,
      diagnostics: str = "",
  ) -> None:
    self.status_code = status_code
    self.retry_after_seconds = retry_after_seconds
    self.stage = stage
    self.diagnostics = diagnostics
    self.retry_at = (
        datetime.datetime.now()
        + datetime.timedelta(seconds=retry_after_seconds)
        if retry_after_seconds is not None
        else None
    )
    super().__init__(self.summary)

  @classmethod
  def from_response(cls, response, stage: str) -> "ThrottledError":
    headers = getattr(response, "headers", None) or {}
    return cls(
        status_code=response.status_code,
        retry_after_seconds=_parse_retry_after(headers.get("Retry-After")),
        stage=stage,
        diagnostics=_throttling_diagnostics(response),
    )

  @property
  def is_service_busy(self) -> bool:
    """True for HTTP 503, which can mean throttling or a busy/unavailable service."""
    return self.status_code == 503

  @property
  def summary(self) -> str:
    """One-line message, e.g. 'Microsoft is throttling this app (HTTP 429). Retry after 300 s.'"""
    if self.retry_after_seconds is None:
      retry_hint = "Retry in a few minutes."
    else:
      retry_hint = f"Retry after {self.retry_after_seconds} s."
    if self.is_service_busy:
      return (
          "Microsoft is throttling this app or the service is busy"
          f" (HTTP {self.status_code}). {retry_hint}"
      )
    return f"Microsoft is throttling this app (HTTP {self.status_code}). {retry_hint}"

  @property
  def log_message(self) -> str:
    """Summary plus the throttled step and diagnostics, for the run log."""
    message = f"{self.summary} Stopped while {self.stage}."
    if self.diagnostics:
      message += f" ({self.diagnostics})"
    return message

  @property
  def dialog_title(self) -> str:
    """Title of the throttling dialog shown to the user."""
    if self.is_service_busy:
      return "Microsoft Service Busy or Throttling"
    return "Microsoft Is Throttling This App"

  @property
  def dialog_message(self) -> str:
    """Body of the throttling dialog shown to the user."""
    if self.retry_at is not None:
      wait_hint = f"Wait until about {self.retry_at:%H:%M} before retrying."
    else:
      wait_hint = "Wait a few minutes before retrying."
    if self.is_service_busy:
      explanation = (
          "Microsoft is either temporarily limiting requests from this app in"
          " your tenant, or the service is busy or briefly unavailable."
      )
    else:
      explanation = (
          "Microsoft is temporarily limiting requests from this app in your"
          " tenant. This usually follows heavy scanning, or other tools using"
          " the same app registration."
      )
    return (
        f"{self.summary}\n\n{explanation}\n\n{wait_hint} Retrying earlier can"
        " extend the throttling."
    )


def _parse_retry_after(value) -> Optional[int]:
  """Parses a Retry-After header (delta-seconds or HTTP-date) into seconds."""
  if value is None:
    return None
  value = str(value).strip()
  if not value:
    return None
  try:
    return max(0, math.ceil(float(value)))
  except ValueError:
    pass
  try:
    retry_at = email.utils.parsedate_to_datetime(value)
  except (TypeError, ValueError):
    return None
  if retry_at.tzinfo is None:
    retry_at = retry_at.replace(tzinfo=datetime.timezone.utc)
  now = datetime.datetime.now(datetime.timezone.utc)
  return max(0, math.ceil((retry_at - now).total_seconds()))


def _throttling_diagnostics(response) -> str:
  """Extracts error codes and request id from a throttled response."""
  codes = []
  try:
    body = response.json()
  except Exception:  # pylint: disable=broad-except
    body = None
  if isinstance(body, dict):
    error = body.get("error")
    if isinstance(error, dict):
      # Graph and SharePoint: nested {"code": ..., "innerError": {...}}.
      node = error
      while isinstance(node, dict) and len(codes) < 5:
        if node.get("code"):
          codes.append(str(node["code"]))
        node = node.get("innerError") or node.get("innererror")
    elif isinstance(error, str):
      # Entra ID token endpoint: {"error": ..., "error_codes": [...]}.
      codes.append(error)
      codes.extend(f"AADSTS{code}" for code in body.get("error_codes", [])[:3])
  parts = []
  if codes:
    parts.append("error: " + " > ".join(codes))
  headers = getattr(response, "headers", None) or {}
  request_id = (
      headers.get("request-id")
      or headers.get("x-ms-request-id")
      or headers.get("SPRequestGuid")
  )
  if request_id:
    parts.append(f"request-id: {request_id}")
  return ", ".join(parts)


def _raise_if_throttled(response, stage: str) -> None:
  if response.status_code in THROTTLING_STATUS_CODES:
    raise ThrottledError.from_response(response, stage)


def _throttling_from_exception(error: BaseException, stage: str) -> Optional[ThrottledError]:
  """Finds a throttled HTTP response anywhere in an exception's cause chain.

  TokenManager and CertTokenManager wrap HTTP errors in ConnectionError, so the
  original requests.HTTPError (and its response) is on __cause__.
  """
  seen = set()
  current = error
  while current is not None and id(current) not in seen:
    seen.add(id(current))
    response = getattr(current, "response", None)
    if getattr(response, "status_code", None) in THROTTLING_STATUS_CODES:
      return ThrottledError.from_response(response, stage)
    current = current.__cause__ or current.__context__
  return None


def _call_raising_throttling(func, stage: str):
  """Runs func, converting a throttled HTTP failure into ThrottledError."""
  try:
    return func()
  except Exception as error:  # pylint: disable=broad-except
    # Inspect arbitrary auth/network exceptions for throttling metadata before re-raising.
    throttled = _throttling_from_exception(error, stage)
    if throttled is not None:
      raise throttled from error
    raise


def _apply_preflight_retry_policy(session) -> None:
  """Stops a session from silently waiting out Microsoft throttling.

  The shared session policy honours Retry-After on 429/503 with no cap, up to
  config.retries times, which made this check look frozen for up to ~50
  minutes. Here throttled responses are returned immediately so they can be
  reported, and only brief transient 5xx errors are retried.
  """
  if not isinstance(session, requests.Session):
    return  # Test doubles provide their own session.
  retry = Retry(
      total=PREFLIGHT_MAX_RETRIES,
      backoff_factor=1,
      status_forcelist=[500, 502, 504],
      allowed_methods=["GET", "POST"],
      respect_retry_after_header=False,
      raise_on_status=False,
  )
  session.adapters.pop("http://", None)
  policy = getattr(session, "cloud_host_policy", None)
  adapter = security_validators.AllowlistedHTTPAdapter(
      max_retries=retry,
      policy=policy,
      default_timeout=security_validators.DEFAULT_HTTP_TIMEOUT,
  )
  session.mount("https://", adapter)


def validate_certificate_auth(config, current_logger=None) -> tuple[bool, str]:
  """Verifies that certificate-based SharePoint REST authentication works.

  Uses only the permissions the scan already requires:
  1. Resolves the tenant SharePoint domain via Graph (client secret auth).
  2. Acquires a certificate-signed token for that domain for every app.
  3. Calls the SharePoint REST root web endpoint with each token.

  This function performs no UI work and is safe to run on a worker thread.

  Returns:
    Tuple of (success, detail). On success, detail is the SharePoint domain.
    On failure, detail is a diagnostic message intended for logs only.

  Raises:
    ThrottledError: Microsoft throttled one of the requests (HTTP 429/503).
      Raised immediately instead of waiting out Retry-After.
  """
  log = current_logger or (lambda _msg: None)
  cred_error = validate_credentials(config)
  if cred_error:
    return False, cred_error
  try:
    with TokenManager(
        tenant_id=config.tenant_id,
        client_ids=config.client_ids,
        client_secrets=config.client_secrets,
        concurrency=1,
        retries=config.retries,
        backoff=config.backoff,
    ) as graph_manager:
      _apply_preflight_retry_policy(graph_manager.session)
      _apply_preflight_retry_policy(graph_manager.token_session)
      _call_raising_throttling(
          lambda: graph_manager.authenticate_all(current_logger), _STAGE_SIGN_IN
      )
      graph_token = graph_manager.get_valid_token_slot()
      log("Certificate check: looking up the SharePoint address via Microsoft Graph...")
      resp = graph_manager.session.get(
          f"{GRAPH_BASE_URL}/sites/root?$select=webUrl",
          headers={"Authorization": f"Bearer {graph_token['token']}"},
          timeout=security_validators.DEFAULT_HTTP_TIMEOUT,
      )
      _raise_if_throttled(resp, _STAGE_RESOLVE_DOMAIN)
      if resp.status_code != 200:
        return False, (
            f"Unable to resolve SharePoint root site (HTTP {resp.status_code}):"
            f" {redactor.format_http_error(resp)}"
        )
      web_url = resp.json().get("webUrl", "")

    try:
      validated_web_url = security_validators.validate_sharepoint_url(web_url)
    except ValueError as err:
      return False, f"Unable to resolve SharePoint domain: {err}"
    domain = (urlparse(validated_web_url).hostname or "").lower()
    if not domain:
      return False, "Unable to resolve SharePoint domain."

    with CertTokenManager(
        tenant_id=config.tenant_id,
        client_ids=config.client_ids,
        client_secrets=config.client_secrets,
        concurrency=1,
        retries=config.retries,
        backoff=config.backoff,
    ) as cert_manager:
      _apply_preflight_retry_policy(cert_manager.session)
      _apply_preflight_retry_policy(cert_manager.token_session)
      cert_manager.load_all_certificates(current_logger)
      log(f"Certificate check: requesting a certificate-based SharePoint token for {domain}...")
      _call_raising_throttling(
          lambda: cert_manager.ensure_domain_authenticated(domain, current_logger),
          _STAGE_CERT_TOKEN,
      )
      # With concurrency=1 the domain pool holds exactly one slot per app.
      for _ in cert_manager.apps:
        token_data = cert_manager.get_valid_token_slot(domain, current_logger)
        resp = cert_manager.session.get(
            f"https://{domain}/_api/web?$select=Title",
            headers={
                "Authorization": f"Bearer {token_data['token']}",
                "Accept": "application/json;odata=nometadata",
            },
            timeout=security_validators.DEFAULT_HTTP_TIMEOUT,
            allow_redirects=False,
        )
        _raise_if_throttled(resp, _STAGE_SHAREPOINT)
        if resp.status_code != 200:
          return False, (
              "SharePoint REST check failed for App"
              f" {token_data['client_id'][:5]}... (HTTP {resp.status_code}):"
              f" {redactor.format_http_error(resp)}"
          )
    return True, domain
  except ThrottledError:
    raise
  except Exception as e:  # pylint: disable=broad-except
    # Surface any pre-flight failure as (False, message) so the UI can offer Retry.
    return False, str(e)


def run_certificate_auth_check(tool, config, ctk) -> bool:
  """Runs the certificate auth check behind a blocking progress dialog.

  The check runs on a worker thread so the window stays responsive. On failure,
  a Retry/Cancel popup is shown; Retry re-runs the check, Cancel aborts. If
  Microsoft throttles the app (HTTP 429/503), the check stops immediately and a
  dedicated throttling popup states when to retry.

  Returns:
    True if certificate authentication succeeded, False if the user cancelled.
  """
  while True:
    outcome = {}

    dialog = ctk.CTkToplevel(tool)
    dialog.title("Verifying Certificate")
    dialog.geometry("440x150")
    dialog.resizable(False, False)
    dialog.configure(fg_color=COLOR_SURFACE)
    dialog.transient(tool)
    dialog.grab_set()

    parent_x = tool.winfo_rootx()
    parent_y = tool.winfo_rooty()
    parent_w = tool.winfo_width()
    parent_h = tool.winfo_height()
    x = parent_x + (parent_w - 440) // 2
    y = parent_y + (parent_h - 150) // 2
    dialog.geometry(f"+{x}+{y}")

    # The in-flight check cannot be interrupted, so ignore the close button.
    dialog.protocol("WM_DELETE_WINDOW", lambda: None)

    pad_frame = ctk.CTkFrame(dialog, fg_color="transparent")
    pad_frame.pack(fill="both", expand=True, padx=24, pady=24)

    ctk.CTkLabel(
        pad_frame,
        text="Verifying certificate authentication...",
        font=FONT_BODY_BOLD,
        text_color=COLOR_TEXT_MAIN,
        anchor="w",
    ).pack(anchor="w", pady=(0, 16))

    progress = ctk.CTkProgressBar(
        pad_frame, mode="indeterminate", progress_color=COLOR_PRIMARY
    )
    progress.pack(fill="x")
    progress.start()

    def _worker():
      try:
        outcome["result"] = validate_certificate_auth(config, tool.log_msg)
      except ThrottledError as throttled:
        outcome["throttled"] = throttled
      except Exception as error:  # pylint: disable=broad-except
        # Prevent unexpected worker exceptions from escaping silently or hanging UI polling.
        outcome["result"] = (False, f"Unexpected error: {error}")
      finally:
        # Always signal completion so the progress dialog can never hang.
        outcome["done"] = True

    def _poll():
      if outcome.get("done"):
        progress.stop()
        dialog.grab_release()
        dialog.destroy()
      else:
        dialog.after(200, _poll)

    tool.log_msg("Verifying certificate authentication with Microsoft...")
    threading.Thread(target=_worker, daemon=True).start()
    dialog.after(200, _poll)
    tool.wait_window(dialog)

    throttled = outcome.get("throttled")
    if throttled is not None:
      logger.warning(f"Certificate authentication check stopped: {throttled.log_message}")
      tool.log_msg(f"Certificate authentication check stopped: {throttled.log_message}")
      retry = messagebox.askretrycancel(
          title=throttled.dialog_title,
          message=throttled.dialog_message,
          icon="warning",
          parent=tool,
      )
      if not retry:
        logger.info("Certificate authentication check cancelled by user (throttled).")
        return False
      continue

    success, detail = outcome.get("result", (False, "Check did not complete."))
    if success:
      tool.log_msg(f"Certificate authentication verified for {detail}.")
      _remove_pending_legacy_certificates(tool)
      return True

    logger.error(f"Certificate authentication check failed: {detail}")
    tool.log_msg(f"Certificate authentication check failed: {detail}")

    retry = messagebox.askretrycancel(
        title="Certificate Authentication Failed",
        message=(
            "Certificate authentication is not working. Please check that you"
            " have uploaded the certificate and that your credentials are"
            " correct."
        ),
        icon="warning",
        parent=tool,
    )
    if not retry:
      logger.info("Certificate authentication check cancelled by user.")
      return False


SHALLOW_NA_COLS = [
    "Shortcut Count",
    "Folder Count > Depth Limit 100",
    "File Count > Depth Limit 100",
]

LARGE_RESOURCE_COL = "Entities with > 500k item count"
DEEP_SCAN_RECOMMENDED_FILENAME = "DeepScanRecommended.csv"
VERSIONS_CORPUS_COL = "Corpus Size (incl. Versions)"
VERSIONS_FILE_COUNT_COL = "Estimated File Count (incl. Versions)"


def _calculate_batches_with_na_columns(tool, df: pd.DataFrame, license_metrics: dict):
  """Runs batch calculation, temporarily treating 'N/A' metric columns as 0.

  Only columns that actually contain 'N/A' values (e.g. from a Shallow Scan or
  an uploaded Shallow Scan site report) are coerced and restored afterwards, so
  real Deep Scan values are preserved for display.
  """
  df = df.copy()
  na_cols = [
      col
      for col in SHALLOW_NA_COLS
      if col in df.columns
      and df[col].astype(str).str.strip().str.upper().str.startswith("N/A").any()
  ]
  for col in na_cols:
    df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

  df_final, batches_list, total_eta, buckets = tool.calculate_migration_batches(
      df, license_metrics
  )

  # Restore N/A display values for metrics unsupported by Shallow Scan
  for col in na_cols:
    if col in df_final.columns:
      df_final[col] = "N/A"
  if "Shortcut Count" in na_cols:
    for b in batches_list:
      b["shortcut_count"] = "N/A"
    for bucket in buckets:
      for b in bucket.get("batches", []):
        b["shortcut_count"] = "N/A"

  return df_final, batches_list, total_eta, buckets


def get_large_resource_banner_text(tool, data: dict):
  """Returns the Shallow Scan warning banner for entities with >500k items.

  Sites containing these entities are still planned into migration batches, but
  the entities must be split into smaller entities before migration. Live API
  scans show the banner when the scan was a Shallow Scan; uploaded site reports
  (ETA recalculation only) follow the Shallow Scan toggle. Returns None when
  Shallow Scan does not apply or when there are no >500k entities.
  """
  large_entity_count = int(data.get("tenantLevelLargeResourceCount", 0) or 0)
  if large_entity_count <= 0:
    return None

  if getattr(tool, "skipped_actual_scan", False):
    is_shallow = getattr(tool, "val_shallow_scan", False)
  else:
    is_shallow = bool(data.get("isShallowScan"))
  if not is_shallow:
    return None

  entity_label = "entity contains" if large_entity_count == 1 else "entities contain"
  return (
      f"⚠️ {large_entity_count:,} {entity_label} items >500k. Entities with >500k items"
      " must be split into smaller entities before migration.\n"
      f"See {DEEP_SCAN_RECOMMENDED_FILENAME} in suggested_batches."
  )


def get_deep_scan_recommended_mask(tool, df: pd.DataFrame) -> pd.Series:
  """Flags sites containing >500k-item entities when Shallow Scan applies.

  Driven solely by the Shallow Scan toggle. When the toggle is off, no site is
  flagged (Deep Scan behavior), even for an uploaded Shallow Scan site report.
  The >500k count is based on active items only; the file count estimate
  including versions never affects it. Flagged sites are exported to
  outputs/<ts>/suggested_batches/DeepScanRecommended.csv.
  """
  if not getattr(tool, "val_shallow_scan", False) or LARGE_RESOURCE_COL not in df.columns:
    return pd.Series(False, index=df.index)
  return pd.to_numeric(df[LARGE_RESOURCE_COL], errors="coerce").fillna(0) > 0


def uses_version_estimates(tool, data: dict) -> bool:
  """Whether the Shallow Scan versions-inclusive corpus/file estimate applies.

  True only when the 'Include Historical File Versions' checkbox is on AND the
  data carries the estimate (a live Shallow Scan with versions enabled, or an
  uploaded site report containing the versions columns).
  """
  return bool(
      getattr(tool, "val_include_file_versions", False)
      and data.get("hasVersionEstimates")
  )


def _calculate_batches_with_version_estimates(
    tool, df: pd.DataFrame, license_metrics: dict
):
  """Plans with versions-inclusive Corpus Size / File Count when available.

  When the versions columns are present, ETAs are computed on the corpus size
  and estimated file count including versions. Active (current version)
  values are restored afterwards for display in the site report and Batch
  Details.
  """
  if VERSIONS_CORPUS_COL not in df.columns or VERSIONS_FILE_COUNT_COL not in df.columns:
    return _calculate_batches_with_na_columns(tool, df, license_metrics)

  active_size = dict(
      zip(df["Site Id"], pd.to_numeric(df["Corpus Size"], errors="coerce").fillna(0))
  )
  active_files = dict(
      zip(df["Site Id"], pd.to_numeric(df["File Count"], errors="coerce").fillna(0))
  )

  df_plan = df.copy()
  df_plan["Corpus Size"] = pd.to_numeric(df[VERSIONS_CORPUS_COL], errors="coerce").fillna(0)
  df_plan["File Count"] = pd.to_numeric(df[VERSIONS_FILE_COUNT_COL], errors="coerce").fillna(0)

  df_final, batches_list, total_eta, buckets = _calculate_batches_with_na_columns(
      tool, df_plan, license_metrics
  )

  df_final["Corpus Size"] = df_final["Site Id"].map(active_size).fillna(0)
  df_final["File Count"] = df_final["Site Id"].map(active_files).fillna(0).astype(int)
  # Bucket batches are the same dict objects, so this updates both views.
  for b in batches_list:
    site_ids = b["df_subset"]["Site Id"]
    b["corpus_size"] = float(sum(active_size.get(s, 0) for s in site_ids))
    b["file_count"] = int(sum(active_files.get(s, 0) for s in site_ids))

  return df_final, batches_list, total_eta, buckets


def calculate_shallow_scan_batches(tool, df: pd.DataFrame, license_metrics: dict):
  """Plans migration batches for every site, including ones with >500k items.

  Sites with >500k-item entities are planned like any other site. During
  Shallow Scan they are additionally reported in DeepScanRecommended.csv (see
  get_deep_scan_recommended_mask), since those entities must be split into
  smaller entities before migration. When the versions columns are present,
  ETAs include the estimated file versions.
  """
  large_site_count = int(get_deep_scan_recommended_mask(tool, df).sum())
  if large_site_count > 0:
    tool.log_msg(
        f"[Shallow Scan] Including {large_site_count} site(s) with >500k items in batch"
        " planning. Entities with >500k items must be split into smaller entities"
        " before migration."
    )
  return _calculate_batches_with_version_estimates(tool, df, license_metrics)
