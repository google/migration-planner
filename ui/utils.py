import tkinter as tk
from datetime import datetime
import threading
from tkinter import filedialog, messagebox

import customtkinter as ctk

from util import provenance
from util import run_logger
from util.cloud_environment import get_cloud_profile
from util.constants import *

CLOUD_CHANGE_HINT = "To change the cloud, use ← Back to Selector."
_CONFIRM_POLL_SECONDS = 0.1


def build_cloud_info_row(parent, ctk, profile=None):
  """Renders the read-only Cloud row at the top of a credentials card."""
  active_profile = get_cloud_profile() if profile is None else profile

  row = ctk.CTkFrame(parent, fg_color="transparent")
  row.pack(fill="x", pady=(0, 10))

  ctk.CTkLabel(
      row,
      text="Cloud",
      width=100,
      anchor="w",
      text_color=COLOR_TEXT_SUB,
  ).pack(side="left", anchor="n", pady=(2, 0))

  info_col = ctk.CTkFrame(row, fg_color="transparent")
  info_col.pack(side="left", fill="x", expand=True)

  ctk.CTkLabel(
      info_col,
      text=active_profile.summary_text,
      font=FONT_BODY_BOLD,
      text_color=COLOR_TEXT_MAIN,
      anchor="w",
      justify="left",
      wraplength=700,
  ).pack(anchor="w")

  ctk.CTkLabel(
      info_col,
      text=CLOUD_CHANGE_HINT,
      font=FONT_BODY_SMALL,
      text_color=COLOR_TEXT_SUB,
      anchor="w",
      justify="left",
  ).pack(anchor="w")


def make_overprivilege_confirmer(root, stop_event=None, ask=None):
  """Returns a callback that asks whether to continue with extra app permissions.

  The callback has the signature the token managers expect:
  confirm(client_id, roles) -> bool. Build one per scan run and pass it to
  every sign-in of that run.

  Scans run on worker threads, so the dialog is scheduled on the Tk main thread
  with root.after() and the worker waits for the answer. An application is
  asked again only when a later sign-in reports permissions that were not in a
  question already answered with Yes; a No is remembered for the whole run.

  Args:
    root: Tk widget that owns the dialog and provides after().
    stop_event: Event that is set when the user stops the scan. While it is
      set the callback answers False without waiting for the dialog.
    ask: Dialog function with the signature of messagebox.askyesno. Tests
      pass their own so that no display is needed.
  """
  ask_fn = ask if ask is not None else messagebox.askyesno
  lock = threading.Lock()
  approved_roles = {}
  declined_clients = set()

  def _stopped():
    return stop_event is not None and stop_event.is_set()

  def _show_dialog(client_id, roles):
    role_lines = "\n".join(f"  \u2022 {role}" for role in sorted(roles))
    return bool(
        ask_fn(
            title="Extra App Permissions",
            message=(
                f"App {str(client_id)[:5]}... has permissions that this scan"
                f" does not need:\n\n{role_lines}\n\n"
                "A dedicated App Registration for each workload, with only the"
                " required permissions, is recommended.\n\n"
                "Continue the scan with these permissions?"
            ),
            icon="warning",
            default="no",
            parent=root,
        )
    )

  def _ask_on_ui_thread(client_id, roles):
    if threading.current_thread() is threading.main_thread():
      return _show_dialog(client_id, roles)
    answered = threading.Event()
    answers = []

    def _run_dialog():
      try:
        answers.append(_show_dialog(client_id, roles))
      except Exception as error:  # pylint: disable=broad-except
        run_logger.log(f"Permission confirmation dialog failed: {error}")
        answers.append(False)
      finally:
        answered.set()

    try:
      root.after(0, _run_dialog)
    except Exception as error:  # pylint: disable=broad-except
      # The window is gone, so nobody can answer.
      run_logger.log(f"Permission confirmation could not be shown: {error}")
      return False
    while not answered.wait(_CONFIRM_POLL_SECONDS):
      if _stopped():
        return False
    return bool(answers and answers[0])

  def confirm(client_id, roles):
    flagged = set(roles or ())
    if not flagged:
      return True
    # The lock keeps one dialog open at a time and makes the answer visible
    # to sign-ins waiting on other threads.
    with lock:
      if client_id in declined_clients:
        return False
      new_roles = flagged - approved_roles.get(client_id, set())
      if not new_roles:
        return True
      if _stopped():
        return False
      if _ask_on_ui_thread(client_id, new_roles):
        approved_roles.setdefault(client_id, set()).update(flagged)
        return True
      declined_clients.add(client_id)
      return False

  return confirm


class ToolTip:
  """Lightweight hover tooltip for Tkinter and CustomTkinter widgets."""

  def __init__(self, widget, text: str, delay_ms: int = 350, wraplength: int = 340):
    self.widget = widget
    self.text = text
    self.delay_ms = delay_ms
    self.wraplength = wraplength
    self._after_id = None
    self._tip_window = None
    self._bind_widget_tree(widget)

  def _bind_widget_tree(self, root_widget) -> None:
    """Binds hover/dismiss events on the widget and all descendants."""
    stack = [root_widget]
    visited = set()
    while stack:
      node = stack.pop()
      node_id = id(node)
      if node_id in visited:
        continue
      visited.add(node_id)

      bind = getattr(node, "bind", None)
      if callable(bind):
        bind("<Enter>", self._on_enter, add="+")
        bind("<Leave>", self._on_leave, add="+")
        bind("<ButtonPress>", self._on_leave, add="+")
        bind("<Destroy>", self._on_destroy, add="+")

      get_children = getattr(node, "winfo_children", None)
      if callable(get_children):
        try:
          stack.extend(get_children())
        except Exception:
          pass

  def _on_enter(self, _event=None) -> None:
    self._cancel_scheduled()
    after = getattr(self.widget, "after", None)
    if callable(after):
      self._after_id = after(self.delay_ms, self._show)

  def _on_leave(self, _event=None) -> None:
    self._cancel_scheduled()
    self._hide()

  def _on_destroy(self, _event=None) -> None:
    self._cancel_scheduled()
    self._hide()

  def _cancel_scheduled(self) -> None:
    if self._after_id is not None:
      after_cancel = getattr(self.widget, "after_cancel", None)
      if callable(after_cancel):
        try:
          after_cancel(self._after_id)
        except Exception:
          pass
      self._after_id = None

  def _show(self) -> None:
    self._after_id = None
    if self._tip_window is not None:
      return
    try:
      if not self.widget.winfo_exists():
        return
      x = self.widget.winfo_rootx() + 16
      y = self.widget.winfo_rooty() + self.widget.winfo_height() + 6
    except Exception:
      return

    tip = tk.Toplevel(self.widget)
    tip.wm_overrideredirect(True)
    try:
      tip.wm_attributes("-topmost", True)
    except Exception:
      pass
    tip.wm_geometry(f"+{x}+{y}")

    frame = tk.Frame(
        tip,
        background=COLOR_SURFACE,
        highlightbackground=COLOR_OUTLINE,
        highlightthickness=1,
        bd=0,
    )
    frame.pack()
    label = tk.Label(
        frame,
        text=self.text,
        justify="left",
        wraplength=self.wraplength,
        background=COLOR_SURFACE,
        foreground=COLOR_TEXT_MAIN,
        font=FONT_BODY_SMALL,
        padx=10,
        pady=6,
    )
    label.pack()
    self._tip_window = tip

  def _hide(self) -> None:
    tip = self._tip_window
    self._tip_window = None
    if tip is not None:
      try:
        tip.destroy()
      except Exception:
        pass
def build_configuration_view(self, ctk):
  """Builds the Configuration View."""
  self.view_config = ctk.CTkFrame(self.view_container, fg_color="transparent")
  self.view_config.grid_columnconfigure(0, weight=1)
  self.view_config.grid_rowconfigure(2, weight=1)

def build_header(self, ctk):
  # Header
  header_container = ctk.CTkFrame(self.view_config, fg_color="transparent")
  header_container.grid(row=0, column=0, sticky="w", padx=25, pady=(20, 5))
  ctk.CTkLabel(
      header_container,
      text="How would you like to provide data?",
      font=FONT_HEADER_MEDIUM,
      text_color=COLOR_TEXT_MAIN,
  ).pack(anchor="w")

def build_status_line(self, ctk):
  status_container = ctk.CTkFrame(self.view_config, fg_color="transparent")
  status_container.grid(row=1, column=0, sticky="w", padx=25, pady=(0, 20))
  ctk.CTkLabel(
      status_container,
      text="✔",
      text_color=COLOR_SUCCESS,
      font=FONT_BODY_MEDIUM,
  ).pack(side="left")
  ctk.CTkLabel(
      status_container,
      text=(
          " Data stays on your device. We never transmit credentials or data"
          " externally."
      ),
      font=FONT_BODY_MEDIUM,
      text_color=COLOR_TEXT_SUB,
  ).pack(side="left", padx=(5, 0))

def build_mail_input_frame(self, ctk):
  self.scroll_connect = ctk.CTkScrollableFrame(
    self.view_config,
    fg_color="transparent",
    scrollbar_button_color="white",
    scrollbar_button_hover_color=COLOR_SECONDARY_HOVER,
  )
  self.scroll_connect.grid(row=2, column=0, sticky="nsew", padx=15)

  ctk.CTkLabel(
      self.scroll_connect,
      text="Connect your Microsoft Azure account to fetch the data.",
      font=("Roboto", 13),
      text_color=COLOR_TEXT_SUB,
  ).pack(anchor="w", pady=(0, 15))

  # Input Container
  inputs_frame = ctk.CTkFrame(
      self.scroll_connect,
      fg_color=COLOR_SURFACE,
      border_color=COLOR_OUTLINE_LIGHT,
      border_width=1,
      corner_radius=8,
  )
  inputs_frame.pack(fill="x", pady=5)

  inner_pad = ctk.CTkFrame(inputs_frame, fg_color="transparent")
  inner_pad.pack(fill="x", padx=15, pady=15)

  build_cloud_info_row(inner_pad, ctk)
  self.create_entry(inner_pad, "Tenant ID", self.tenant_id)
  self.create_entry(inner_pad, "Client ID", self.client_ids)
  self.create_entry(inner_pad, "Client Secret", self.client_secrets, show="*")

def build_eo_resource_checkbox_list(self, ctk):
  profile = get_cloud_profile()
  ctk.CTkLabel(
      self.adv_frame,
      text="Scan Settings",
      font=FONT_BODY_BOLD,
      text_color=COLOR_TEXT_MAIN,
  ).pack(anchor="w", padx=15, pady=(10, 15))
  scan_options_frame = ctk.CTkFrame(self.adv_frame, fg_color="transparent")
  scan_options_frame.pack(fill="x", padx=15)
  ctk.CTkCheckBox(
      scan_options_frame,
      text="Contacts",
      variable=self.scan_contact,
      corner_radius=4,
      fg_color=COLOR_PRIMARY,
      border_color=COLOR_TEXT_SUB,
      state="normal" if profile.supports_contacts else "disabled",
  ).pack(side="left", padx=10)
  ctk.CTkCheckBox(
      scan_options_frame,
      text="Calendars",
      variable=self.scan_calendar,
      corner_radius=4,
      fg_color=COLOR_PRIMARY,
      border_color=COLOR_TEXT_SUB,
  ).pack(side="left", padx=10)
  ctk.CTkCheckBox(
      scan_options_frame,
      text="Emails",
      variable=self.scan_email,
      corner_radius=4,
      fg_color=COLOR_PRIMARY,
      border_color=COLOR_TEXT_SUB,
      state="disabled",
  ).pack(side="left", padx=10)
  ctk.CTkCheckBox(
      scan_options_frame,
      text="Encrypted Emails",
      variable=self.scan_encrypted_email,
      corner_radius=4,
      fg_color=COLOR_PRIMARY,
      border_color=COLOR_TEXT_SUB,
  ).pack(side="left", padx=10)
  ctk.CTkCheckBox(
      scan_options_frame,
      text="In-Place Archives",
      variable=self.scan_in_place_archives,
      corner_radius=4,
      fg_color=COLOR_PRIMARY,
      border_color=COLOR_TEXT_SUB,
      state="normal" if profile.supports_in_place_archives else "disabled",
  ).pack(side="left", padx=10)
  ctk.CTkCheckBox(
      scan_options_frame,
      text="Shared Mails",
      variable=self.scan_shared_mail_boxes,
      corner_radius=4,
      fg_color=COLOR_PRIMARY,
      border_color=COLOR_TEXT_SUB,
  ).pack(side="left", padx=10)
  ctk.CTkCheckBox(
      scan_options_frame,
      text="Group Mailboxes",
      variable=self.scan_group_mail_boxes,
      corner_radius=4,
      fg_color=COLOR_PRIMARY,
      border_color=COLOR_TEXT_SUB,
      state="normal" if profile.supports_group_mailboxes else "disabled",
  ).pack(side="left", padx=10)
  ctk.CTkLabel(
      self.adv_frame,
      text="* Only root contacts are scanned.",
      font=FONT_BODY_SMALL,
      text_color=COLOR_TEXT_SUB,
  ).pack(
      anchor="w",
      padx=25,
      pady=(2, 0 if profile.unavailable_data_note else 5),
  )
  if profile.unavailable_data_note:
    ctk.CTkLabel(
        self.adv_frame,
        text=profile.unavailable_data_note,
        font=FONT_BODY_SMALL,
        text_color=COLOR_TEXT_SUB,
    ).pack(anchor="w", padx=25, pady=(0, 5))

def build_eo_additional_settings(self, ctk):
  ctk.CTkLabel(
      self.adv_frame,
      text="Additional Settings",
      font=FONT_BODY_BOLD,
      text_color=COLOR_TEXT_MAIN,
  ).pack(anchor="w", padx=15, pady=(10, 5))

  additional_settings_frame = ctk.CTkFrame(self.adv_frame, fg_color="transparent")
  additional_settings_frame.pack(fill="x", padx=15)

  ctk.CTkCheckBox(
      additional_settings_frame,
      text="Use Recursive Email folder hierarchy Scan for Email Counts",
      variable=self.recursive_email_scan,
      corner_radius=4,
      fg_color=COLOR_PRIMARY,
      border_color=COLOR_TEXT_SUB,
  ).pack(side="left", padx=10)


def build_concurrency_settings_slider(self, ctk, useConcurrencyHeading=False):
  if useConcurrencyHeading:
    ctk.CTkLabel(
      self.adv_frame,
      text="Concurrency Settings",
      font=FONT_BODY_BOLD,
      text_color=COLOR_TEXT_MAIN,
    ).pack(anchor="w", padx=15, pady=(15, 5))

  concurrency_frame = ctk.CTkFrame(self.adv_frame, fg_color="transparent")
  concurrency_frame.pack(fill="x", padx=15)

  ctk.CTkLabel(
      concurrency_frame, text="Concurrency:", text_color=COLOR_TEXT_SUB
  ).grid(row=0, column=0, sticky="w", padx=5, pady=5)
  slider = ctk.CTkSlider(
      concurrency_frame,
      from_=10,
      to=100,
      number_of_steps=9,
      variable=self.concurrency,
  )
  slider.grid(row=0, column=1, sticky="ew", padx=5, pady=5)
  ctk.CTkLabel(
      concurrency_frame,
      textvariable=self.concurrency,
      text_color=COLOR_TEXT_MAIN,
      width=30,
  ).grid(row=0, column=2, sticky="w", padx=5)
  ctk.CTkLabel(
      self.adv_frame,
      text=(
          "* Reduce concurrency if your CPU is slowing down or you see"
          " throttling errors in your logs."
      ),
      font=FONT_BODY_SMALL,
      text_color=COLOR_TEXT_SUB,
  ).pack(anchor="w", padx=25, pady=(2, 5))

  if SHOW_LOAD_MULTIPLIER:
    self.create_grid_entry(
        concurrency_frame, 1, 0, "Load Multiplier:", self.load_multiplier
    )

def build_migration_plan_options(self, ctk, max_parallel_batches, parallel_batches_disclaimer=None):
  ctk.CTkLabel(
    self.adv_frame,
    text="Migration Plan Options",
    font=FONT_BODY_BOLD,
    text_color=COLOR_TEXT_MAIN,
  ).pack(anchor="w", padx=15, pady=(15, 5))

  eta_settings_frame = ctk.CTkFrame(self.adv_frame, fg_color="transparent")
  eta_settings_frame.pack(fill="x", padx=15)

  ctk.CTkLabel(
      eta_settings_frame, text="Parallel Batches:", text_color=COLOR_TEXT_SUB
  ).grid(row=1, column=3, sticky="w", padx=5, pady=5)
  slider_parallel_batches = ctk.CTkSlider(
      eta_settings_frame,
      from_=1,
      to=max_parallel_batches,
      number_of_steps=max_parallel_batches - 1,
      variable=self.parallel_batches,
  )
  slider_parallel_batches.grid(row=1, column=4, sticky="ew", padx=5, pady=5)
  ctk.CTkLabel(
      eta_settings_frame,
      textvariable=self.parallel_batches,
      text_color=COLOR_TEXT_MAIN,
      width=40,
  ).grid(row=1, column=5, sticky="w", padx=5)

  ctk.CTkLabel(
      self.adv_frame,
      text=(
          "* The migration plan will simulate running this many batches in parallel."
      ),
      font=FONT_BODY_SMALL,
      text_color=COLOR_TEXT_SUB,
  ).pack(anchor="w", padx=25, pady=(2, 0 if parallel_batches_disclaimer else 15))

  if parallel_batches_disclaimer:
    ctk.CTkLabel(
        self.adv_frame,
        text=parallel_batches_disclaimer,
        font=FONT_BODY_SMALL,
        text_color=COLOR_TEXT_SUB,
        justify="left",
    ).pack(anchor="w", padx=25, pady=(2, 15))

def build_advanced_settings_frame(self, ctk):
  self.adv_frame = ctk.CTkFrame(
      self.scroll_connect, fg_color=COLOR_SURFACE_VARIANT, corner_radius=12
  )
  self.adv_visible = False
  self.btn_adv = ctk.CTkButton(
      self.scroll_connect,
      text="Show Advanced Settings ▼",
      command=self.toggle_adv,
      fg_color="transparent",
      text_color=COLOR_PRIMARY,
      hover=False,
      anchor="w",
  )
  self.btn_adv.pack(anchor="w", pady=(15, 5))

def build_file_distribution_bucket_ranges(self, ctk):
  """Builds input fields for file distribution bucket ranges."""
  ctk.CTkLabel(
      self.adv_frame,
      text="File Distribution Bucket Ranges",
      font=FONT_BODY_BOLD,
      text_color=COLOR_TEXT_MAIN,
  ).pack(anchor="w", padx=15, pady=(15, 2))

  ctk.CTkLabel(
      self.adv_frame,
      text="* Define file size ranges (in KB) to analyze file distribution.",
      font=FONT_BODY_SMALL,
      text_color=COLOR_TEXT_SUB,
  ).pack(anchor="w", padx=15, pady=(0, 5))

  ranges_frame = ctk.CTkFrame(self.adv_frame, fg_color="transparent")
  ranges_frame.pack(fill="x", padx=15)

  self.file_bucket_ranges = []

  def remove_row(frame, l_var, u_var):
    frame.destroy()
    if (l_var, u_var) in self.file_bucket_ranges:
      self.file_bucket_ranges.remove((l_var, u_var))

  def add_row(lower="", upper=""):
    row_frame = ctk.CTkFrame(ranges_frame, fg_color="transparent")
    row_frame.pack(fill="x", pady=2)

    lower_var = ctk.StringVar(value=lower)
    upper_var = ctk.StringVar(value=upper)

    def on_trace(var):
        val = var.get()
        if val.isdigit() or val == "INF" or val == "":
            return
        if "INF".startswith(val.upper()):
            var.set(val.upper())
        else:
            var.set("".join(c for c in val if c.isdigit()))

    lower_var.trace_add("write", lambda *args, v=lower_var: on_trace(v))
    upper_var.trace_add("write", lambda *args, v=upper_var: on_trace(v))

    lower_entry = ctk.CTkEntry(row_frame, placeholder_text="0", textvariable=lower_var, width=100, font=FONT_BODY_MEDIUM)
    lower_entry.pack(side="left", padx=5)
    ctk.CTkLabel(row_frame, text="KB", text_color=COLOR_TEXT_SUB, font=FONT_BODY_MEDIUM).pack(side="left", padx=2)

    ctk.CTkLabel(row_frame, text="-", text_color=COLOR_TEXT_SUB, font=FONT_BODY_MEDIUM).pack(side="left", padx=5)

    upper_entry = ctk.CTkEntry(row_frame, placeholder_text="100", textvariable=upper_var, width=100, font=FONT_BODY_MEDIUM)
    upper_entry.pack(side="left", padx=5)
    ctk.CTkLabel(row_frame, text="KB", text_color=COLOR_TEXT_SUB, font=FONT_BODY_MEDIUM).pack(side="left", padx=2)

    btn_remove = ctk.CTkButton(
        row_frame,
        text="🗑",
        width=30,
        fg_color="transparent",
        text_color=COLOR_ERROR,
        hover_color=COLOR_SECONDARY_HOVER,
        font=FONT_ICON_MEDIUM,
        command=lambda f=row_frame, l=lower_var, u=upper_var: remove_row(f, l, u)
    )
    btn_remove.pack(side="left", padx=10)

    self.file_bucket_ranges.append((lower_var, upper_var))

  # Default rows
  add_row("0", "100")
  add_row("101", "1000")
  add_row("1001", "INF")

  btn_add = ctk.CTkButton(
      self.adv_frame,
      text="Add Row",
      command=lambda: add_row("", ""),
      width=80,
      fg_color="transparent",
      border_width=1,
      border_color=COLOR_OUTLINE,
      text_color=COLOR_PRIMARY,
      hover_color=COLOR_SECONDARY_HOVER,
      font=FONT_BODY_MEDIUM,
  )
  btn_add.pack(anchor="w", padx=15, pady=(5, 15))

def build_large_resource_limit_input(self, ctk, min_val=2, max_val=10, increment=1):
  """Builds slider for lower count limit for large resources."""
  limit_frame = ctk.CTkFrame(self.adv_frame, fg_color="transparent")
  limit_frame.pack(fill="x", padx=15, pady=(15, 2))

  ctk.CTkLabel(
      limit_frame,
      text="Lower count limit for Large Resources:",
      font=FONT_BODY_BOLD,
      text_color=COLOR_TEXT_MAIN,
  ).pack(side="left", padx=5)

  self.large_resource_limit_var = ctk.IntVar(value=min_val)
  
  steps = (max_val - min_val) // increment
  
  slider = ctk.CTkSlider(
      limit_frame,
      from_=min_val,
      to=max_val,
      number_of_steps=steps,
      variable=self.large_resource_limit_var,
      width=200
  )
  slider.pack(side="left", padx=5)

  ctk.CTkLabel(
      limit_frame,
      textvariable=self.large_resource_limit_var,
      font=FONT_BODY_MEDIUM,
      text_color=COLOR_TEXT_MAIN,
      width=50
  ).pack(side="left", padx=5)

  ctk.CTkLabel(
      self.adv_frame,
      text="* Flag resources (like folders, subsites) with item counts greater than this limit.",
      font=FONT_BODY_SMALL,
      text_color=COLOR_TEXT_SUB,
  ).pack(anchor="w", padx=20, pady=(0, 15))


def render_unverified_input_banner(
    parent, ctk_mod, watermark_text: str | None = None
) -> None:
  """Renders a watermark banner when results rely on pre-filled CSV counts."""
  text = watermark_text or provenance.UNVERIFIED_MANUAL_INPUT_WATERMARK
  banner = ctk_mod.CTkFrame(
      parent,
      fg_color="#FEF7E0",
      border_color=COLOR_P90_BATCH,
      border_width=1,
      corner_radius=8,
  )
  banner.pack(fill="x", padx=10, pady=(0, 10))
  ctk_mod.CTkLabel(
      banner,
      text=f"⚠️ {text}",
      font=FONT_BODY_BOLD,
      text_color=COLOR_TEXT_MAIN,
      justify="left",
      wraplength=850,
  ).pack(anchor="w", padx=12, pady=8)


class LogControlsMixin:
  """Shared footer support-bundle export, PII-redaction toggle, and cleanup controls."""

  def _init_log_controls_state(self):
    self.redact_pii_on_export = ctk.BooleanVar(value=True)

  def _clear_log_footer_controls(self):
    for attr in ("btn_export_logs", "chk_redact_pii", "btn_cleanup_data"):
      widget = self.__dict__.get(attr)
      if widget is not None:
        widget.destroy()
        setattr(self, attr, None)

  def _mount_export_log_controls(self):
    if "redact_pii_on_export" not in self.__dict__:
      self._init_log_controls_state()

    self.btn_export_logs = ctk.CTkButton(
        self.footer,
        text="Export Support Bundle",
        command=self.export_support_bundle,
        fg_color=COLOR_TONAL_BG,
        text_color=COLOR_TONAL_TEXT,
        hover_color=COLOR_TONAL_HOVER,
        border_width=0,
        font=FONT_BODY_BOLD,
        width=185,
        height=40,
        corner_radius=20,
    )
    self.btn_export_logs.pack(side="right", pady=15)

    self.chk_redact_pii = ctk.CTkCheckBox(
        self.footer,
        text="Redact PII on export",
        variable=self.redact_pii_on_export,
        corner_radius=4,
        fg_color=COLOR_PRIMARY,
        border_color=COLOR_TEXT_SUB,
        font=FONT_BODY_SMALL,
        text_color=COLOR_TEXT_SUB,
    )
    self.chk_redact_pii.pack(side="right", padx=(0, 12), pady=15)

  def _mount_cleanup_button(self):
    self.btn_cleanup_data = ctk.CTkButton(
        self.footer,
        text="Clean Up Local Logs",
        command=self.cleanup_local_data,
        fg_color="transparent",
        border_width=1,
        border_color=COLOR_OUTLINE,
        text_color=COLOR_PRIMARY,
        hover_color=COLOR_SECONDARY_HOVER,
        font=FONT_BODY_MEDIUM,
        width=180,
        height=36,
        corner_radius=18,
    )
    self.btn_cleanup_data.pack(side="left", padx=(25, 0), pady=15)

  def cleanup_local_data(self):
    """Deletes local run logs after confirmation."""
    confirmed = messagebox.askyesno(
        title="Clean Up Local Logs",
        message=(
            "Remove local run log files?\n"
            "Exported CSV reports and SharePoint authentication certificates "
            "will not be deleted."
        ),
        parent=self,
    )
    if not confirmed:
      return
    try:
      counts = run_logger.cleanup_local_data()
      messagebox.showinfo(
          title="Cleanup Complete",
          message=f"Removed {counts['log_files']} local log file(s).",
          parent=self,
      )
    except Exception as e:
      messagebox.showerror(
          title="Cleanup Failed",
          message=f"Could not clean up local data: {e}",
          parent=self,
      )

  def export_support_bundle(self):
    """Exports a support_bundle_<ts>.zip (sanitized logs + manifest.json) off the UI thread."""
    try:
      ts = datetime.now().strftime("%Y%m%d_%H%M%S")
      f = filedialog.asksaveasfilename(
          parent=self,
          initialfile=f"support_bundle_{ts}.zip",
          defaultextension=".zip",
          filetypes=[("Support Bundle", "*.zip"), ("All Files", "*.*")],
      )
      if not f:
        return

      redact_var = self.__dict__.get("redact_pii_on_export")
      redact_pii = True if redact_var is None else bool(redact_var.get())
      manifest_path = self.__dict__.get("_last_manifest_path")
      workload = self.__dict__.get("_provenance_workload", "unknown")
      execution_mode = self.__dict__.get("_last_execution_mode", "unknown")
      source = self.__dict__.get("_last_source", "unknown")
      scan_mode = self.__dict__.get("_last_scan_mode", provenance.SCAN_MODE_LIVE)
      watermark = self.__dict__.get("_last_watermark")

      def _write_bundle_to_disk():
        try:
          provenance.export_support_bundle(
              f,
              manifest_path=manifest_path,
              redact_pii=redact_pii,
              workload=workload,
              execution_mode=execution_mode,
              source=source,
              scan_mode=scan_mode,
              watermark=watermark,
          )
        except Exception as e:
          self.log_msg(f"Failed to export support bundle to {f}: {e}")

      threading.Thread(target=_write_bundle_to_disk, daemon=True).start()
    except Exception as e:
      self.log_msg(f"Error initiating support bundle export: {e}")

  def export_logs(self):
    """Backward-compatible alias for export_support_bundle."""
    return self.export_support_bundle()
