"""Offline unit tests for bounded RMS/MIP encryption probing and consent UI."""

from concurrent.futures import Future, ThreadPoolExecutor
import functools
import threading
import unittest
from unittest import mock

import requests

from estimators.file_estimator import (
    FileEstimator,
    MAX_PROBE_BYTES,
    PROBE_CHUNK_SIZE,
)
from ui import files_ui
from ui import utils as ui_utils
from util import file_encryption_detector
from util.scope_validator import ScopeRequirement
from util.thread_safe_ds import AtomicInt, ThreadSafeMap

# Placeholder for the pre-authenticated download token SharePoint appends to
# redirected content URLs; tests check that it stays out of log output.
_SAMPLE_TEMPAUTH = "v1.eyJzaXRlaWQiOiIxMjMifQ.c2FtcGxlLXNpZ25hdHVyZQ"
_SKIPPED_PREFIX = "[WARNING] Encryption check skipped (drive_id=drive-1, item_id=item-1, "


class _DummyVar:
  def __init__(self, value=False):
    self._val = value

  def get(self):
    return self._val

  def set(self, val):
    self._val = val


class _FakeStreamingResponse:
  """Simulates a streaming requests.Response without network I/O."""

  def __init__(
      self,
      status_code: int,
      chunks,
      headers=None,
      on_chunk_yielded=None,
  ):
    self.status_code = status_code
    self._chunks = list(chunks)
    self.headers = headers or {}
    self._on_chunk_yielded = on_chunk_yielded
    self.chunks_yielded = 0
    self.bytes_yielded = 0
    self.requested_chunk_size = None
    self.closed = False

  @property
  def content(self):
    raise AssertionError(
        "r.content must not be accessed eagerly; use streaming iter_content()"
    )

  def iter_content(self, chunk_size=1):
    self.requested_chunk_size = chunk_size
    for chunk in self._chunks:
      self.chunks_yielded += 1
      self.bytes_yielded += len(chunk)
      if self._on_chunk_yielded:
        self._on_chunk_yielded(self.chunks_yielded)
      yield chunk

  def close(self):
    self.closed = True

  def __enter__(self):
    return self

  def __exit__(self, exc_type, exc_val, exc_tb):
    self.close()
    return False


class CheckFileEncryptionStreamingTest(unittest.TestCase):
  """Tests bounded streaming and 10 KB cap in FileEstimator._check_file_encryption."""

  def _make_estimator(self, session, stop_event=None, logs=None):
    estimator = object.__new__(FileEstimator)
    estimator.stop_event = stop_event
    estimator.logger = logs.append if logs is not None else None
    estimator.progress_update_callback = None
    estimator.encryption_metrics_lock = threading.Lock()
    estimator._range_ignored_logged = False
    estimator.drive_id_to_encrypted_file_count = {}
    estimator.drive_id_to_encrypted_file_size = {}
    estimator.processed_encryption_count = AtomicInt(0)

    token_manager = mock.MagicMock()
    token_data = {"token": "fake-token"}
    token_manager.get_valid_token_slot.return_value = token_data
    token_manager.get_session.return_value = session

    url_invoker = mock.MagicMock()
    url_invoker.token_manager = token_manager
    estimator.url_invoker = url_invoker
    return estimator, token_manager, token_data

  def _invoke_probe(self, estimator, drive_id="drive-1", item_id="item-1", file_size=500_000):
    failures = []
    metrics = ThreadSafeMap()
    completed = AtomicInt(0)
    estimator._check_file_encryption(
        drive_id, item_id, file_size, failures, metrics, completed, total_drives=1
    )
    return metrics

  def test_200_ok_larger_than_10kb_stops_at_exact_cap(self):
    office_header = (
        file_encryption_detector.CFBF_MAGIC
        + file_encryption_detector.DRM_CONTENT_BYTES
    )
    first_chunk = office_header.ljust(PROBE_CHUNK_SIZE, b"\x00")
    # 100 chunks * 4096 bytes = 409,600 bytes (~400 KB)
    chunks = [first_chunk] + [b"A" * PROBE_CHUNK_SIZE for _ in range(99)]

    resp1 = _FakeStreamingResponse(
        status_code=200,
        chunks=chunks,
        headers={"Content-Length": str(len(chunks) * PROBE_CHUNK_SIZE)},
    )
    resp2 = _FakeStreamingResponse(
        status_code=200,
        chunks=chunks,
        headers={"Content-Length": str(len(chunks) * PROBE_CHUNK_SIZE)},
    )
    session = mock.MagicMock()
    session.get.side_effect = [resp1, resp2]
    logs = []
    estimator, token_manager, token_data = self._make_estimator(session, logs=logs)

    captured_headers = []
    orig_detect = file_encryption_detector.detect_encryption

    def spy_detect(header: bytes) -> str:
      captured_headers.append(header)
      return orig_detect(header)

    with mock.patch.object(
        file_encryption_detector, "detect_encryption", side_effect=spy_detect
    ):
      metrics = self._invoke_probe(estimator, file_size=409_600)
      self._invoke_probe(estimator, item_id="item-2", file_size=409_600)

    # Verify streaming request parameters and exact Range header
    first_call = session.get.call_args_list[0]
    self.assertTrue(first_call.kwargs.get("stream"))
    self.assertEqual(first_call.kwargs.get("timeout"), (10, 60))
    self.assertEqual(
        first_call.kwargs["headers"]["Range"], f"bytes=0-{MAX_PROBE_BYTES - 1}"
    )

    # Verify chunk_size=4096, early termination after 3 chunks (4096+4096+4096 >= 10240),
    # and exact 10,240-byte payload delivered to detect_encryption
    self.assertEqual(resp1.requested_chunk_size, PROBE_CHUNK_SIZE)
    self.assertEqual(resp1.chunks_yielded, 3)
    self.assertEqual(len(captured_headers), 2)
    self.assertEqual(len(captured_headers[0]), MAX_PROBE_BYTES)
    self.assertEqual(len(captured_headers[1]), MAX_PROBE_BYTES)
    self.assertTrue(resp1.closed)
    self.assertTrue(resp2.closed)

    # Verify token slots returned and encryption metrics updated
    self.assertEqual(token_manager.return_token_slot.call_count, 2)
    token_manager.return_token_slot.assert_called_with(token_data)
    self.assertEqual(estimator.drive_id_to_encrypted_file_count["drive-1"], 2)
    self.assertEqual(estimator.drive_id_to_encrypted_file_size["drive-1"], 819_200)
    self.assertEqual(metrics.get_all().get("encryptedFileCount"), 1)

    # Truncation warning should be logged once per scan with no file content or item IDs
    self.assertEqual(len(logs), 1)
    self.assertIn("HTTP 200", logs[0])
    self.assertIn(str(MAX_PROBE_BYTES), logs[0])
    self.assertNotIn("item-1", logs[0])
    self.assertNotIn("drive-1", logs[0])

  def test_200_ok_exact_multiple_chunks_stops_at_10240_and_logs_truncation(self):
    # 20 chunks of 1024 bytes = 20 KB total; hits 10,240 exactly on chunk 10
    chunks = [b"B" * 1024 for _ in range(20)]
    resp = _FakeStreamingResponse(
        status_code=200,
        chunks=chunks,
        headers={"Content-Length": "20480"},
    )
    session = mock.MagicMock()
    session.get.return_value = resp
    logs = []
    estimator, _, _ = self._make_estimator(session, logs=logs)

    captured = []
    with mock.patch.object(
        file_encryption_detector,
        "detect_encryption",
        side_effect=lambda b: (captured.append(b), file_encryption_detector.EncryptionStatus.UNENCRYPTED_OR_OTHER)[1],
    ):
      self._invoke_probe(estimator, file_size=20_480)

    self.assertEqual(resp.chunks_yielded, 10)
    self.assertEqual(len(captured[0]), MAX_PROBE_BYTES)
    self.assertTrue(resp.closed)
    self.assertEqual(len(logs), 1)

  def test_oversized_single_chunk_capped_at_10240_bytes(self):
    giant_chunk = file_encryption_detector.PDF_MAGIC + file_encryption_detector.IRM_SERVICES_BYTES + (b"X" * 32_768)
    resp = _FakeStreamingResponse(status_code=200, chunks=[giant_chunk])
    session = mock.MagicMock()
    session.get.return_value = resp
    estimator, _, _ = self._make_estimator(session)

    captured = []
    orig_detect = file_encryption_detector.detect_encryption

    def spy_detect(header: bytes) -> str:
      captured.append(header)
      return orig_detect(header)

    with mock.patch.object(
        file_encryption_detector, "detect_encryption", side_effect=spy_detect
    ):
      self._invoke_probe(estimator, file_size=len(giant_chunk))

    self.assertEqual(len(captured[0]), MAX_PROBE_BYTES)
    self.assertEqual(estimator.drive_id_to_encrypted_file_count["drive-1"], 1)
    self.assertTrue(resp.closed)

  def test_206_partial_content_detects_rms_office_and_pdf_without_warning(self):
    office_bytes = (
        file_encryption_detector.CFBF_MAGIC
        + file_encryption_detector.DATA_SPACES_BYTES
        + b"\x00" * 500
    )
    pdf_bytes = (
        file_encryption_detector.PDF_MAGIC
        + b"-1.7\n"
        + file_encryption_detector.IRM_SERVICES_BYTES
        + b"\n"
    )
    resp_office = _FakeStreamingResponse(status_code=206, chunks=[office_bytes])
    resp_pdf = _FakeStreamingResponse(status_code=206, chunks=[pdf_bytes])
    session = mock.MagicMock()
    session.get.side_effect = [resp_office, resp_pdf]
    logs = []
    estimator, _, _ = self._make_estimator(session, logs=logs)

    self._invoke_probe(estimator, item_id="office-1", file_size=1_000)
    self._invoke_probe(estimator, item_id="pdf-1", file_size=2_500)

    self.assertEqual(estimator.drive_id_to_encrypted_file_count["drive-1"], 2)
    self.assertEqual(estimator.drive_id_to_encrypted_file_size["drive-1"], 3_500)
    self.assertTrue(resp_office.closed)
    self.assertTrue(resp_pdf.closed)
    self.assertEqual(logs, [])

  def test_unencrypted_zip_not_counted(self):
    zip_bytes = file_encryption_detector.ZIP_MAGIC + (b"\x00" * 2048)
    resp = _FakeStreamingResponse(status_code=206, chunks=[zip_bytes])
    session = mock.MagicMock()
    session.get.return_value = resp
    estimator, _, _ = self._make_estimator(session)

    metrics = self._invoke_probe(estimator, file_size=4096)

    self.assertEqual(estimator.drive_id_to_encrypted_file_count, {})
    self.assertEqual(metrics.get_all(), {})
    self.assertTrue(resp.closed)

  def test_hard_stop_mid_stream_aborts_and_closes_response(self):
    stop_event = threading.Event()

    def trigger_stop(chunk_idx):
      if chunk_idx == 1:
        stop_event.set()

    chunks = [b"X" * PROBE_CHUNK_SIZE for _ in range(10)]
    resp = _FakeStreamingResponse(
        status_code=200,
        chunks=chunks,
        on_chunk_yielded=trigger_stop,
    )
    session = mock.MagicMock()
    session.get.return_value = resp
    estimator, token_manager, token_data = self._make_estimator(
        session, stop_event=stop_event
    )

    with mock.patch.object(file_encryption_detector, "detect_encryption") as mock_detect:
      self._invoke_probe(estimator, file_size=40_960)

    mock_detect.assert_not_called()
    self.assertEqual(resp.chunks_yielded, 1)
    self.assertTrue(resp.closed)
    token_manager.return_token_slot.assert_called_once_with(token_data)

  def test_non_200_206_closes_response_and_returns_token_slot(self):
    for status in (403, 416):
      resp = _FakeStreamingResponse(status_code=status, chunks=[b"error"])
      session = mock.MagicMock()
      session.get.return_value = resp
      estimator, token_manager, token_data = self._make_estimator(session)

      with mock.patch.object(file_encryption_detector, "detect_encryption") as mock_detect:
        self._invoke_probe(estimator)

      mock_detect.assert_not_called()
      self.assertTrue(resp.closed)
      token_manager.return_token_slot.assert_called_once_with(token_data)

  def test_request_exception_logs_class_name_without_url(self):
    download_url = (
        "https://contoso.sharepoint.com/_layouts/15/download.aspx"
        f"?UniqueId=1&tempauth={_SAMPLE_TEMPAUTH}"
    )
    session = mock.MagicMock()
    session.get.side_effect = requests.exceptions.ConnectionError(
        f"Max retries exceeded with url: {download_url}"
    )
    logs = []
    estimator, token_manager, token_data = self._make_estimator(session, logs=logs)

    self._invoke_probe(estimator)

    self.assertEqual(logs, [_SKIPPED_PREFIX + "reason=ConnectionError)"])
    self.assertNotIn(_SAMPLE_TEMPAUTH, logs[0])
    self.assertNotIn("sharepoint.com", logs[0])
    token_manager.return_token_slot.assert_called_once_with(token_data)

  def test_stream_interruption_is_logged_and_closes_response(self):
    def interrupt_stream(_chunk_idx):
      raise requests.exceptions.ChunkedEncodingError(
          f"Stream ended early while reading tempauth={_SAMPLE_TEMPAUTH}"
      )

    resp = _FakeStreamingResponse(
        status_code=206,
        chunks=[b"X" * 100],
        on_chunk_yielded=interrupt_stream,
    )
    session = mock.MagicMock()
    session.get.return_value = resp
    logs = []
    estimator, token_manager, token_data = self._make_estimator(session, logs=logs)

    self._invoke_probe(estimator)

    self.assertEqual(logs, [_SKIPPED_PREFIX + "reason=ChunkedEncodingError)"])
    self.assertTrue(resp.closed)
    token_manager.return_token_slot.assert_called_once_with(token_data)

  def test_other_http_status_logs_status_code_only(self):
    resp = _FakeStreamingResponse(status_code=429, chunks=[b"response-body-text"])
    session = mock.MagicMock()
    session.get.return_value = resp
    logs = []
    estimator, _, _ = self._make_estimator(session, logs=logs)

    self._invoke_probe(estimator)

    self.assertEqual(logs, [_SKIPPED_PREFIX + "reason=HTTP 429)"])
    # Only 200/206 responses have their body read.
    self.assertEqual(resp.chunks_yielded, 0)
    self.assertTrue(resp.closed)

  def test_range_beyond_file_end_is_not_logged(self):
    resp = _FakeStreamingResponse(status_code=416, chunks=[])
    session = mock.MagicMock()
    session.get.return_value = resp
    logs = []
    estimator, _, _ = self._make_estimator(session, logs=logs)

    self._invoke_probe(estimator, file_size=0)

    self.assertEqual(logs, [])
    self.assertTrue(resp.closed)

  def test_task_callback_logs_other_exception_classes(self):
    resp = _FakeStreamingResponse(
        status_code=206, chunks=[file_encryption_detector.ZIP_MAGIC]
    )
    session = mock.MagicMock()
    session.get.return_value = resp
    logs = []
    estimator, token_manager, token_data = self._make_estimator(session, logs=logs)
    # The next processed file reaches the every-10th progress update.
    estimator.processed_encryption_count = AtomicInt(9)
    estimator.progress_update_callback = mock.Mock(side_effect=KeyError("count"))

    with ThreadPoolExecutor(max_workers=1) as executor:
      future = executor.submit(
          estimator._check_file_encryption,
          "drive-1", "item-1", 4096, [], ThreadSafeMap(), AtomicInt(0), 1,
      )
      future.add_done_callback(
          functools.partial(
              estimator._log_encryption_task_exception, "drive-1", "item-1"
          )
      )

    self.assertIsInstance(future.exception(), KeyError)
    self.assertEqual(logs, [_SKIPPED_PREFIX + "reason=KeyError)"])
    token_manager.return_token_slot.assert_called_once_with(token_data)

  def test_task_callback_is_quiet_for_completed_and_cancelled_tasks(self):
    logs = []
    estimator, _, _ = self._make_estimator(mock.MagicMock(), logs=logs)
    completed = Future()
    completed.set_result(None)
    cancelled = Future()
    cancelled.cancel()

    estimator._log_encryption_task_exception("drive-1", "item-1", completed)
    estimator._log_encryption_task_exception("drive-1", "item-1", cancelled)

    self.assertEqual(logs, [])


class EncryptedScanConsentUiTest(unittest.TestCase):
  """Tests the pre-scan Data Access & Performance Consent gate in files_ui."""

  def _make_dummy_tool(
      self,
      *,
      shallow_scan=False,
      scan_encrypted_files=True,
      include_file_versions=False,
      user_source="tenant",
      is_report_upload=False,
  ):
    tool = object.__new__(files_ui.FileMigrationEstimatorTool)
    tool.include_personal_sites = _DummyVar(True)
    tool.include_team_sites = _DummyVar(False)
    tool.user_source = _DummyVar(user_source)
    tool.shallow_scan = _DummyVar(shallow_scan)
    tool.include_recycle_bin_contents = _DummyVar(False)
    tool.include_file_versions = _DummyVar(include_file_versions)
    tool.scan_encrypted_files = _DummyVar(scan_encrypted_files)
    tool.generate_folder_amr_map = _DummyVar(False)
    tool.eta_max_users = _DummyVar(5000)
    tool.parallel_batches = _DummyVar(5)

    tool._validate_csv = mock.MagicMock()
    # start_scan() checks that credentials are present and well-formed before
    # it shows the consent dialogs, so the configuration carries placeholder
    # values in the expected format.
    tool._get_scan_configuration = mock.MagicMock(
        return_value=mock.MagicMock(
            tenant_id="11111111-2222-3333-4444-555555555555",
            client_ids=["aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"],
            client_secrets=["placeholder-value"],
        )
    )
    tool._try_get_metrics_from_csv_report = mock.MagicMock(
        return_value={"siteMetrics": {}} if is_report_upload else None
    )
    tool.stop_scan_event = mock.MagicMock()
    tool.scan_container = mock.MagicMock()
    tool.scan_container.winfo_children.return_value = []
    tool.create_progress_row = mock.MagicMock()
    tool.show_progress_view = mock.MagicMock()
    tool.execute_migration_scan = mock.MagicMock()
    # start_scan() reads this flag with getattr(); the tool is built without
    # Tk initialisation, so the attribute has to exist on the instance.
    tool.skipped_actual_scan = False
    return tool

  def test_declining_consent_aborts_scan(self):
    tool = self._make_dummy_tool(shallow_scan=False, scan_encrypted_files=True)
    with mock.patch.object(files_ui.messagebox, "askyesno", return_value=False) as mock_yesno, \
         mock.patch.object(files_ui.messagebox, "askokcancel") as mock_okcancel, \
         mock.patch.object(files_ui.run_logger, "start_run") as mock_start_run, \
         mock.patch.object(files_ui.run_logger, "log") as mock_log, \
         mock.patch("threading.Thread") as mock_thread:
      tool.start_scan()

    mock_yesno.assert_called_once()
    call_kwargs = mock_yesno.call_args.kwargs
    self.assertEqual(call_kwargs["title"], files_ui.ENCRYPTED_FILES_CONSENT_TITLE)
    self.assertEqual(call_kwargs["message"], files_ui.ENCRYPTED_FILES_CONSENT_MSG)
    mock_okcancel.assert_not_called()
    mock_start_run.assert_not_called()
    mock_log.assert_not_called()
    mock_thread.assert_not_called()

  def test_accepting_consent_proceeds_and_logs_audit_line(self):
    tool = self._make_dummy_tool(shallow_scan=False, scan_encrypted_files=True)
    fake_thread = mock.MagicMock()
    with mock.patch.object(files_ui.messagebox, "askyesno", return_value=True) as mock_yesno, \
         mock.patch.object(files_ui.messagebox, "askokcancel", return_value=True) as mock_okcancel, \
         mock.patch.object(files_ui.run_logger, "start_run") as mock_start_run, \
         mock.patch.object(files_ui.run_logger, "log") as mock_log, \
         mock.patch("threading.Thread", return_value=fake_thread) as mock_thread:
      tool.start_scan()

    mock_yesno.assert_called_once()
    mock_okcancel.assert_called_once()
    mock_start_run.assert_called_once_with("files")
    mock_log.assert_called_once()
    audit_msg = mock_log.call_args.args[0]
    self.assertIn("consented", audit_msg.lower())
    self.assertIn("10 KB", audit_msg)
    self.assertIn("in-memory", audit_msg.lower())
    mock_thread.assert_called_once()
    fake_thread.start.assert_called_once()

  def test_declining_estimation_disclaimer_aborts_before_run_log(self):
    tool = self._make_dummy_tool(shallow_scan=False, scan_encrypted_files=True)
    with mock.patch.object(files_ui.messagebox, "askyesno", return_value=True), \
         mock.patch.object(files_ui.messagebox, "askokcancel", return_value=False), \
         mock.patch.object(files_ui.run_logger, "start_run") as mock_start_run, \
         mock.patch.object(files_ui.run_logger, "log") as mock_log, \
         mock.patch("threading.Thread") as mock_thread:
      tool.start_scan()

    mock_start_run.assert_not_called()
    mock_log.assert_not_called()
    mock_thread.assert_not_called()

  def test_consent_skipped_when_unchecked(self):
    tool = self._make_dummy_tool(shallow_scan=False, scan_encrypted_files=False)
    fake_thread = mock.MagicMock()
    with mock.patch.object(files_ui.messagebox, "askyesno") as mock_yesno, \
         mock.patch.object(files_ui.messagebox, "askokcancel", return_value=True), \
         mock.patch.object(files_ui.run_logger, "start_run") as mock_start_run, \
         mock.patch.object(files_ui.run_logger, "log") as mock_log, \
         mock.patch("threading.Thread", return_value=fake_thread):
      tool.start_scan()

    mock_yesno.assert_not_called()
    mock_start_run.assert_called_once_with("files")
    mock_log.assert_not_called()
    fake_thread.start.assert_called_once()

  def test_consent_skipped_when_report_upload(self):
    tool = self._make_dummy_tool(
        shallow_scan=False,
        scan_encrypted_files=True,
        user_source="csv",
        is_report_upload=True,
    )
    fake_thread = mock.MagicMock()
    with mock.patch.object(files_ui.messagebox, "askyesno") as mock_yesno, \
         mock.patch.object(files_ui.messagebox, "askokcancel", return_value=True), \
         mock.patch.object(files_ui.run_logger, "start_run") as mock_start_run, \
         mock.patch.object(files_ui.run_logger, "log") as mock_log, \
         mock.patch("threading.Thread", return_value=fake_thread):
      tool.start_scan()

    mock_yesno.assert_not_called()
    mock_start_run.assert_called_once_with("files")
    mock_log.assert_not_called()
    fake_thread.start.assert_called_once()

  def test_disclosure_copy_covers_required_transparency_points(self):
    for copy in (
        files_ui.ENCRYPTED_FILES_TOOLTIP_TEXT,
        files_ui.ENCRYPTED_FILES_CONSENT_MSG,
    ):
      lower = copy.lower()
      self.assertIn("10 kb", lower)
      self.assertIn("memory", lower)
      self.assertIn("discard", lower)
      self.assertIn("disk", lower)

  def test_live_scan_auth_does_not_require_files_read_all(self):
    # Tenant-wide scans need Sites.Read.All; CSV-scoped scans prefer the
    # narrower Sites.Selected. Neither requires or allows Files.Read.All.
    # A CSV path left over from an earlier run does not narrow a tenant scan.
    cases = (
        ("tenant", None, ["Sites.Read.All"]),
        ("tenant", "entities.csv", ["Sites.Read.All"]),
        (
            "csv",
            "entities.csv",
            [ScopeRequirement("Sites.Selected", alternatives=("Sites.Read.All",))],
        ),
    )
    for user_source, csv_path, expected_scopes in cases:
      with self.subTest(user_source=user_source, csv_path=csv_path):
        tool = self._make_dummy_tool(shallow_scan=False, scan_encrypted_files=True)
        del tool.execute_migration_scan
        tool.log_msg = mock.MagicMock()
        tool.ui_update = mock.MagicMock()
        tool.handle_scan_error = mock.MagicMock()
        tool.after = mock.MagicMock()

        fake_manager = mock.MagicMock()
        fake_manager.authenticate_all.side_effect = RuntimeError("stop-after-auth")
        fake_factory = mock.MagicMock()
        fake_factory.get_manager.return_value = fake_manager
        config = mock.MagicMock()
        config.csv_path = csv_path
        config.user_source = user_source

        with mock.patch.object(files_ui, "ResourceMonitor"), \
             mock.patch.object(files_ui, "EstimatorFactory", return_value=fake_factory):
          tool.execute_migration_scan(config)

        fake_manager.authenticate_all.assert_called_once()
        auth_kwargs = fake_manager.authenticate_all.call_args.kwargs
        self.assertEqual(auth_kwargs["required_scopes"], expected_scopes)
        self.assertEqual(
            auth_kwargs["allowed_scopes"],
            {"Sites.Read.All", "Sites.Selected", "LicenseAssignment.Read.All"},
        )

        required_names = set()
        for scope in auth_kwargs["required_scopes"]:
          if isinstance(scope, ScopeRequirement):
            required_names.add(scope.preferred)
            required_names.update(scope.alternatives)
          else:
            required_names.add(scope)
        self.assertNotIn("Files.Read.All", required_names)
        self.assertNotIn("Files.Read.All", auth_kwargs["allowed_scopes"])


class _FakeWidget:
  """Headless Tkinter widget double for ToolTip lifecycle tests."""

  def __init__(self, children=None, exists=True):
    self._children = list(children or [])
    self._exists = exists
    self.bindings = {}
    self.scheduled = []
    self.cancelled = []
    self._next_id = 1

  def bind(self, event, callback, add=None):
    self.bindings.setdefault(event, []).append(callback)

  def winfo_children(self):
    return list(self._children)

  def winfo_exists(self):
    return self._exists

  def winfo_rootx(self):
    return 100

  def winfo_rooty(self):
    return 200

  def winfo_height(self):
    return 24

  def after(self, delay_ms, callback):
    job_id = f"job-{self._next_id}"
    self._next_id += 1
    self.scheduled.append((job_id, delay_ms, callback))
    return job_id

  def after_cancel(self, job_id):
    self.cancelled.append(job_id)


class ToolTipHelperTest(unittest.TestCase):
  """Tests ui.utils.ToolTip event bindings and lifecycle without a GUI display."""

  def test_binds_widget_and_nested_children(self):
    grandchild = _FakeWidget()
    child = _FakeWidget(children=[grandchild])
    root = _FakeWidget(children=[child])

    ui_utils.ToolTip(root, "Tooltip copy")

    for node in (root, child, grandchild):
      for event in ("<Enter>", "<Leave>", "<ButtonPress>", "<Destroy>"):
        self.assertIn(event, node.bindings)

  def test_enter_schedules_and_leave_cancels(self):
    root = _FakeWidget()
    tip = ui_utils.ToolTip(root, "Tooltip copy", delay_ms=250)

    root.bindings["<Enter>"][0]()
    self.assertEqual(len(root.scheduled), 1)
    job_id, delay_ms, _ = root.scheduled[0]
    self.assertEqual(delay_ms, 250)

    root.bindings["<Leave>"][0]()
    self.assertEqual(root.cancelled, [job_id])
    self.assertIsNone(tip._after_id)

  def test_show_and_hide_lifecycle(self):
    root = _FakeWidget()
    tip = ui_utils.ToolTip(root, "Tooltip copy")

    fake_toplevel = mock.MagicMock()
    with mock.patch.object(ui_utils.tk, "Toplevel", return_value=fake_toplevel) as mock_tl, \
         mock.patch.object(ui_utils.tk, "Frame") as mock_frame, \
         mock.patch.object(ui_utils.tk, "Label") as mock_label:
      tip._show()
      mock_tl.assert_called_once_with(root)
      fake_toplevel.wm_overrideredirect.assert_called_once_with(True)
      fake_toplevel.wm_geometry.assert_called_once_with("+116+230")
      mock_frame.assert_called_once()
      mock_label.assert_called_once()

      # Calling _show() again while visible is a no-op
      tip._show()
      mock_tl.assert_called_once()

      # Leaving destroys the tooltip window cleanly
      root.bindings["<Leave>"][0]()
      fake_toplevel.destroy.assert_called_once()
      self.assertIsNone(tip._tip_window)

  def test_show_aborts_if_widget_destroyed(self):
    root = _FakeWidget(exists=False)
    tip = ui_utils.ToolTip(root, "Tooltip copy")

    with mock.patch.object(ui_utils.tk, "Toplevel") as mock_tl:
      tip._show()

    mock_tl.assert_not_called()
    self.assertIsNone(tip._tip_window)


if __name__ == "__main__":
  unittest.main()
