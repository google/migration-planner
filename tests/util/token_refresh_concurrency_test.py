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

"""Unit tests for coordinated token renewal across concurrent workers."""

import asyncio
import pathlib
import queue
import re
import threading
import time
import unittest
from unittest import mock

import requests

from util import auth_manager
from util import batch_client
from util import connectors
from util import redactor
from util.files_shallow import cert_token_manager
from util.files_shallow import sp_rest_connector

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent.parent

WORKER_COUNT = 16
JOIN_TIMEOUT_SECONDS = 15.0
REQUEST_HOLD_SECONDS = 0.01

TENANT_ID = "tenant-1"
CLIENT_ID = "client-12345"
CLIENT_SECRET = "unit-test-client-secret"
INITIAL_TOKEN = "initial-credential-value"
RENEWED_TOKEN_PREFIX = "renewed-credential-"
SHAREPOINT_DOMAIN = "contoso.sharepoint.com"
BATCH_URL = "https://graph.microsoft.com/v1.0/$batch"
RESOURCE_URL = "https://graph.microsoft.com/v1.0/users"


class _FakeTokenEndpoint:
  """Stands in for the Entra token endpoint and records request activity."""

  def __init__(self) -> None:
    self._lock = threading.Lock()
    self._hold = threading.Event()
    self.accepting = True
    self.request_count = 0
    self.in_flight = 0
    self.peak_in_flight = 0

  def issue_token(self) -> str:
    """Records one request and returns the token issued for it."""
    with self._lock:
      self.request_count += 1
      self.in_flight += 1
      self.peak_in_flight = max(self.peak_in_flight, self.in_flight)
      serial = self.request_count
    try:
      # Keep the request open briefly so peer workers overlap with it.
      self._hold.wait(REQUEST_HOLD_SECONDS)
      if not self.accepting:
        raise requests.exceptions.ConnectionError(
            f"endpoint not available client_secret={CLIENT_SECRET}"
        )
      return f"{RENEWED_TOKEN_PREFIX}{serial}"
    finally:
      with self._lock:
        self.in_flight -= 1

  def post(self, url, headers=None, data=None, timeout=None, allow_redirects=None):
    """Mirrors requests.Session.post for the token request."""
    del url, headers, data, timeout, allow_redirects
    response = mock.Mock()
    response.raise_for_status.return_value = None
    response.json.return_value = {
        "access_token": self.issue_token(),
        "expires_in": 3600,
    }
    return response


class _FakeGraphSession:
  """Answers 401 for the initial token and 200 for any renewed token."""

  def __init__(self) -> None:
    self._lock = threading.Lock()
    self.sent_tokens: list[str] = []

  def _record(self, headers) -> bool:
    token = headers["Authorization"].removeprefix("Bearer ")
    with self._lock:
      self.sent_tokens.append(token)
    return token != INITIAL_TOKEN

  def post(self, url, headers=None, json=None, timeout=None):
    del url, timeout
    if not self._record(headers):
      return mock.Mock(status_code=401, text="Unauthorized")
    response = mock.Mock(status_code=200)
    response.json.return_value = {
        "responses": [
            {"id": request["id"], "status": 200, "body": {"value": []}}
            for request in json["requests"]
        ]
    }
    return response

  def get(self, url, headers=None, timeout=None, allow_redirects=None):
    del url, timeout, allow_redirects
    if not self._record(headers):
      return mock.Mock(status_code=401, text="Unauthorized", headers={})
    return mock.Mock(status_code=200, text="{}", headers={})


class _FakeAsyncResponse:

  def __init__(self, status: int) -> None:
    self.status = status
    self.headers = {}

  async def __aenter__(self) -> "_FakeAsyncResponse":
    return self

  async def __aexit__(self, *exc_info) -> None:
    return None

  async def json(self):
    return {"value": []}


class _FakeAsyncGraphSession:
  """Async counterpart of _FakeGraphSession."""

  def __init__(self) -> None:
    self.sent_tokens: list[str] = []

  def get(self, url, headers=None, timeout=None, allow_redirects=None):
    del url, timeout, allow_redirects
    token = headers["Authorization"].removeprefix("Bearer ")
    self.sent_tokens.append(token)
    return _FakeAsyncResponse(401 if token == INITIAL_TOKEN else 200)


class _OpenAsyncLimiter:
  """Limiter stand-in that admits every request."""

  async def __aenter__(self) -> "_OpenAsyncLimiter":
    return self

  async def __aexit__(self, *exc_info) -> None:
    return None


def _run_workers(worker, count: int = WORKER_COUNT):
  """Runs worker(index) on count threads released together.

  Returns:
    (results, raised, unfinished): per-thread return values, exceptions raised
    by workers, and threads still running after the join timeout.
  """
  barrier = threading.Barrier(count)
  results = [None] * count
  raised = []

  def _target(index: int) -> None:
    try:
      barrier.wait(timeout=JOIN_TIMEOUT_SECONDS)
      results[index] = worker(index)
    except Exception as error:  # pylint: disable=broad-except
      raised.append(error)

  threads = [
      threading.Thread(target=_target, args=(index,), daemon=True)
      for index in range(count)
  ]
  for thread in threads:
    thread.start()
  deadline = time.monotonic() + JOIN_TIMEOUT_SECONDS
  for thread in threads:
    thread.join(timeout=max(0.0, deadline - time.monotonic()))
  unfinished = [thread for thread in threads if thread.is_alive()]
  return results, raised, unfinished


class _CoordinatedRefreshTestCase(unittest.TestCase):
  """Shared fixtures: a real TokenManager wired to a fake token endpoint."""

  def setUp(self):
    super().setUp()
    redactor.clear_registered()
    self.addCleanup(redactor.clear_registered)
    self.endpoint = _FakeTokenEndpoint()
    self.manager = auth_manager.TokenManager(
        tenant_id=TENANT_ID,
        client_ids=[CLIENT_ID],
        client_secrets=[CLIENT_SECRET],
        concurrency=WORKER_COUNT,
        retries=3,
        backoff=1,
    )
    self.addCleanup(self.manager.close)
    self.manager.session.post = self.endpoint.post
    self.token_data = {
        "token": INITIAL_TOKEN,
        "expires_at": time.time() + 3600,
        "client_id": CLIENT_ID,
    }
    self.logs: list[str] = []
    self._logs_lock = threading.Lock()

  def _log(self, message: str) -> None:
    with self._logs_lock:
      self.logs.append(message)

  def _assert_workers_completed(self, raised, unfinished) -> None:
    self.assertEqual(unfinished, [], "workers still running after the timeout")
    self.assertEqual(raised, [])

  def _assert_logs_hold_no_credentials(self) -> None:
    for line in self.logs:
      self.assertNotIn(INITIAL_TOKEN, line)
      self.assertNotIn(RENEWED_TOKEN_PREFIX, line)
      self.assertNotIn(CLIENT_SECRET, line)


class TokenManagerCoordinatedRefreshTest(_CoordinatedRefreshTestCase):

  def test_simultaneous_401_workers_share_one_renewal(self):
    def _worker(_index):
      return self.manager.refresh_token_data(
          self.token_data, self._log, presented_token=INITIAL_TOKEN
      )

    results, raised, unfinished = _run_workers(_worker)

    self._assert_workers_completed(raised, unfinished)
    self.assertEqual(results, [True] * WORKER_COUNT)
    self.assertEqual(self.endpoint.request_count, 1)
    self.assertEqual(self.token_data["token"], f"{RENEWED_TOKEN_PREFIX}1")
    self.assertGreater(self.token_data["expires_at"], time.time())
    self._assert_logs_hold_no_credentials()

  def test_renewed_token_presented_later_is_renewed_again(self):
    self.assertTrue(
        self.manager.refresh_token_data(
            self.token_data, presented_token=INITIAL_TOKEN
        )
    )
    first_renewal = self.token_data["token"]

    self.assertTrue(
        self.manager.refresh_token_data(
            self.token_data, presented_token=first_renewal
        )
    )

    self.assertEqual(self.endpoint.request_count, 2)
    self.assertEqual(self.token_data["token"], f"{RENEWED_TOKEN_PREFIX}2")

  def test_calls_without_presented_token_renew_one_at_a_time(self):
    def _worker(_index):
      return self.manager.refresh_token_data(self.token_data)

    results, raised, unfinished = _run_workers(_worker)

    self._assert_workers_completed(raised, unfinished)
    self.assertEqual(results, [True] * WORKER_COUNT)
    self.assertEqual(self.endpoint.request_count, WORKER_COUNT)
    self.assertEqual(self.endpoint.peak_in_flight, 1)

  def test_expired_slot_checkout_renews_once(self):
    self.token_data["expires_at"] = time.time() - 1
    for _ in range(WORKER_COUNT):
      self.manager.token_queue.put(self.token_data)

    def _worker(_index):
      return self.manager.get_valid_token_slot(self._log)["token"]

    results, raised, unfinished = _run_workers(_worker)

    self._assert_workers_completed(raised, unfinished)
    self.assertEqual(results, [f"{RENEWED_TOKEN_PREFIX}1"] * WORKER_COUNT)
    self.assertEqual(self.endpoint.request_count, 1)
    self._assert_logs_hold_no_credentials()

  def test_renewal_not_granted_keeps_slot_and_releases_lock(self):
    self.endpoint.accepting = False
    original_expiry = self.token_data["expires_at"]

    def _worker(_index):
      return self.manager.refresh_token_data(
          self.token_data, self._log, presented_token=INITIAL_TOKEN
      )

    results, raised, unfinished = _run_workers(_worker, count=4)

    self._assert_workers_completed(raised, unfinished)
    self.assertEqual(results, [False] * 4)
    self.assertEqual(self.token_data["token"], INITIAL_TOKEN)
    self.assertEqual(self.token_data["expires_at"], original_expiry)
    self.assertEqual(self.endpoint.peak_in_flight, 1)
    self.assertTrue(self.logs)
    self._assert_logs_hold_no_credentials()

    # The lock is available again, so the next renewal goes through.
    self.endpoint.accepting = True
    self.assertTrue(
        self.manager.refresh_token_data(
            self.token_data, presented_token=INITIAL_TOKEN
        )
    )
    self.assertTrue(
        self.token_data["token"].startswith(RENEWED_TOKEN_PREFIX)
    )


class WorkerCallersCoordinatedRefreshTest(_CoordinatedRefreshTestCase):

  @mock.patch("util.connectors.random.uniform", return_value=0.0)
  @mock.patch("util.connectors.time.sleep", return_value=None)
  def test_url_invoker_workers_share_one_renewal(self, _sleep, _uniform):
    invoker = connectors.UrlInvoker(self.manager, 1, 1, 0, 0.0)
    session = _FakeGraphSession()

    def _worker(index):
      return invoker.execute_batch_request(
          session=session,
          batch_url=BATCH_URL,
          token_manager=self.manager,
          token_data=self.token_data,
          requests_payload=[
              {"id": str(index), "method": "GET", "url": "/users"}
          ],
          logger=self._log,
          context="concurrency_test",
      )

    results, raised, unfinished = _run_workers(_worker)

    self._assert_workers_completed(raised, unfinished)
    self.assertEqual(self.endpoint.request_count, 1)
    for index, responses in enumerate(results):
      self.assertEqual(list(responses), [str(index)])
      self.assertEqual(responses[str(index)]["status"], 200)
    self.assertIn(INITIAL_TOKEN, session.sent_tokens)
    self.assertEqual(
        set(session.sent_tokens) - {INITIAL_TOKEN},
        {f"{RENEWED_TOKEN_PREFIX}1"},
    )
    self._assert_logs_hold_no_credentials()

  @mock.patch("util.batch_client.random.uniform", return_value=0.0)
  @mock.patch("util.batch_client.time.sleep", return_value=None)
  def test_graph_batch_client_batch_workers_share_one_renewal(
      self, _sleep, _uniform
  ):
    client = batch_client.GraphBatchClient(log_func=self._log)
    session = _FakeGraphSession()

    def _worker(index):
      return client.execute_batch_request(
          session,
          BATCH_URL,
          self.manager,
          self.token_data,
          [{"id": str(index), "method": "GET", "url": "/users"}],
          mock.Mock(),
          mock.Mock(),
          default_backoff=0,
      )

    results, raised, unfinished = _run_workers(_worker)

    self._assert_workers_completed(raised, unfinished)
    self.assertEqual(self.endpoint.request_count, 1)
    for index, responses in enumerate(results):
      self.assertEqual(list(responses), [str(index)])
    self._assert_logs_hold_no_credentials()

  @mock.patch("util.batch_client.time.sleep", return_value=None)
  def test_graph_batch_client_get_workers_share_one_renewal(self, _sleep):
    client = batch_client.GraphBatchClient(log_func=self._log)
    session = _FakeGraphSession()
    # Each worker holds headers built before any renewal took place.
    worker_headers = [
        {"Authorization": f"Bearer {INITIAL_TOKEN}", "Accept": "text/plain"}
        for _ in range(WORKER_COUNT)
    ]

    def _worker(index):
      return client.get_with_retry(
          session,
          RESOURCE_URL,
          worker_headers[index],
          self.manager,
          self.token_data,
          mock.Mock(),
          mock.Mock(),
      ).status_code

    results, raised, unfinished = _run_workers(_worker)

    self._assert_workers_completed(raised, unfinished)
    self.assertEqual(results, [200] * WORKER_COUNT)
    self.assertEqual(self.endpoint.request_count, 1)
    # Caller-owned headers are read only.
    for headers in worker_headers:
      self.assertEqual(
          headers,
          {"Authorization": f"Bearer {INITIAL_TOKEN}", "Accept": "text/plain"},
      )
    self._assert_logs_hold_no_credentials()

  @mock.patch("util.batch_client.time.sleep", return_value=None)
  def test_get_uses_token_renewed_by_peer_without_another_401(self, _sleep):
    client = batch_client.GraphBatchClient(log_func=self._log)
    session = _FakeGraphSession()
    earlier_headers = {"Authorization": f"Bearer {INITIAL_TOKEN}"}
    self.assertTrue(
        self.manager.refresh_token_data(
            self.token_data, presented_token=INITIAL_TOKEN
        )
    )

    response = client.get_with_retry(
        session,
        RESOURCE_URL,
        earlier_headers,
        self.manager,
        self.token_data,
        mock.Mock(),
        mock.Mock(),
    )

    self.assertEqual(response.status_code, 200)
    self.assertEqual(session.sent_tokens, [f"{RENEWED_TOKEN_PREFIX}1"])
    self.assertEqual(self.endpoint.request_count, 1)

  def test_graph_batch_client_async_tasks_share_one_renewal(self):
    client = batch_client.GraphBatchClient(log_func=self._log)
    session = _FakeAsyncGraphSession()

    async def _task():
      headers = {"Authorization": f"Bearer {INITIAL_TOKEN}"}
      _, status = await client.get_with_retry_async(
          session,
          RESOURCE_URL,
          headers,
          self.manager,
          self.token_data,
          mock.Mock(),
          _OpenAsyncLimiter(),
      )
      return status

    async def _run_all():
      with mock.patch(
          "util.batch_client.asyncio.sleep", new=mock.AsyncMock()
      ):
        return await asyncio.wait_for(
            asyncio.gather(*(_task() for _ in range(WORKER_COUNT))),
            timeout=JOIN_TIMEOUT_SECONDS,
        )

    statuses = asyncio.run(_run_all())

    self.assertEqual(statuses, [200] * WORKER_COUNT)
    self.assertEqual(self.endpoint.request_count, 1)
    self.assertEqual(session.sent_tokens.count(INITIAL_TOKEN), WORKER_COUNT)
    self._assert_logs_hold_no_credentials()


class CertTokenManagerCoordinatedRefreshTest(unittest.TestCase):

  def setUp(self):
    super().setUp()
    redactor.clear_registered()
    self.addCleanup(redactor.clear_registered)
    self.endpoint = _FakeTokenEndpoint()
    self.manager = cert_token_manager.CertTokenManager(
        tenant_id=TENANT_ID,
        client_ids=[CLIENT_ID],
        client_secrets=[CLIENT_SECRET],
        concurrency=WORKER_COUNT,
    )
    self.addCleanup(self.manager.close)

    def _acquire(client_id, sharepoint_domain, current_logger=None):
      del current_logger
      return {
          "token": self.endpoint.issue_token(),
          "expires_at": time.time() + 3600,
          "client_id": client_id,
          "domain": sharepoint_domain,
      }

    self.manager._acquire_token_for_domain = _acquire  # pylint: disable=protected-access
    self.token_data = {
        "token": INITIAL_TOKEN,
        "expires_at": time.time() + 3600,
        "client_id": CLIENT_ID,
        "domain": SHAREPOINT_DOMAIN,
    }

  def test_simultaneous_401_workers_share_one_renewal(self):
    def _worker(_index):
      return self.manager.refresh_token_data(
          self.token_data, presented_token=INITIAL_TOKEN
      )

    results, raised, unfinished = _run_workers(_worker)

    self.assertEqual(unfinished, [])
    self.assertEqual(raised, [])
    self.assertEqual(results, [True] * WORKER_COUNT)
    self.assertEqual(self.endpoint.request_count, 1)
    self.assertEqual(self.token_data["token"], f"{RENEWED_TOKEN_PREFIX}1")

  def test_calls_without_presented_token_renew_one_at_a_time(self):
    def _worker(_index):
      return self.manager.refresh_token_data(self.token_data)

    results, raised, unfinished = _run_workers(_worker)

    self.assertEqual(unfinished, [])
    self.assertEqual(raised, [])
    self.assertEqual(results, [True] * WORKER_COUNT)
    self.assertEqual(self.endpoint.request_count, WORKER_COUNT)
    self.assertEqual(self.endpoint.peak_in_flight, 1)

  @mock.patch("util.files_shallow.sp_rest_connector.time.sleep", return_value=None)
  def test_sp_rest_connector_workers_share_one_renewal(self, _sleep):
    domain_queue = queue.Queue()
    for _ in range(WORKER_COUNT):
      domain_queue.put(self.token_data)
    self.manager._domain_queues[SHAREPOINT_DOMAIN] = domain_queue  # pylint: disable=protected-access
    session = _FakeGraphSession()
    self.manager.session.get = session.get
    connector = sp_rest_connector.SpRestConnector(self.manager, max_retries=3)
    logs: list[str] = []

    def _worker(_index):
      return connector._execute_get(  # pylint: disable=protected-access
          f"https://{SHAREPOINT_DOMAIN}/_api/web",
          f"https://{SHAREPOINT_DOMAIN}",
          SHAREPOINT_DOMAIN,
          logs.append,
      )

    _, raised, unfinished = _run_workers(_worker)

    self.assertEqual(unfinished, [])
    self.assertEqual(raised, [])
    self.assertEqual(self.endpoint.request_count, 1)
    for line in logs:
      self.assertNotIn(INITIAL_TOKEN, line)
      self.assertNotIn(RENEWED_TOKEN_PREFIX, line)


class TokenSlotSingleWriterTest(unittest.TestCase):
  """Token slots are written only by the token manager modules."""

  _WRITER_MODULES = frozenset({
      "util/auth_manager.py",
      "util/files_shallow/cert_token_manager.py",
  })
  _SLOT_WRITE_RE = re.compile(
      r"token_data\[\s*['\"](?:token|expires_at)['\"]\s*\]\s*=(?!=)"
      r"|token_data\.(?:update|setdefault|pop|clear)\("
  )

  def test_only_token_managers_write_token_slots(self):
    first_party_dirs = ("chat", "core", "estimators", "scripts", "ui", "util")
    py_files = list(REPO_ROOT.glob("*.py"))
    for dirname in first_party_dirs:
      dir_path = REPO_ROOT / dirname
      if dir_path.is_dir():
        py_files.extend(dir_path.rglob("*.py"))

    other_writers = []
    for path in py_files:
      relative = path.relative_to(REPO_ROOT).as_posix()
      if relative in self._WRITER_MODULES:
        continue
      if self._SLOT_WRITE_RE.search(path.read_text(encoding="utf-8")):
        other_writers.append(relative)
    self.assertEqual(other_writers, [])


if __name__ == "__main__":
  unittest.main()
