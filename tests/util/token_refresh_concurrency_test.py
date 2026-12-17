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
import os
import pathlib
import queue
import re
import threading
import time
import unittest
from unittest import mock

import requests

from tests.util import entra_fakes
from util import auth_manager
from util import batch_client
from util import connectors
from util import redactor
from util.files_shallow import cert_token_manager
from util.files_shallow import sp_rest_connector

REPO_ROOT = pathlib.Path(os.path.abspath(__file__)).parent.parent.parent

WORKER_COUNT = 16
JOIN_TIMEOUT_SECONDS = 15.0
REQUEST_HOLD_SECONDS = 0.01

TENANT_ID = "tenant-1"
CLIENT_ID = "client-12345"
OTHER_CLIENT_ID = "client-67890"
CLIENT_SECRET = "unit-test-client-secret"
INITIAL_TOKEN = "initial-credential-value"
RENEWED_TOKEN_PREFIX = "renewed-credential-"
SHAREPOINT_DOMAIN = "contoso.sharepoint.com"
OTHER_SHAREPOINT_DOMAIN = "contoso-my.sharepoint.com"
BATCH_URL = "https://graph.microsoft.com/v1.0/$batch"
RESOURCE_URL = "https://graph.microsoft.com/v1.0/users"


class _FakeTokenEndpoint:
  """Stands in for the Entra token endpoint and records request activity."""

  def __init__(self) -> None:
    self._lock = threading.Lock()
    self._hold = threading.Event()
    self.accepting = True
    # Serial numbers of requests that are answered without a token.
    self.unavailable_serials = frozenset()
    self.request_count = 0
    self.in_flight = 0
    self.peak_in_flight = 0
    # Optional callable that keeps the first request open until it returns.
    # Tests use it to line peers up behind that request before it finishes,
    # so results do not depend on how quickly threads or tasks are scheduled.
    self.first_request_hold = None
    self.first_request_hold_released = None

  def issue_token(self) -> str:
    """Records one request and returns the token issued for it."""
    with self._lock:
      self.request_count += 1
      self.in_flight += 1
      self.peak_in_flight = max(self.peak_in_flight, self.in_flight)
      serial = self.request_count
    try:
      if serial == 1 and self.first_request_hold is not None:
        self.first_request_hold_released = bool(self.first_request_hold())
      # Keep the request open briefly so peer workers overlap with it.
      self._hold.wait(REQUEST_HOLD_SECONDS)
      if not self.accepting or serial in self.unavailable_serials:
        raise requests.exceptions.ConnectionError(
            f"endpoint not available client_secret={CLIENT_SECRET}"
        )
      return f"{RENEWED_TOKEN_PREFIX}{serial}"
    finally:
      with self._lock:
        self.in_flight -= 1

  def post(self, url, headers=None, data=None, timeout=None, **kwargs):
    """Mirrors requests.Session.post for the token request."""
    del url, headers, data, timeout, kwargs
    return entra_fakes.token_response(self.issue_token())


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
  """Async counterpart of _FakeGraphSession.

  all_initial_sent is set once initial_sends_expected requests have carried
  the initial token.
  """

  def __init__(self, initial_sends_expected: int = 0) -> None:
    self.sent_tokens: list[str] = []
    self.all_initial_sent = threading.Event()
    self._initial_sends_expected = initial_sends_expected

  def get(self, url, headers=None, timeout=None, allow_redirects=None):
    del url, timeout, allow_redirects
    token = headers["Authorization"].removeprefix("Bearer ")
    self.sent_tokens.append(token)
    if self.sent_tokens.count(INITIAL_TOKEN) == self._initial_sends_expected:
      self.all_initial_sent.set()
    return _FakeAsyncResponse(401 if token == INITIAL_TOKEN else 200)


class _OpenAsyncLimiter:
  """Limiter stand-in that admits every request."""

  async def __aenter__(self) -> "_OpenAsyncLimiter":
    return self

  async def __aexit__(self, *exc_info) -> None:
    return None


class _WaiterCountingLock:
  """Lock that reports how many threads are waiting to acquire it."""

  def __init__(self) -> None:
    self._lock = threading.Lock()
    self._waiters_changed = threading.Condition()
    self._waiters = 0

  def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
    with self._waiters_changed:
      self._waiters += 1
      self._waiters_changed.notify_all()
    try:
      return self._lock.acquire(blocking, timeout)
    finally:
      with self._waiters_changed:
        self._waiters -= 1

  def release(self) -> None:
    self._lock.release()

  def __enter__(self) -> "_WaiterCountingLock":
    self.acquire()
    return self

  def __exit__(self, *exc_info) -> None:
    self.release()

  def wait_for_waiters(self, count: int) -> bool:
    """Blocks until count threads are waiting; False after the timeout."""
    with self._waiters_changed:
      return self._waiters_changed.wait_for(
          lambda: self._waiters >= count, timeout=JOIN_TIMEOUT_SECONDS
      )


def _hold_first_request_until_peers_wait(
    endpoint: _FakeTokenEndpoint, peers: int
) -> _WaiterCountingLock:
  """Returns a lock whose first holder's request stays open for its peers.

  The caller installs the lock on the token manager. The first token request
  then finishes only once that many other workers are waiting on that lock.
  """
  lock = _WaiterCountingLock()
  endpoint.first_request_hold = lambda: lock.wait_for_waiters(peers)
  return lock


def _use_renewal_lock(test_case: unittest.TestCase, manager, lock) -> None:
  """Makes every token slot of manager renew under lock for one test."""
  patcher = mock.patch.object(manager, "_renewal_lock", return_value=lock)
  patcher.start()
  test_case.addCleanup(patcher.stop)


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
      # Capture any worker-thread failure so the main test thread can assert on it.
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


class _FakeClock:
  """Monotonic clock that moves only when advanced."""

  def __init__(self, start: float = 1000.0) -> None:
    self._lock = threading.Lock()
    self._now = start

  def __call__(self) -> float:
    with self._lock:
      return self._now

  def advance(self, seconds: float) -> None:
    """Moves the clock forward; it has the same signature as time.sleep."""
    with self._lock:
      self._now += max(0.0, seconds)


def _install_fake_clock(test_case: unittest.TestCase) -> _FakeClock:
  """Replaces the clock that renewal cooldowns use for one test."""
  clock = _FakeClock()
  patcher = mock.patch.object(auth_manager, "_monotonic", clock)
  patcher.start()
  test_case.addCleanup(patcher.stop)
  return clock


def _response_with_retry_after(value: str) -> requests.Response:
  response = requests.Response()
  response.status_code = 429
  response.headers["Retry-After"] = value
  return response


def _start_thread(target) -> tuple[threading.Thread, list]:
  """Runs target on a daemon thread and collects its return value."""
  results = []
  thread = threading.Thread(
      target=lambda: results.append(target()), daemon=True
  )
  thread.start()
  return thread, results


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
    self.manager.token_session.post = self.endpoint.post
    entra_fakes.answer_metadata_requests(self.manager)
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
    clock = _install_fake_clock(self)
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

    # The lock is available again, so once any renewal cooldown has passed
    # the next renewal goes through.
    clock.advance(auth_manager._RENEWAL_COOLDOWN_MAX_SECONDS)  # pylint: disable=protected-access
    self.endpoint.accepting = True
    self.assertTrue(
        self.manager.refresh_token_data(
            self.token_data, presented_token=INITIAL_TOKEN
        )
    )
    self.assertTrue(
        self.token_data["token"].startswith(RENEWED_TOKEN_PREFIX)
    )

  def test_waiting_workers_share_follow_up_request_that_issued_no_token(self):
    self.endpoint.accepting = False
    _use_renewal_lock(
        self,
        self.manager,
        _hold_first_request_until_peers_wait(self.endpoint, WORKER_COUNT - 1),
    )

    def _worker(_index):
      return self.manager.refresh_token_data(
          self.token_data, self._log, presented_token=INITIAL_TOKEN
      )

    results, raised, unfinished = _run_workers(_worker)

    self._assert_workers_completed(raised, unfinished)
    self.assertTrue(self.endpoint.first_request_hold_released)
    self.assertEqual(results, [False] * WORKER_COUNT)
    self.assertEqual(self.endpoint.request_count, 2)
    self.assertEqual(self.endpoint.peak_in_flight, 1)
    self.assertEqual(self.token_data["token"], INITIAL_TOKEN)
    self._assert_logs_hold_no_credentials()

  def test_waiting_workers_use_token_issued_by_follow_up_request(self):
    self.endpoint.unavailable_serials = frozenset({1})
    _use_renewal_lock(
        self,
        self.manager,
        _hold_first_request_until_peers_wait(self.endpoint, WORKER_COUNT - 1),
    )

    def _worker(_index):
      return self.manager.refresh_token_data(
          self.token_data, self._log, presented_token=INITIAL_TOKEN
      )

    results, raised, unfinished = _run_workers(_worker)

    self._assert_workers_completed(raised, unfinished)
    self.assertTrue(self.endpoint.first_request_hold_released)
    self.assertEqual(sorted(results), [False] + [True] * (WORKER_COUNT - 1))
    self.assertEqual(self.endpoint.request_count, 2)
    self.assertEqual(self.token_data["token"], f"{RENEWED_TOKEN_PREFIX}2")
    self._assert_logs_hold_no_credentials()

  def test_caller_arriving_after_renewal_issued_no_token_asks_again(self):
    self.endpoint.accepting = False
    self.assertFalse(
        self.manager.refresh_token_data(
            self.token_data, presented_token=INITIAL_TOKEN
        )
    )
    self.endpoint.accepting = True

    renewed = self.manager.refresh_token_data(
        self.token_data, presented_token=INITIAL_TOKEN
    )

    self.assertTrue(renewed)
    self.assertEqual(self.endpoint.request_count, 2)
    self.assertEqual(self.token_data["token"], f"{RENEWED_TOKEN_PREFIX}2")

  def test_expired_slot_checkout_shares_follow_up_request_that_issued_no_token(
      self,
  ):
    self.endpoint.accepting = False
    self.token_data["expires_at"] = time.time() - 1
    for _ in range(WORKER_COUNT):
      self.manager.token_queue.put(self.token_data)
    _use_renewal_lock(
        self,
        self.manager,
        _hold_first_request_until_peers_wait(self.endpoint, WORKER_COUNT - 1),
    )

    def _worker(_index):
      return self.manager.get_valid_token_slot(self._log)["token"]

    results, raised, unfinished = _run_workers(_worker)

    self._assert_workers_completed(raised, unfinished)
    self.assertTrue(self.endpoint.first_request_hold_released)
    self.assertEqual(results, [INITIAL_TOKEN] * WORKER_COUNT)
    self.assertEqual(self.endpoint.request_count, 2)
    self._assert_logs_hold_no_credentials()

  def test_waiting_worker_of_another_application_asks_for_its_own_token(self):
    self.endpoint.accepting = False
    manager = auth_manager.TokenManager(
        tenant_id=TENANT_ID,
        client_ids=[CLIENT_ID, OTHER_CLIENT_ID],
        client_secrets=[CLIENT_SECRET, CLIENT_SECRET],
        concurrency=1,
        retries=3,
        backoff=1,
    )
    self.addCleanup(manager.close)
    manager.token_session.post = self.endpoint.post
    entra_fakes.answer_metadata_requests(manager)
    _use_renewal_lock(
        self,
        manager,
        _hold_first_request_until_peers_wait(self.endpoint, 2),
    )
    slots = [
        {
            "token": INITIAL_TOKEN,
            "expires_at": time.time() + 3600,
            "client_id": client_id,
        }
        for client_id in (CLIENT_ID, OTHER_CLIENT_ID)
    ]
    # Two workers of the first application and one of the second wait
    # together. Requests are counted per application, so the two requests of
    # the first application leave the second one to send its own.
    worker_slots = [slots[0], slots[0], slots[1]]

    def _worker(index):
      return manager.refresh_token_data(
          worker_slots[index], self._log, presented_token=INITIAL_TOKEN
      )

    results, raised, unfinished = _run_workers(_worker, count=3)

    self._assert_workers_completed(raised, unfinished)
    self.assertTrue(self.endpoint.first_request_hold_released)
    self.assertEqual(results, [False, False, False])
    self.assertEqual(self.endpoint.request_count, 3)
    self.assertEqual(self.endpoint.peak_in_flight, 1)


class TokenManagerRenewalCooldownTest(_CoordinatedRefreshTestCase):

  def setUp(self):
    super().setUp()
    self.clock = _install_fake_clock(self)

  def _refresh(self) -> bool:
    return self.manager.refresh_token_data(
        self.token_data, self._log, presented_token=INITIAL_TOKEN
    )

  def test_single_request_that_issued_no_token_starts_no_cooldown(self):
    self.endpoint.accepting = False

    renewed = self._refresh()

    self.assertFalse(renewed)
    self.assertEqual(self.manager.renewal_retry_delay(self.token_data), 0.0)

  def test_cooldown_starts_after_two_requests_issue_no_token(self):
    self.endpoint.accepting = False
    self._refresh()
    self._refresh()

    renewed = self._refresh()

    self.assertFalse(renewed)
    self.assertEqual(self.endpoint.request_count, 2)
    self.assertEqual(
        self.manager.renewal_retry_delay(self.token_data),
        auth_manager._RENEWAL_COOLDOWN_BASE_SECONDS,  # pylint: disable=protected-access
    )
    self._assert_logs_hold_no_credentials()

  def test_cooldown_doubles_with_each_failure_up_to_the_maximum(self):
    self.endpoint.accepting = False
    delays = []

    for _ in range(8):
      self._refresh()
      delay = self.manager.renewal_retry_delay(self.token_data)
      delays.append(delay)
      self.clock.advance(delay)

    self.assertEqual(delays, [0.0, 2.0, 4.0, 8.0, 16.0, 32.0, 60.0, 60.0])
    self.assertEqual(self.endpoint.request_count, 8)

  def test_token_issued_after_cooldown_clears_it(self):
    self.endpoint.accepting = False
    self._refresh()
    self._refresh()
    self.clock.advance(self.manager.renewal_retry_delay(self.token_data))
    self.endpoint.accepting = True

    renewed = self._refresh()

    self.assertTrue(renewed)
    self.assertEqual(self.token_data["token"], f"{RENEWED_TOKEN_PREFIX}3")
    self.assertEqual(self.manager.renewal_retry_delay(self.token_data), 0.0)
    # The failure count starts again, so one more failure starts no cooldown.
    self.endpoint.accepting = False
    self.assertFalse(
        self.manager.refresh_token_data(
            self.token_data, presented_token=self.token_data["token"]
        )
    )
    self.assertEqual(self.manager.renewal_retry_delay(self.token_data), 0.0)

  def test_retry_after_sent_by_entra_sets_the_cooldown(self):
    error = requests.exceptions.HTTPError(
        "throttled", response=_response_with_retry_after("30")
    )

    with mock.patch.object(self.manager, "_request_token", side_effect=error):
      renewed = self._refresh()

    self.assertFalse(renewed)
    self.assertEqual(self.manager.renewal_retry_delay(self.token_data), 30.0)

  def test_expired_slot_checkout_skips_renewal_during_cooldown(self):
    self.endpoint.accepting = False
    self._refresh()
    self._refresh()
    self.token_data["expires_at"] = time.time() - 1
    self.manager.token_queue.put(self.token_data)

    slot = self.manager.get_valid_token_slot(self._log)

    self.assertEqual(slot["token"], INITIAL_TOKEN)
    self.assertEqual(self.endpoint.request_count, 2)

  def test_cooldowns_are_kept_per_application(self):
    self.endpoint.accepting = False
    self._refresh()
    self._refresh()
    other_slot = {
        "token": INITIAL_TOKEN,
        "expires_at": time.time() + 3600,
        "client_id": OTHER_CLIENT_ID,
    }

    delay = self.manager.renewal_retry_delay(other_slot)

    self.assertEqual(delay, 0.0)


class RetryAfterSecondsTest(unittest.TestCase):

  def test_header_values(self):
    cases = [
        ("30", 30.0),
        ("0", 0.0),
        ("2.5", 2.5),
        ("999", auth_manager._RENEWAL_COOLDOWN_MAX_SECONDS),  # pylint: disable=protected-access
        ("soon", 0.0),
        ("-5", 0.0),
        ("nan", 0.0),
        ("inf", 0.0),
    ]
    for value, expected in cases:
      with self.subTest(value=value):
        error = requests.exceptions.HTTPError(
            "throttled", response=_response_with_retry_after(value)
        )

        seconds = auth_manager._retry_after_seconds(error)  # pylint: disable=protected-access

        self.assertEqual(seconds, expected)

  def test_header_on_a_chained_cause_is_used(self):
    cause = requests.exceptions.HTTPError(
        "throttled", response=_response_with_retry_after("12")
    )
    error = ConnectionError("token request did not complete")
    error.__cause__ = cause

    seconds = auth_manager._retry_after_seconds(error)  # pylint: disable=protected-access

    self.assertEqual(seconds, 12.0)

  def test_other_headers_are_skipped(self):
    response = _response_with_retry_after("7")
    response.headers = {"Content-Type": "application/json", **response.headers}
    error = requests.exceptions.HTTPError("throttled", response=response)

    seconds = auth_manager._retry_after_seconds(error)  # pylint: disable=protected-access

    self.assertEqual(seconds, 7.0)

  def test_causes_beyond_the_checked_depth_are_ignored(self):
    error = requests.exceptions.HTTPError(
        "throttled", response=_response_with_retry_after("9")
    )
    for _ in range(auth_manager._MAX_ERROR_CAUSES_CHECKED):  # pylint: disable=protected-access
      wrapper = ConnectionError("wrapped")
      wrapper.__cause__ = error
      error = wrapper

    seconds = auth_manager._retry_after_seconds(error)  # pylint: disable=protected-access

    self.assertEqual(seconds, 0.0)

  def test_errors_without_a_header_give_zero(self):
    response = requests.Response()
    response.status_code = 500
    cases = [
        None,
        requests.exceptions.ConnectionError("network"),
        requests.exceptions.HTTPError("server", response=response),
    ]
    for error in cases:
      with self.subTest(error=repr(error)):
        self.assertEqual(auth_manager._retry_after_seconds(error), 0.0)  # pylint: disable=protected-access


class HoldLockUnlessStoppedTest(unittest.TestCase):

  def test_lock_is_held_in_body_and_released_without_stop_event(self):
    lock = threading.Lock()

    with auth_manager.hold_lock_unless_stopped(lock, None) as held:
      locked_in_body = lock.locked()

    self.assertTrue(held)
    self.assertTrue(locked_in_body)
    self.assertFalse(lock.locked())

  def test_lock_is_held_in_body_and_released_with_stop_event(self):
    lock = threading.Lock()

    with auth_manager.hold_lock_unless_stopped(
        lock, threading.Event()
    ) as held:
      locked_in_body = lock.locked()

    self.assertTrue(held)
    self.assertTrue(locked_in_body)
    self.assertFalse(lock.locked())

  def test_stop_set_before_acquiring_reports_not_held_and_releases(self):
    lock = threading.Lock()
    stop_event = threading.Event()
    stop_event.set()

    with auth_manager.hold_lock_unless_stopped(lock, stop_event) as held:
      pass

    self.assertFalse(held)
    self.assertFalse(lock.locked())

  def test_stop_while_waiting_leaves_the_other_holder_in_place(self):
    lock = threading.Lock()
    lock.acquire()
    self.addCleanup(lock.release)
    stop_event = threading.Event()
    stop_event.set()

    with auth_manager.hold_lock_unless_stopped(lock, stop_event) as held:
      pass

    self.assertFalse(held)
    self.assertTrue(lock.locked())

  def test_error_in_body_releases_the_lock(self):
    lock = threading.Lock()

    with self.assertRaises(RuntimeError):
      with auth_manager.hold_lock_unless_stopped(lock, threading.Event()):
        raise RuntimeError("body failed")

    self.assertFalse(lock.locked())

  @mock.patch.object(auth_manager, "_STOP_POLL_SECONDS", 0.01)
  def test_waits_until_the_other_holder_releases_when_stop_is_not_set(self):
    lock = threading.Lock()
    lock.acquire()
    release_timer = threading.Timer(0.1, lock.release)
    release_timer.start()
    self.addCleanup(release_timer.cancel)

    with auth_manager.hold_lock_unless_stopped(
        lock, threading.Event()
    ) as held:
      locked_in_body = lock.locked()

    self.assertTrue(held)
    self.assertTrue(locked_in_body)
    self.assertFalse(lock.locked())


class TokenManagerStopTest(_CoordinatedRefreshTestCase):

  def setUp(self):
    super().setUp()
    self.stop_event = threading.Event()
    self.lock = _WaiterCountingLock()
    _use_renewal_lock(self, self.manager, self.lock)

  def _stop_while_waiting(self, target):
    self.lock.acquire()
    self.addCleanup(self.lock.release)
    thread, results = _start_thread(target)
    self.assertTrue(self.lock.wait_for_waiters(1))
    started = time.monotonic()

    self.stop_event.set()
    thread.join(timeout=JOIN_TIMEOUT_SECONDS)

    self.assertFalse(thread.is_alive())
    self.assertLess(time.monotonic() - started, 5.0)
    return results

  def test_waiting_caller_returns_after_stop_without_request(self):
    results = self._stop_while_waiting(
        lambda: self.manager.refresh_token_data(
            self.token_data,
            presented_token=INITIAL_TOKEN,
            stop_event=self.stop_event,
        )
    )

    self.assertEqual(results, [False])
    self.assertEqual(self.endpoint.request_count, 0)

  def test_stop_set_before_the_call_sends_no_request(self):
    self.stop_event.set()

    renewed = self.manager.refresh_token_data(
        self.token_data,
        presented_token=INITIAL_TOKEN,
        stop_event=self.stop_event,
    )

    self.assertFalse(renewed)
    self.assertEqual(self.endpoint.request_count, 0)

  def test_caller_with_stop_event_renews_when_stop_is_not_set(self):
    renewed = self.manager.refresh_token_data(
        self.token_data,
        presented_token=INITIAL_TOKEN,
        stop_event=self.stop_event,
    )

    self.assertTrue(renewed)
    self.assertEqual(self.endpoint.request_count, 1)

  def test_waiting_expired_slot_checkout_returns_after_stop(self):
    self.token_data["expires_at"] = time.time() - 1
    self.manager.token_queue.put(self.token_data)

    results = self._stop_while_waiting(
        lambda: self.manager.get_valid_token_slot(
            self._log, stop_event=self.stop_event
        )
    )

    self.assertEqual(results, [self.token_data])
    self.assertEqual(self.token_data["token"], INITIAL_TOKEN)
    self.assertEqual(self.endpoint.request_count, 0)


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

  @mock.patch("util.connectors.random.uniform", return_value=0.0)
  @mock.patch("util.connectors.time.sleep", return_value=None)
  def test_url_invoker_batches_complete_with_follow_up_token(
      self, _sleep, _uniform
  ):
    self.endpoint.unavailable_serials = frozenset({1})
    _use_renewal_lock(
        self,
        self.manager,
        _hold_first_request_until_peers_wait(self.endpoint, WORKER_COUNT - 1),
    )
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
    self.assertTrue(self.endpoint.first_request_hold_released)
    self.assertEqual(self.endpoint.request_count, 2)
    for index, responses in enumerate(results):
      self.assertEqual(list(responses), [str(index)])
    self._assert_logs_hold_no_credentials()

  @mock.patch("util.connectors.random.uniform", return_value=0.0)
  @mock.patch("util.connectors.time.sleep")
  def test_url_invoker_keeps_batches_when_follow_up_issues_no_token(
      self, sleep, _uniform
  ):
    clock = _install_fake_clock(self)
    sleep.side_effect = clock.advance
    self.endpoint.unavailable_serials = frozenset({1, 2})
    _use_renewal_lock(
        self,
        self.manager,
        _hold_first_request_until_peers_wait(self.endpoint, WORKER_COUNT - 1),
    )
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
    self.assertTrue(self.endpoint.first_request_hold_released)
    # The shared request and its follow-up issued no token; one request sent
    # after the cooldown issued the token every worker then used.
    self.assertEqual(self.endpoint.request_count, 3)
    for index, responses in enumerate(results):
      self.assertEqual(list(responses), [str(index)])
    self.assertEqual(
        set(session.sent_tokens) - {INITIAL_TOKEN},
        {f"{RENEWED_TOKEN_PREFIX}3"},
    )
    self.assertFalse(any("dropped permanently" in line for line in self.logs))
    self._assert_logs_hold_no_credentials()

  @mock.patch("util.connectors.random.uniform", return_value=0.0)
  @mock.patch("util.connectors.time.sleep")
  def test_url_invoker_ends_batch_when_renewal_keeps_failing(
      self, sleep, _uniform
  ):
    clock = _install_fake_clock(self)
    sleep.side_effect = clock.advance
    self.endpoint.accepting = False
    invoker = connectors.UrlInvoker(self.manager, 1, 1, 0, 0.0)
    session = _FakeGraphSession()

    responses = invoker.execute_batch_request(
        session=session,
        batch_url=BATCH_URL,
        token_manager=self.manager,
        token_data=self.token_data,
        requests_payload=[{"id": "1", "method": "GET", "url": "/users"}],
        logger=self._log,
        context="concurrency_test",
    )

    self.assertEqual(responses, {})
    # Each attempt of the batch (the manager allows 3) asked for one token.
    self.assertEqual(len(session.sent_tokens), self.manager.retries)
    self.assertEqual(self.endpoint.request_count, self.manager.retries)
    retry_lines = [
        line for line in self.logs if "Retrying 1 pending request(s)" in line
    ]
    self.assertEqual(len(retry_lines), self.manager.retries)
    self.assertTrue(any("dropped permanently" in line for line in self.logs))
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
    session = _FakeAsyncGraphSession(initial_sends_expected=WORKER_COUNT)
    # The renewal stays open until every task has sent the initial token, so
    # the counts below do not depend on how quickly tasks are scheduled.
    self.endpoint.first_request_hold = lambda: session.all_initial_sent.wait(
        JOIN_TIMEOUT_SECONDS
    )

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
    self.assertTrue(self.endpoint.first_request_hold_released)
    self.assertEqual(self.endpoint.request_count, 1)
    self.assertEqual(session.sent_tokens.count(INITIAL_TOKEN), WORKER_COUNT)
    self.assertEqual(
        session.sent_tokens.count(f"{RENEWED_TOKEN_PREFIX}1"), WORKER_COUNT
    )
    self._assert_logs_hold_no_credentials()


class _CertTokenManagerTestCase(unittest.TestCase):
  """Shared fixtures: a real CertTokenManager wired to a fake token endpoint."""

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


class CertTokenManagerCoordinatedRefreshTest(_CertTokenManagerTestCase):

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

  def test_waiting_workers_share_follow_up_request_that_issued_no_token(self):
    self.endpoint.accepting = False
    _use_renewal_lock(
        self,
        self.manager,
        _hold_first_request_until_peers_wait(self.endpoint, WORKER_COUNT - 1),
    )
    logs: list[str] = []

    def _worker(_index):
      return self.manager.refresh_token_data(
          self.token_data, logs.append, presented_token=INITIAL_TOKEN
      )

    results, raised, unfinished = _run_workers(_worker)

    self.assertEqual(unfinished, [])
    self.assertEqual(raised, [])
    self.assertTrue(self.endpoint.first_request_hold_released)
    self.assertEqual(results, [False] * WORKER_COUNT)
    self.assertEqual(self.endpoint.request_count, 2)
    self.assertEqual(self.endpoint.peak_in_flight, 1)
    self.assertEqual(self.token_data["token"], INITIAL_TOKEN)
    self.assertEqual(len(logs), 2)

  def test_waiting_workers_use_token_issued_by_follow_up_request(self):
    self.endpoint.unavailable_serials = frozenset({1})
    _use_renewal_lock(
        self,
        self.manager,
        _hold_first_request_until_peers_wait(self.endpoint, WORKER_COUNT - 1),
    )

    def _worker(_index):
      return self.manager.refresh_token_data(
          self.token_data, presented_token=INITIAL_TOKEN
      )

    results, raised, unfinished = _run_workers(_worker)

    self.assertEqual(unfinished, [])
    self.assertEqual(raised, [])
    self.assertTrue(self.endpoint.first_request_hold_released)
    self.assertEqual(sorted(results), [False] + [True] * (WORKER_COUNT - 1))
    self.assertEqual(self.endpoint.request_count, 2)
    self.assertEqual(self.token_data["token"], f"{RENEWED_TOKEN_PREFIX}2")

  def test_caller_arriving_after_renewal_issued_no_token_asks_again(self):
    self.endpoint.accepting = False
    self.assertFalse(
        self.manager.refresh_token_data(
            self.token_data, presented_token=INITIAL_TOKEN
        )
    )
    self.endpoint.accepting = True

    renewed = self.manager.refresh_token_data(
        self.token_data, presented_token=INITIAL_TOKEN
    )

    self.assertTrue(renewed)
    self.assertEqual(self.endpoint.request_count, 2)
    self.assertEqual(self.token_data["token"], f"{RENEWED_TOKEN_PREFIX}2")

  def test_expired_slot_checkout_shares_follow_up_request_that_issued_no_token(
      self,
  ):
    self.endpoint.accepting = False
    self.token_data["expires_at"] = time.time() - 1
    domain_queue = queue.Queue()
    for _ in range(WORKER_COUNT):
      domain_queue.put(self.token_data)
    self.manager._domain_queues[SHAREPOINT_DOMAIN] = domain_queue  # pylint: disable=protected-access
    _use_renewal_lock(
        self,
        self.manager,
        _hold_first_request_until_peers_wait(self.endpoint, WORKER_COUNT - 1),
    )

    def _worker(_index):
      return self.manager.get_valid_token_slot(SHAREPOINT_DOMAIN)["token"]

    results, raised, unfinished = _run_workers(_worker)

    self.assertEqual(unfinished, [])
    self.assertEqual(raised, [])
    self.assertTrue(self.endpoint.first_request_hold_released)
    self.assertEqual(results, [INITIAL_TOKEN] * WORKER_COUNT)
    self.assertEqual(self.endpoint.request_count, 2)

  def test_waiting_worker_of_another_domain_asks_for_its_own_token(self):
    self.endpoint.accepting = False
    _use_renewal_lock(
        self,
        self.manager,
        _hold_first_request_until_peers_wait(self.endpoint, 2),
    )
    slots = [
        {
            "token": INITIAL_TOKEN,
            "expires_at": time.time() + 3600,
            "client_id": CLIENT_ID,
            "domain": domain,
        }
        for domain in (SHAREPOINT_DOMAIN, OTHER_SHAREPOINT_DOMAIN)
    ]
    # Two workers of the first domain and one of the second wait together.
    # Requests are counted per application and domain, so the two requests
    # of the first domain leave the second one to send its own.
    worker_slots = [slots[0], slots[0], slots[1]]

    def _worker(index):
      return self.manager.refresh_token_data(
          worker_slots[index], presented_token=INITIAL_TOKEN
      )

    results, raised, unfinished = _run_workers(_worker, count=3)

    self.assertEqual(unfinished, [])
    self.assertEqual(raised, [])
    self.assertTrue(self.endpoint.first_request_hold_released)
    self.assertEqual(results, [False, False, False])
    self.assertEqual(self.endpoint.request_count, 3)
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


class CertTokenManagerCooldownAndStopTest(_CertTokenManagerTestCase):
  """Renewal cooldown and Stop handling for SharePoint token slots."""

  def setUp(self):
    super().setUp()
    self.clock = _install_fake_clock(self)
    self.stop_event = threading.Event()

  def _refresh(self) -> bool:
    return self.manager.refresh_token_data(
        self.token_data, presented_token=INITIAL_TOKEN
    )

  def _queue_expired_slot(self) -> None:
    self.token_data["expires_at"] = time.time() - 1
    domain_queue = queue.Queue()
    domain_queue.put(self.token_data)
    self.manager._domain_queues[SHAREPOINT_DOMAIN] = domain_queue  # pylint: disable=protected-access

  def _stop_while_waiting(self, target):
    lock = _WaiterCountingLock()
    _use_renewal_lock(self, self.manager, lock)
    lock.acquire()
    self.addCleanup(lock.release)
    thread, results = _start_thread(target)
    self.assertTrue(lock.wait_for_waiters(1))

    self.stop_event.set()
    thread.join(timeout=JOIN_TIMEOUT_SECONDS)

    self.assertFalse(thread.is_alive())
    return results

  def test_cooldown_starts_after_two_requests_issue_no_token(self):
    self.endpoint.accepting = False
    self._refresh()
    self._refresh()

    renewed = self._refresh()

    self.assertFalse(renewed)
    self.assertEqual(self.endpoint.request_count, 2)
    self.assertEqual(
        self.manager.renewal_retry_delay(self.token_data),
        auth_manager._RENEWAL_COOLDOWN_BASE_SECONDS,  # pylint: disable=protected-access
    )

  def test_token_issued_after_cooldown_clears_it(self):
    self.endpoint.accepting = False
    self._refresh()
    self._refresh()
    self.clock.advance(self.manager.renewal_retry_delay(self.token_data))
    self.endpoint.accepting = True

    renewed = self._refresh()

    self.assertTrue(renewed)
    self.assertEqual(self.endpoint.request_count, 3)
    self.assertEqual(self.manager.renewal_retry_delay(self.token_data), 0.0)

  def test_retry_after_on_the_cause_sets_the_cooldown(self):
    cause = requests.exceptions.HTTPError(
        "throttled", response=_response_with_retry_after("20")
    )

    def _acquire(client_id, sharepoint_domain, current_logger=None):
      del client_id, sharepoint_domain, current_logger
      raise ConnectionError("token request did not complete") from cause

    self.manager._acquire_token_for_domain = _acquire  # pylint: disable=protected-access

    renewed = self._refresh()

    self.assertFalse(renewed)
    self.assertEqual(self.manager.renewal_retry_delay(self.token_data), 20.0)

  def test_cooldowns_are_kept_per_domain(self):
    self.endpoint.accepting = False
    self._refresh()
    self._refresh()
    other_slot = dict(self.token_data, domain=OTHER_SHAREPOINT_DOMAIN)

    delay = self.manager.renewal_retry_delay(other_slot)

    self.assertEqual(delay, 0.0)

  def test_expired_slot_checkout_skips_renewal_during_cooldown(self):
    self.endpoint.accepting = False
    self._refresh()
    self._refresh()
    self._queue_expired_slot()

    slot = self.manager.get_valid_token_slot(SHAREPOINT_DOMAIN)

    self.assertEqual(slot["token"], INITIAL_TOKEN)
    self.assertEqual(self.endpoint.request_count, 2)

  def test_expired_slot_checkout_failure_and_success_update_cooldown(self):
    self.endpoint.accepting = False
    self._refresh()
    self._queue_expired_slot()
    self.manager.get_valid_token_slot(SHAREPOINT_DOMAIN)
    delay_after_failure = self.manager.renewal_retry_delay(self.token_data)
    self.clock.advance(delay_after_failure)
    self.endpoint.accepting = True
    self._queue_expired_slot()

    slot = self.manager.get_valid_token_slot(SHAREPOINT_DOMAIN)

    self.assertEqual(
        delay_after_failure,
        auth_manager._RENEWAL_COOLDOWN_BASE_SECONDS,  # pylint: disable=protected-access
    )
    self.assertEqual(slot["token"], f"{RENEWED_TOKEN_PREFIX}3")
    self.assertEqual(self.manager.renewal_retry_delay(self.token_data), 0.0)

  def test_waiting_caller_returns_after_stop_without_request(self):
    results = self._stop_while_waiting(
        lambda: self.manager.refresh_token_data(
            self.token_data,
            presented_token=INITIAL_TOKEN,
            stop_event=self.stop_event,
        )
    )

    self.assertEqual(results, [False])
    self.assertEqual(self.endpoint.request_count, 0)

  def test_waiting_expired_slot_checkout_returns_after_stop(self):
    self._queue_expired_slot()

    results = self._stop_while_waiting(
        lambda: self.manager.get_valid_token_slot(
            SHAREPOINT_DOMAIN, stop_event=self.stop_event
        )
    )

    self.assertEqual(results, [self.token_data])
    self.assertEqual(self.token_data["token"], INITIAL_TOKEN)
    self.assertEqual(self.endpoint.request_count, 0)


class PerSlotRenewalLockTest(_CoordinatedRefreshTestCase):
  """Each token slot key renews under its own lock."""

  def test_slots_share_a_lock_only_with_the_same_application(self):
    same_application = dict(self.token_data)
    other_application = dict(self.token_data, client_id=OTHER_CLIENT_ID)

    lock = self.manager._renewal_lock(self.token_data)  # pylint: disable=protected-access

    self.assertIs(self.manager._renewal_lock(same_application), lock)  # pylint: disable=protected-access
    self.assertIsNot(self.manager._renewal_lock(other_application), lock)  # pylint: disable=protected-access

  def test_renewal_of_one_application_does_not_wait_for_another(self):
    manager = auth_manager.TokenManager(
        tenant_id=TENANT_ID,
        client_ids=[CLIENT_ID, OTHER_CLIENT_ID],
        client_secrets=[CLIENT_SECRET, CLIENT_SECRET],
        concurrency=1,
        retries=3,
        backoff=1,
    )
    self.addCleanup(manager.close)
    manager.token_session.post = self.endpoint.post
    entra_fakes.answer_metadata_requests(manager)
    first_in_request = threading.Event()
    second_done = threading.Event()

    def _hold_first_request():
      first_in_request.set()
      return second_done.wait(JOIN_TIMEOUT_SECONDS)

    self.endpoint.first_request_hold = _hold_first_request
    first_slot, second_slot = (
        {
            "token": INITIAL_TOKEN,
            "expires_at": time.time() + 3600,
            "client_id": client_id,
        }
        for client_id in (CLIENT_ID, OTHER_CLIENT_ID)
    )
    thread, first_results = _start_thread(
        lambda: manager.refresh_token_data(
            first_slot, presented_token=INITIAL_TOKEN
        )
    )
    self.assertTrue(first_in_request.wait(JOIN_TIMEOUT_SECONDS))

    second_renewed = manager.refresh_token_data(
        second_slot, presented_token=INITIAL_TOKEN
    )
    second_done.set()
    thread.join(timeout=JOIN_TIMEOUT_SECONDS)

    self.assertTrue(second_renewed)
    self.assertEqual(first_results, [True])
    self.assertTrue(self.endpoint.first_request_hold_released)
    self.assertEqual(self.endpoint.peak_in_flight, 2)


class CertPerSlotRenewalLockTest(_CertTokenManagerTestCase):
  """Each SharePoint domain renews under its own lock."""

  def test_slots_share_a_lock_only_with_the_same_domain(self):
    same_domain = dict(self.token_data)
    other_domain = dict(self.token_data, domain=OTHER_SHAREPOINT_DOMAIN)

    lock = self.manager._renewal_lock(self.token_data)  # pylint: disable=protected-access

    self.assertIs(self.manager._renewal_lock(same_domain), lock)  # pylint: disable=protected-access
    self.assertIsNot(self.manager._renewal_lock(other_domain), lock)  # pylint: disable=protected-access

  def test_renewal_for_one_domain_does_not_wait_for_another(self):
    first_in_request = threading.Event()
    second_done = threading.Event()

    def _hold_first_request():
      first_in_request.set()
      return second_done.wait(JOIN_TIMEOUT_SECONDS)

    self.endpoint.first_request_hold = _hold_first_request
    other_slot = dict(self.token_data, domain=OTHER_SHAREPOINT_DOMAIN)
    thread, first_results = _start_thread(
        lambda: self.manager.refresh_token_data(
            self.token_data, presented_token=INITIAL_TOKEN
        )
    )
    self.assertTrue(first_in_request.wait(JOIN_TIMEOUT_SECONDS))

    second_renewed = self.manager.refresh_token_data(
        other_slot, presented_token=INITIAL_TOKEN
    )
    second_done.set()
    thread.join(timeout=JOIN_TIMEOUT_SECONDS)

    self.assertTrue(second_renewed)
    self.assertEqual(first_results, [True])
    self.assertTrue(self.endpoint.first_request_hold_released)
    self.assertEqual(self.endpoint.peak_in_flight, 2)


class StopEventPassThroughTest(unittest.TestCase):
  """Workers hand the scan's Stop event to the token manager."""

  def setUp(self):
    super().setUp()
    self.token_manager = mock.Mock(retries=1)
    self.token_manager.renewal_retry_delay.return_value = 0.0
    self.token_data = {"token": INITIAL_TOKEN, "client_id": CLIENT_ID}
    # The back-off wait reports Stop, so each worker ends after one attempt.
    self.stop_event = mock.Mock()
    self.stop_event.is_set.return_value = False
    self.stop_event.wait.return_value = True

  def _batch_client_run(self, response) -> None:
    session = mock.Mock()
    session.post.return_value = response
    client = batch_client.GraphBatchClient()
    with self.assertRaises(RuntimeError):
      client.execute_batch_request(
          session=session,
          batch_url=BATCH_URL,
          token_manager=self.token_manager,
          token_data=self.token_data,
          requests_payload=[{"id": "1", "method": "GET", "url": "/users"}],
          metrics=mock.Mock(),
          limiter=mock.Mock(),
          stop_event=self.stop_event,
      )

  def _assert_refresh_received_stop_event(self) -> None:
    self.token_manager.refresh_token_data.assert_called_once_with(
        self.token_data,
        presented_token=INITIAL_TOKEN,
        stop_event=self.stop_event,
    )

  def test_graph_batch_client_outer_401(self):
    self._batch_client_run(mock.Mock(status_code=401))

    self._assert_refresh_received_stop_event()

  def test_graph_batch_client_item_401(self):
    response = mock.Mock(status_code=200)
    response.json.return_value = {"responses": [{"id": "1", "status": 401}]}

    self._batch_client_run(response)

    self._assert_refresh_received_stop_event()

  @mock.patch("util.connectors.random.uniform", return_value=0.0)
  @mock.patch("util.connectors.time.sleep", return_value=None)
  def test_url_invoker_item_401(self, _sleep, _uniform):
    response = mock.Mock(status_code=200)
    response.json.return_value = {
        "responses": [{"id": "1", "status": 401, "body": {}}]
    }
    session = mock.Mock()
    session.post.return_value = response
    invoker = connectors.UrlInvoker(self.token_manager, 1, 1, 0, 0.0)

    invoker.execute_batch_request(
        session=session,
        batch_url=BATCH_URL,
        token_manager=self.token_manager,
        token_data=self.token_data,
        requests_payload=[{"id": "1", "method": "GET", "url": "/users"}],
        logger=lambda _message: None,
        stop_event=self.stop_event,
    )

    self._assert_refresh_received_stop_event()

  def test_url_invoker_slot_checkout(self):
    stop_event = threading.Event()
    stop_event.set()
    self.token_manager.get_valid_token_slot.return_value = self.token_data
    invoker = connectors.UrlInvoker(self.token_manager, 1, 1, 0, 0.0)
    logs: list[str] = []

    invoker.invoke(RESOURCE_URL, [], logs.append, stop_event=stop_event)

    self.token_manager.get_valid_token_slot.assert_called_once_with(
        logs.append, stop_event=stop_event
    )
    self.token_manager.return_token_slot.assert_called_once_with(
        self.token_data
    )

  @mock.patch(
      "util.files_shallow.sp_rest_connector.time.sleep", return_value=None
  )
  def test_sp_rest_connector_401(self, _sleep):
    stop_event = threading.Event()
    slot = dict(self.token_data, domain=SHAREPOINT_DOMAIN)
    self.token_manager.get_valid_token_slot.return_value = slot
    self.token_manager.get_session.return_value.get.return_value = mock.Mock(
        status_code=401, text="Unauthorized"
    )
    connector = sp_rest_connector.SpRestConnector(
        self.token_manager, max_retries=2
    )
    logs: list[str] = []

    with self.assertRaises(PermissionError):
      connector._execute_get(  # pylint: disable=protected-access
          f"https://{SHAREPOINT_DOMAIN}/_api/web",
          f"https://{SHAREPOINT_DOMAIN}",
          SHAREPOINT_DOMAIN,
          logs.append,
          stop_event,
      )

    self.token_manager.get_valid_token_slot.assert_called_once_with(
        SHAREPOINT_DOMAIN, logs.append, stop_event=stop_event
    )
    self.token_manager.refresh_token_data.assert_called_once_with(
        slot,
        logs.append,
        presented_token=INITIAL_TOKEN,
        stop_event=stop_event,
    )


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
    self.assertTrue(py_files)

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
