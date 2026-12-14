import math
import random
import threading

from util import redactor
from util import security_validators
from util.auth_manager import TokenManager
# Endpoint constants are defined once in util.constants and re-exported here.
from util.constants import GRAPH_BASE_URL, GRAPH_BETA_URL, TOKEN_URL_TEMPLATE
from urllib3.util.retry import Retry
from requests.adapters import HTTPAdapter
from typing import Any, Callable, Dict, List, Optional
from util.utils import get_success_responses, get_failed_responses_that_can_be_retried
import requests
import queue
import time
import base64
import json

MAX_RETRIES = 30
MAX_AUTH_RETRIES = 3
MAX_RETRY_AFTER_SEC = 300.0
BACKOFF = 2
SHOW_LOAD_MULTIPLIER = False
USE_MSFT_BACKOFF = True
MAX_LOGGED_BATCH_ITEMS = 5


def _summarize_batch_items(items: List[Dict[str, Any]]) -> str:
    """Returns bounded, sanitized summaries of batch sub-responses for logs."""
    summaries = [
        redactor.format_batch_item_summary(item)
        for item in items[:MAX_LOGGED_BATCH_ITEMS]
    ]
    remaining = len(items) - len(summaries)
    if remaining > 0:
        summaries.append(f"and {remaining} more")
    return " | ".join(summaries)


def _parse_retry_after(
    raw_value: Any,
    default: float,
    max_wait: float = MAX_RETRY_AFTER_SEC,
) -> float:
    """Parses a numeric Retry-After header, rejecting negative/NaN/inf and clamping."""
    if raw_value is None:
        return min(max(0.0, float(default)), max_wait)
    try:
        parsed = float(raw_value)
    except (ValueError, TypeError):
        return min(max(0.0, float(default)), max_wait)
    if not math.isfinite(parsed) or parsed < 0:
        return min(max(0.0, float(default)), max_wait)
    return min(parsed, max_wait)

class UrlInvoker():
    def __init__(self, token_manager: TokenManager, batch_retry_count: int, batch_backoff: int, initial_delay: int, jitter: float):
        self.token_manager = token_manager
        self.batch_retry_count = batch_retry_count
        self.batch_backoff = batch_backoff
        self.initial_delay = initial_delay
        self.jitter = jitter
        self.throttle_until = 0.0
        self.lock = threading.Lock()

    # Warning: Doesn't have support for paginated responses. They are handled in the callers themselves
    def invoke(
        self, 
        url: str, 
        batch: List[Dict[str, Any]], 
        logger: Callable[[str], None], 
        stop_event: Optional[threading.Event] = None,
        context: str = ""
    ) -> List[Dict[str, Any]]:

        # Initialised before the try so the finally/return below stay valid even
        # if no token slot can be checked out (e.g. the manager never signed in).
        token_data = None
        final_responses = []
        failed_responses = []
        try:
            # Failsafe
            if logger is None:
                logger = lambda x: None

            token_data = self.token_manager.get_valid_token_slot(
                logger, stop_event=stop_event
            )
            session = self.token_manager.get_session()

            batch_url = f"{url}/$batch"

            curr_batch = batch.copy()

            retry_count = 0
            while retry_count < self.batch_retry_count:
                responses = self.execute_batch_request(
                        session,
                        batch_url,
                        self.token_manager,
                        token_data,
                        curr_batch,
                        logger,
                        stop_event,
                        context
                    )
                
                final_responses += get_success_responses(responses)
                failed_responses = get_failed_responses_that_can_be_retried(responses)
                failed_response_ids = [response["id"] for response in failed_responses]

                curr_batch = [request for request in curr_batch if str(request["id"]) in failed_response_ids]

                if len(failed_responses) > 0:
                    wait_time = self.initial_delay * pow(self.batch_backoff, retry_count) + random.uniform(0, self.jitter)
                    retry_count += 1
                    time.sleep(wait_time)
                else:
                    break

            if len(failed_responses) > 0:
                logger(
                    "Consistent failures observed for the following: "
                    f"{_summarize_batch_items(failed_responses)}"
                )

        except Exception as e:
            logger(f"Error in {context}: {e}")
        finally:
            if token_data is not None:
                self.token_manager.return_token_slot(token_data)

        return final_responses + failed_responses

    """
        @returns Map of the request ID in batch to the relevant response.
    """
    def execute_batch_request(
        self,
        session: requests.Session,
        batch_url: str,
        token_manager: TokenManager,
        token_data: Dict[str, Any],
        requests_payload: List[Dict[str, Any]],
        logger: Callable[[str], None],
        stop_event: Optional[threading.Event] = None,
        context: str = "",
    ) -> Dict[str, Any]:
        """Executes a batch request against MS Graph with retry logic for throttling."""
        successful_responses = {}
        pending_requests = requests_payload
        max_retries = token_manager.retries
        current_try = 0
        auth_retries = 0

        while pending_requests and current_try < max_retries:
            if stop_event and stop_event.is_set():
                break
            
            current_try += 1

            throttle_sleep = 0.0
            with self.lock:
                now = time.time()
                if now < self.throttle_until:
                    throttle_sleep = min(
                        self.throttle_until - now, MAX_RETRY_AFTER_SEC
                    )

            if throttle_sleep > 0:
                logger(
                    f"Global throttling active. Sleeping for {throttle_sleep:.1f}s"
                    " before sending request..."
                )
                if stop_event:
                    if stop_event.wait(timeout=throttle_sleep):
                        break
                else:
                    time.sleep(throttle_sleep)
            
            # Add jitter to stagger requests after lock is released
            # Sleeps randomly between 0.1 and 2.0 seconds
            time.sleep(random.uniform(0.1, 2.0)) 

            payload = {"requests": pending_requests}

            # Build headers dynamically so they use the refreshed token if updated.
            # The shared slot is read once so the header and any later renewal
            # request refer to the same token.
            sent_token = token_data["token"]
            headers = {
                "Authorization": f"Bearer {sent_token}",
                "Content-Type": "application/json",
            }

            try:
                resp = session.post(
                    batch_url,
                    headers=headers,
                    json=payload,
                    timeout=(security_validators.DEFAULT_HTTP_TIMEOUT[0], 180),
                )
                if resp.status_code == 200:
                    auth_retries = 0
                    try:
                        batch_responses = resp.json().get("responses", [])
                    except ValueError:
                        logger(f"Invalid JSON response in batch. Retrying...")
                        time.sleep(2)
                        continue

                    # Graph returns response ids as strings, while requests built by
                    # create_batches use int ids, so match on the string form.
                    current_batch_map = {str(r["id"]): r for r in pending_requests}
                    next_retry_requests = []
                    retry_after_delay = 0
                    needs_refresh = False

                    def request_url(response_id):
                        return current_batch_map.get(str(response_id), {}).get("url")

                    for response_item in batch_responses:
                        req_id = response_item.get("id")
                        status = response_item.get("status")
                        body = response_item.get("body")

                        if not body:
                            logger(f"WARNING: Response item {req_id} in {context} has missing or empty body! Status: {status} | URL: {request_url(req_id)}")
                        if status in [429, 401, 500, 502, 503, 504] and str(req_id) not in current_batch_map:
                            logger(f"WARNING: Retryable response [{status}] in {context} could not be matched to its request and will not be retried | URL: {request_url(req_id)}")
                        if status == 429:
                            logger(
                                f"Received Throttling error for {batch_url} | "
                                f"{redactor.format_batch_item_summary(response_item)}"
                            )
                            headers_429 = response_item.get("headers", {})
                            raw_retry_after = headers_429.get("Retry-After")
                            if raw_retry_after is None:
                                wait_sec = 0.0
                            else:
                                wait_sec = _parse_retry_after(
                                    raw_retry_after, default=2.0
                                )

                            retry_after_delay = max(retry_after_delay, wait_sec)
                            with self.lock:
                                self.throttle_until = max(
                                    self.throttle_until, time.time() + wait_sec
                                )
                            if str(req_id) in current_batch_map:
                                next_retry_requests.append(current_batch_map[str(req_id)])
                        elif status == 401:
                            # Handle inner 401 (just in case single items fail authorization)
                            needs_refresh = True
                            if str(req_id) in current_batch_map:
                                next_retry_requests.append(current_batch_map[str(req_id)])
                                retry_after_delay = max(retry_after_delay, 2)
                        elif status in [500, 502, 503, 504]:
                            if str(req_id) in current_batch_map:
                                next_retry_requests.append(current_batch_map[str(req_id)])
                                retry_after_delay = max(retry_after_delay, 2)
                        elif isinstance(body, dict) and "error" in body:
                            # Failsafe for uncaught errors; pass through so callers record accurate failure status/message.
                            successful_responses[req_id] = response_item
                            logger(
                                f"Error encountered in batch response in {context}: "
                                f"{redactor.format_batch_item_summary(response_item)} | URL: {request_url(req_id)}"
                            )
                        else:
                            successful_responses[req_id] = response_item
                            if not isinstance(status, int) or status < 200 or status >= 300:
                                logger(
                                    f"Error encountered in batch response in {context}: "
                                    f"{redactor.format_batch_item_summary(response_item)} | URL: {request_url(req_id)}"
                                )

                    returned_ids = {str(response_item.get("id")) for response_item in batch_responses}
                    for request in pending_requests:
                        if str(request["id"]) not in returned_ids:
                            logger(f"WARNING: No response item for request {request['id']} in {context} | URL: {request.get('url')}")

                    if next_retry_requests:
                        if stop_event and stop_event.is_set():
                            break

                        if needs_refresh:
                            logger(
                                f"Individual items returned 401 in {context}. Refreshing token"
                                " inline..."
                            )
                            token_manager.refresh_token_data(
                                token_data,
                                presented_token=sent_token,
                                stop_event=stop_event,
                            )

                        # If we have a specific Retry-After delay (retry_after_delay > 0), use it directly.
                        # Otherwise, use exponential backoff.
                        if retry_after_delay > 0 and USE_MSFT_BACKOFF:
                            sleep_time = float(retry_after_delay)
                            # Add jitter (0-1000ms)
                            sleep_time += random.uniform(0, 1.0)
                        else:
                            sleep_time = BACKOFF ** (current_try - 1)

                        # Increased cap from 30s to 300s to handle severe throttling without dropping data
                        sleep_time = min(sleep_time, 300)

                        logger(
                            f"Batch partial failure: {len(next_retry_requests)} items failed "
                            f"(429/401/5xx). Retrying in {sleep_time:.1f}s..."
                        )
                        if stop_event and stop_event.is_set():
                            break

                        if stop_event:
                            if stop_event.wait(timeout=sleep_time):
                                break
                        else:
                            time.sleep(sleep_time)
                        pending_requests = next_retry_requests
                    else:
                        pending_requests = []
                elif resp.status_code == 429:
                    if stop_event and stop_event.is_set():
                        break
                    raw_header = resp.headers.get("Retry-After")
                    default_wait = (
                        5.0 if raw_header is None else float(5 * (current_try + 1))
                    )
                    wait = _parse_retry_after(raw_header, default=default_wait)
                    # Add jitter
                    wait += random.uniform(0, 1.0)

                    logger(
                        f"Batch 429 Throttled. Waiting {wait:.1f}s..."
                    )
                    if stop_event:
                        if stop_event.wait(timeout=wait):
                            break
                    else:
                        time.sleep(wait)
                    continue
                elif resp.status_code == 401:
                    # Handle outer batch 401 (entire batch rejected due to token expiry)
                    if stop_event and stop_event.is_set():
                        break
                    auth_retries += 1
                    if auth_retries > MAX_AUTH_RETRIES:
                        logger(
                            f"Batch 401 Unauthorized persisted after {MAX_AUTH_RETRIES} "
                            f"token refresh attempts in {context}. Aborting batch."
                        )
                        break
                    logger(
                        f"Batch 401 Unauthorized in {context}. Refreshing token inline "
                        f"({auth_retries}/{MAX_AUTH_RETRIES})..."
                    )
                    if token_manager.refresh_token_data(
                        token_data,
                        presented_token=sent_token,
                        stop_event=stop_event,
                    ):
                        logger("Successfully refreshed token after 401.")
                        # Do not penalize normal retry budget for a successful refresh.
                        current_try -= 1
                        continue
                    if stop_event and stop_event.is_set():
                        break
                    # The pending items are kept and sent again after a
                    # back-off. MAX_AUTH_RETRIES above bounds how often.
                    wait = max(
                        token_manager.renewal_retry_delay(token_data),
                        float(min(BACKOFF ** auth_retries, 30)),
                    ) + random.uniform(0, 1.0)
                    logger(
                        f"Token renewal did not complete in {context}. Retrying "
                        f"{len(pending_requests)} pending request(s) in "
                        f"{wait:.1f}s ({auth_retries}/{MAX_AUTH_RETRIES})."
                    )
                    if stop_event:
                        if stop_event.wait(timeout=wait):
                            break
                    else:
                        time.sleep(wait)
                    continue
                else:
                    logger(
                        f"Batch failed with {resp.status_code}:"
                        f" {redactor.format_http_error(resp)}"
                    )
                    break
            except security_validators.DisallowedHostError:
                raise
            except Exception as e:
                err_summary = redactor.truncate(
                    redactor.sanitize_secrets(f"{type(e).__name__}: {e}")
                )
                logger(
                    "Network Exception in batch (Attempt"
                    f" {current_try}/{max_retries}): {err_summary}"
                )
                if current_try < max_retries:
                    if stop_event and stop_event.is_set():
                        break
                    if stop_event:
                        if stop_event.wait(timeout=min(2 * current_try, 30)):
                            break
                    else:
                        time.sleep(min(2 * current_try, 30))
                    continue
                else:
                    logger(f"Max retries reached for batch in {context}. Data lost.")
                    break

        if pending_requests and (stop_event is None or not stop_event.is_set()):
            logger(
                f"WARNING: Max retries ({max_retries}) reached in {context}."
                f" {len(pending_requests)} items dropped permanently."
                f" URLs: {', '.join(str(request.get('url')) for request in pending_requests)}"
            )
        elif pending_requests and stop_event is not None and stop_event.is_set():
            logger(
                f"WARNING: Not retrying requests in {context} due to stop event"
            )

        return successful_responses

