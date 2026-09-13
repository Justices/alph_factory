"""Bounded retries and shared request pacing for the managed BRAIN session."""

from __future__ import annotations

import math
import random
import threading
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import requests


class SubmissionUncertainError(RuntimeError):
    """The platform may have accepted a submission; never automatically repost it."""


def retry_after_seconds(value: str | None, default: float = 0.0) -> float:
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        try:
            when = parsedate_to_datetime(value)
            if when.tzinfo is None:
                when = when.replace(tzinfo=timezone.utc)
            seconds = (when - datetime.now(timezone.utc)).total_seconds()
        except (TypeError, ValueError, OverflowError):
            return default
    return max(0.0, seconds) if math.isfinite(seconds) else default


class RequestPacer:
    """Coordinate request starts and throttle cooldowns across local threads."""

    def __init__(self, interval: float = 0.5) -> None:
        self.interval = interval
        self._next_at = 0.0
        self._lock = threading.Lock()

    def acquire(self, deadline: float | None = None) -> None:
        while True:
            with self._lock:
                now = time.monotonic()
                delay = self._next_at - now
                if delay <= 0:
                    self._next_at = now + self.interval
                    return
                if deadline is not None and now + delay >= deadline:
                    error = requests.Timeout("Rate limit cooldown exceeds managed request time budget")
                    error.retry_after = delay
                    raise error
            time.sleep(delay)

    def defer(self, seconds: float) -> None:
        with self._lock:
            self._next_at = max(self._next_at, time.monotonic() + seconds)


BRAIN_PACER = RequestPacer()


def send_with_policy(send, request, *, pacer=BRAIN_PACER, **kwargs):
    """Retry reads only; preserve error responses and uncertainty of writes."""
    kwargs["timeout"] = kwargs.get("timeout") or (10.0, 30.0)
    safe_read = request.method in {"GET", "HEAD", "OPTIONS"}
    submission = request.method == "POST" and request.url.rstrip("/").endswith("/simulations")
    attempts = 3 if safe_read else 1
    deadline = time.monotonic() + 90.0
    if submission:
        kwargs["allow_redirects"] = False
    for attempt in range(attempts):
        pacer.acquire(deadline=deadline)
        try:
            response = send(request, **kwargs)
        except (requests.Timeout, requests.ConnectionError) as error:
            if submission:
                raise SubmissionUncertainError(
                    "Submission outcome unknown; reconcile platform activity before resubmitting."
                ) from error
            if attempt + 1 == attempts:
                raise
            pacer.defer(2 ** attempt + random.uniform(0.1, 0.5))
            continue
        if response.status_code in {429, 500, 502, 503, 504}:
            delay = retry_after_seconds(response.headers.get("Retry-After"), 2 ** attempt)
            pacer.defer(delay + random.uniform(0.1, 0.5))
            if submission and response.status_code != 429:
                response.close()
                raise SubmissionUncertainError(
                    f"Submission outcome unknown (HTTP {response.status_code}); reconcile platform activity before resubmitting."
                )
            if safe_read and attempt + 1 < attempts and time.monotonic() + delay + 0.5 < deadline:
                response.close()
                continue
        return response
