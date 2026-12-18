"""Shared async HTTP plumbing for the Polymarket REST clients (Gamma, CLOB).

* ``RateLimiter`` - an asyncio token bucket (client-side throttle at ``max_rps``).
* ``ApiClient`` - wraps ``httpx.AsyncClient`` with JSON helpers, repeated-key list params,
  retries with exponential backoff + jitter on 429 / 5xx / transport errors (honouring
  ``Retry-After``), and ``ApiError`` for every other failure.

Everything time-related (``sleep``, ``clock``, ``rng``) is injectable so tests never wait.
No credentials pass through this module: it only serves public, unauthenticated endpoints.
"""

from __future__ import annotations

import asyncio
import email.utils
import logging
import math
import random
import time
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from typing import Any

import httpx

log = logging.getLogger(__name__)

USER_AGENT = "apab/0.1"
DEFAULT_MAX_ATTEMPTS = 4
DEFAULT_BACKOFF_BASE_S = 0.5
DEFAULT_BACKOFF_MAX_S = 30.0
_BODY_SNIPPET = 500  # characters of a response body kept in ApiError / logs

SleepFn = Callable[[float], Awaitable[None]]


class ApiError(RuntimeError):
    """A REST call failed for good (non-retryable status, retries exhausted or a bad payload).

    ``status`` is the HTTP status, or ``None`` when no response was received (transport error).
    ``body`` is (a prefix of) the response text or the transport error description.
    ``retry_after``: the seconds of the last response's ``Retry-After`` header, when it had one
    (a caller that paces many requests waits that long before it goes on).
    """

    def __init__(self, status: int | None, body: str, url: str = "", retry_after: float | None = None):
        self.status = status
        self.body = body
        self.url = url
        self.retry_after = retry_after
        super().__init__(f"HTTP {status if status is not None else 'transport error'} {url}: {body}")


def _is_retryable_status(status: int) -> bool:
    return status == 429 or 500 <= status <= 599


class RateLimiter:
    """Async token bucket: on average at most ``rate`` acquisitions per second.

    The bucket starts full with ``burst`` tokens (default: ``max(1, rate)``). ``rate <= 0``
    disables limiting. Concurrent callers are served in FIFO order via an asyncio lock.
    """

    def __init__(
        self,
        rate: float,
        burst: float | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: SleepFn = asyncio.sleep,
    ):
        self.rate = float(rate)
        self.capacity = float(burst) if burst is not None else max(1.0, self.rate)
        if self.capacity < 1.0:
            raise ValueError("burst must be >= 1")
        self._clock = clock
        self._sleep = sleep
        self._tokens = self.capacity
        self._last = clock()
        self._lock = asyncio.Lock()

    def _refill(self) -> None:
        now = self._clock()
        elapsed = max(0.0, now - self._last)
        self._last = now
        self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)

    async def acquire(self) -> None:
        """Wait (via the injected ``sleep``) until a token is available, then consume it."""
        if self.rate <= 0:
            return
        async with self._lock:
            self._refill()
            while self._tokens < 1.0:
                await self._sleep((1.0 - self._tokens) / self.rate)
                self._refill()
            self._tokens -= 1.0


def _encode_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def encode_params(params: Mapping[str, Any] | None) -> list[tuple[str, str]]:
    """Encode query params: ``None`` dropped, bools as true/false, sequences as repeated keys."""
    out: list[tuple[str, str]] = []
    for key, value in (params or {}).items():
        if value is None:
            continue
        if isinstance(value, (list, tuple, set, frozenset)):
            out.extend((key, _encode_value(v)) for v in value if v is not None)
        else:
            out.append((key, _encode_value(value)))
    return out


def parse_retry_after(value: str | None, now: datetime | None = None) -> float | None:
    """Seconds to wait from a ``Retry-After`` header (delta-seconds or HTTP-date), else None."""
    if not value:
        return None
    value = value.strip()
    try:
        secs = float(value)
    except ValueError:
        try:
            when = email.utils.parsedate_to_datetime(value)
        except (TypeError, ValueError):
            return None
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        secs = (when - (now or datetime.now(UTC))).total_seconds()
    if not math.isfinite(secs):
        return None
    return max(0.0, secs)


class ApiClient:
    """Base class for JSON REST clients with rate limiting, retries and uniform errors.

    ``get_json``/``post_json`` return the decoded JSON body, ``None`` on HTTP 404 (callers map
    that to their Optional / empty results), and raise ``ApiError`` otherwise.
    """

    def __init__(
        self,
        base_url: str,
        timeout_s: float = 15.0,
        max_rps: float = 5.0,
        transport: httpx.AsyncBaseTransport | None = None,
        *,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        backoff_base_s: float = DEFAULT_BACKOFF_BASE_S,
        backoff_max_s: float = DEFAULT_BACKOFF_MAX_S,
        sleep: SleepFn = asyncio.sleep,
        clock: Callable[[], float] = time.monotonic,
        rng: Callable[[], float] = random.random,
    ):
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        self.base_url = base_url.rstrip("/")
        self.max_attempts = max_attempts
        self.backoff_base_s = backoff_base_s
        self.backoff_max_s = backoff_max_s
        self._sleep = sleep
        self._rng = rng
        self.limiter = RateLimiter(max_rps, clock=clock, sleep=sleep)
        self._client = httpx.AsyncClient(
            base_url=self.base_url,
            timeout=timeout_s,
            transport=transport,
            headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
        )

    async def aclose(self) -> None:
        """Close the underlying HTTP connection pool."""
        await self._client.aclose()

    async def __aenter__(self) -> ApiClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()

    # ------------------------------------------------------------------ public helpers
    async def get_json(self, path: str, params: Mapping[str, Any] | None = None) -> Any:
        """GET ``path`` and decode JSON. List-valued params become repeated keys. 404 -> None."""
        return await self._request("GET", path, params=params)

    async def post_json(self, path: str, body: Any, params: Mapping[str, Any] | None = None) -> Any:
        """POST ``body`` as JSON to ``path`` and decode the JSON response. 404 -> None."""
        return await self._request("POST", path, params=params, body=body)

    # ------------------------------------------------------------------ internals
    def _backoff_delay(self, attempt: int, retry_after: float | None) -> float:
        """Delay before retry number ``attempt`` (1-based): exponential with up to +50% jitter."""
        base = min(self.backoff_max_s, self.backoff_base_s * (2 ** (attempt - 1)))
        delay = base * (1.0 + 0.5 * self._rng())
        if retry_after is not None:
            delay = max(delay, retry_after)
        return min(delay, self.backoff_max_s)

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        body: Any = None,
    ) -> Any:
        query = encode_params(params)
        url = f"{self.base_url}{path}"
        kwargs: dict[str, Any] = {"params": query}
        if method != "GET":
            kwargs["json"] = body
        last_error: ApiError | None = None
        for attempt in range(1, self.max_attempts + 1):
            await self.limiter.acquire()
            retry_after: float | None = None
            try:
                resp = await self._client.request(method, path, **kwargs)
            except httpx.TransportError as exc:
                last_error = ApiError(None, f"{type(exc).__name__}: {exc}", url)
                log.warning("%s %s failed (attempt %d/%d): %s", method, path, attempt, self.max_attempts,
                            last_error.body)
            else:
                if resp.status_code == 404:
                    return None
                if resp.is_success:
                    return self._decode(resp, url)
                text = resp.text[:_BODY_SNIPPET]
                if not _is_retryable_status(resp.status_code):
                    raise ApiError(resp.status_code, text, url)
                retry_after = parse_retry_after(resp.headers.get("Retry-After"))
                last_error = ApiError(resp.status_code, text, url, retry_after)
                log.warning("%s %s -> HTTP %d (attempt %d/%d)", method, path, resp.status_code, attempt,
                            self.max_attempts)
            if attempt < self.max_attempts:
                await self._sleep(self._backoff_delay(attempt, retry_after))
        assert last_error is not None
        raise last_error

    @staticmethod
    def _decode(resp: httpx.Response, url: str) -> Any:
        if not resp.content:
            return None
        try:
            return resp.json()
        except ValueError as exc:
            raise ApiError(resp.status_code, f"invalid JSON: {resp.text[:_BODY_SNIPPET]}", url) from exc
