"""Bounded, keep-alive connection pool for the business route (``/app``).

Why this module exists (and why urllib is not enough here):

* ``urllib`` opens a fresh TCP connection for every request, so the repeated
  inspection/publish traffic pays the connect cost every time.  This pool
  keeps idle HTTP/1.1 connections alive and reuses them for the next request
  to the same origin.
* The number of upstream connections must have one configurable hard ceiling.
  A connection counts against the ceiling from the moment it is being
  established, while it is in use and while it sits idle.
* Requests wait for a free slot.  When the ceiling is reached and a request
  for a *new* origin arrives, an idle connection of another (old) origin is
  closed to make room, so switching the business target cannot deadlock.
* A request that still has no slot ``FORWARD_TIMEOUT_SECONDS`` after queueing
  fails with :class:`PoolTimeout` and never touches the upstream.

The management/trial route keeps using one-shot urllib requests: its traffic
is operator probing, not the high-volume business path.
"""

from __future__ import annotations

import http.client
import logging
import ssl
import threading
import time
import urllib.parse
from collections.abc import Callable
from dataclasses import dataclass

logger = logging.getLogger(__name__)


class PoolTimeout(Exception):
    """Raised when a queued request cannot get a slot before its deadline."""


class PoolConnectError(Exception):
    """Raised when a pooled connection could not be established."""


def origin_key(target: str) -> str:
    """Canonical (scheme, host, port) identity used for pooling."""

    parts = urllib.parse.urlsplit(target)
    scheme = parts.scheme.lower()
    host = (parts.hostname or "").lower()
    port = parts.port or (443 if scheme == "https" else 80)
    return f"{scheme}://{host}:{port}"


class _TrackedHTTPConnection(http.client.HTTPConnection):
    """An HTTPConnection that remembers whether any bytes were sent.

    A write request whose bytes have already left the gateway must never be
    replayed automatically; the flag lets the caller distinguish a failure
    that happened before the first send (safe to retry once) from a failure
    that happened mid-write (never retry).
    """

    gateway_sent: bool = False

    def send(self, data):  # type: ignore[override]
        super().send(data)
        self.gateway_sent = True


class _TrackedHTTPSConnection(http.client.HTTPSConnection):
    gateway_sent: bool = False

    def send(self, data):  # type: ignore[override]
        super().send(data)
        self.gateway_sent = True


@dataclass
class PooledConnection:
    conn: http.client.HTTPConnection
    origin: str
    # True while the connection is parked on the idle list.
    idle: bool = False
    # True when this object was taken from the idle list rather than dialed.
    reused: bool = False


class BusinessConnectionPool:
    """Keep-alive pool with a single global connection ceiling.

    All bookkeeping happens under one condition variable; actual TCP
    handshakes run outside the lock so a slow connect does not block the
    panel or other origins.
    """

    def __init__(self, limit: int, *, ssl_context: ssl.SSLContext | None = None) -> None:
        if not isinstance(limit, int) or limit < 1:
            raise ValueError("connection limit must be a positive integer")
        self.limit = limit
        self._ssl_context = ssl_context or ssl.create_default_context()
        self._cond = threading.Condition(threading.RLock())
        # origin -> idle connections, most recently released last.
        self._idle: dict[str, list[PooledConnection]] = {}
        # Total slots held: connecting + in-use + idle.
        self._total = 0
        self._idle_count = 0
        self._waiters = 0
        self._connects = 0
        self._reuses = 0
        self._evictions = 0
        self._stale_retries = 0
        self._closed = False

    # ------------------------------------------------------------------ stats

    def stats(self) -> dict:
        with self._cond:
            return {
                "limit": self.limit,
                "total": self._total,
                "idle": self._idle_count,
                "in_use": self._total - self._idle_count,
                "waiting": self._waiters,
                "connects": self._connects,
                "reuses": self._reuses,
                "evictions": self._evictions,
                "stale_retries": self._stale_retries,
                "idle_by_origin": {
                    origin: len(entries) for origin, entries in self._idle.items()
                },
            }

    # ---------------------------------------------------------------- acquire

    def acquire(
        self,
        target_getter: Callable[[], str],
        deadline: float,
        *,
        connect_timeout: float = 10.0,
    ) -> tuple[PooledConnection, str]:
        """Wait for a connection to the current business target.

        ``target_getter`` is re-evaluated on every wake-up, so a request that
        waits for a slot is routed to the target saved *latest* while requests
        that already hold a slot keep using the target they were granted.
        Returns the connection together with the target it was granted for.
        """

        with self._cond:
            self._waiters += 1
            granted_origin: str | None = None
            try:
                while True:
                    now = time.monotonic()
                    if now >= deadline:
                        raise PoolTimeout(
                            "等待业务上游连接名额超时"
                            f"（{self._waiters} 个请求在等，上限 {self.limit}）"
                        )
                    target = target_getter()
                    origin = origin_key(target)
                    idle_list = self._idle.get(origin)
                    if idle_list:
                        pc = idle_list.pop()
                        if not idle_list:
                            del self._idle[origin]
                        pc.idle = False
                        pc.reused = True
                        self._idle_count -= 1
                        self._reuses += 1
                        return pc, target
                    if self._total < self.limit:
                        self._total += 1
                        granted_origin = origin
                        break
                    # Ceiling reached: hand over the slot of an idle
                    # connection belonging to another (old) origin.  Same
                    # origin idle conns would have been reused above.
                    evicted: PooledConnection | None = None
                    for other_origin, others in self._idle.items():
                        if other_origin != origin and others:
                            evicted = others.pop()
                            if not others:
                                del self._idle[other_origin]
                            break
                    if evicted is not None:
                        evicted.idle = False
                        self._idle_count -= 1
                        self._evictions += 1
                        self._close_quiet(evicted)
                        granted_origin = origin
                        logger.info(
                            "连接名额已满，回收旧源站 %s 的空闲连接给 %s",
                            evicted.origin,
                            origin,
                        )
                        break
                    # Cap the wait so the deadline is re-checked promptly even
                    # if no release notification happens to wake this thread;
                    # a coarse 1 s wait could otherwise let a request acquire a
                    # slot after its queue deadline had passed.
                    self._cond.wait(
                        timeout=min(0.1, max(0.0, deadline - now))
                    )
            finally:
                self._waiters -= 1

        # TCP/TLS handshake outside the pool lock.  The connect timeout is an
        # independent per-socket budget; ``deadline`` only bounds queueing.
        pc = self._connect(granted_origin, target, connect_timeout)
        with self._cond:
            self._connects += 1
        return pc, target

    def _connect(
        self, origin: str, target: str, connect_timeout: float
    ) -> PooledConnection:
        parts = urllib.parse.urlsplit(target)
        if parts.scheme.lower() == "https":
            conn: http.client.HTTPConnection = _TrackedHTTPSConnection(
                parts.hostname,
                parts.port,
                context=self._ssl_context,
                timeout=connect_timeout,
            )
        else:
            conn = _TrackedHTTPConnection(
                parts.hostname, parts.port, timeout=connect_timeout
            )
        try:
            conn.connect()
        except (OSError, http.client.HTTPException) as exc:
            self._release_slot_after_failed_connect(origin)
            raise PoolConnectError(str(exc) or repr(exc)) from exc
        return PooledConnection(conn=conn, origin=origin)

    def _release_slot_after_failed_connect(self, origin: str) -> None:
        with self._cond:
            self._total = max(0, self._total - 1)
            self._cond.notify_all()

    # ---------------------------------------------------------------- release

    def release(self, pc: PooledConnection, *, reusable: bool) -> None:
        """Return a connection to the pool, or close it and free its slot."""

        with self._cond:
            if reusable and not self._closed:
                pc.idle = True
                self._idle.setdefault(pc.origin, []).append(pc)
                self._idle_count += 1
            else:
                self._close_quiet(pc)
                self._total = max(0, self._total - 1)
            # A slot changed owner; wake every waiter so the newest saved
            # target is re-evaluated (not just the longest waiter).
            self._cond.notify_all()

    def record_stale_retry(self) -> None:
        """Count one pre-send failure that will be retried on a new dial."""

        with self._cond:
            self._stale_retries += 1

    def close_idle(self, origin: str | None = None) -> int:
        """Close idle connections (optionally of one origin) and free slots."""

        closed = 0
        with self._cond:
            origins = [origin] if origin is not None else list(self._idle)
            for key in origins:
                entries = self._idle.pop(key, [])
                for pc in entries:
                    self._close_quiet(pc)
                    closed += 1
            self._idle_count = max(0, self._idle_count - closed)
            self._total = max(0, self._total - closed)
            if closed:
                self._cond.notify_all()
        return closed

    def close(self) -> None:
        with self._cond:
            self._closed = True
            for entries in self._idle.values():
                for pc in entries:
                    self._close_quiet(pc)
            self._total = max(0, self._total - self._idle_count)
            self._idle_count = 0
            self._idle.clear()
            self._cond.notify_all()

    @staticmethod
    def _close_quiet(pc: PooledConnection) -> None:
        try:
            pc.conn.close()
        except OSError:
            logger.debug("关闭上游连接失败 origin=%s", pc.origin, exc_info=True)
