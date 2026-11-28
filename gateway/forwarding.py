"""HTTP forwarding helpers used by both live proxying and trial probes."""

from __future__ import annotations

import http.client
import logging
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from .pool import (
    BusinessConnectionPool,
    PoolConnectError,
    PoolTimeout,
)

logger = logging.getLogger(__name__)


HOP_BY_HOP_HEADERS = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
}

PROBE_PREVIEW_CHARS = 4000


@dataclass
class UpstreamResponse:
    url: str
    status: int | None = None
    # A list of pairs preserves repeated headers such as Set-Cookie.
    headers: list[tuple[str, str]] = field(default_factory=list)
    body: bytes = b""
    latency_ms: float = 0.0
    error: str | None = None
    error_detail: str | None = None
    # The target this request was actually granted for, and whether its
    # upstream connection was taken from the keep-alive pool.
    effective_target: str | None = None
    reused_connection: bool = False

    @property
    def timed_out_waiting(self) -> bool:
        return self.error == "pool_slot_timeout"

    def header(self, name: str) -> str | None:
        lowered = name.lower()
        for key, value in self.headers:
            if key.lower() == lowered:
                return value
        return None

    @property
    def ok(self) -> bool:
        return (
            self.error is None
            and self.status is not None
            and 200 <= self.status < 400
        )

    def body_text(self, limit: int = PROBE_PREVIEW_CHARS) -> str:
        text = self.body.decode("utf-8", errors="replace")
        if len(text) > limit:
            return text[:limit] + f"\n…（已截断，共 {len(text)} 字符）"
        return text

    def public(self) -> dict:
        return {
            "url": self.url,
            "status": self.status,
            "ok": self.ok,
            "latency_ms": round(self.latency_ms, 1),
            "error": self.error,
            "body_preview": self.body_text(),
            "content_type": self.header("Content-Type"),
        }


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Do not chase upstream redirects.

    A gateway should relay the actual 3xx answer to the operator (and a trial
    probe should judge the trial target itself, not whatever a redirect points
    at).  Returning ``None`` makes urllib raise the 3xx as an HTTPError, which
    :func:`request_upstream` records as a normal response.
    """

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_OPENER = urllib.request.build_opener(_NoRedirectHandler)


def request_upstream(
    url: str,
    *,
    method: str = "GET",
    headers: Mapping[str, str] | None = None,
    body: bytes | None = None,
    timeout: float = 10.0,
) -> UpstreamResponse:
    """Perform one HTTP request and always return a structured result."""

    started = time.perf_counter()
    response = UpstreamResponse(url=url)
    request = urllib.request.Request(
        url=url,
        data=body if body else None,
        headers=dict(headers or {}),
        method=method.upper(),
    )
    try:
        with _OPENER.open(request, timeout=timeout) as upstream:
            response.status = int(upstream.status)
            response.headers = [
                (str(key), str(value)) for key, value in upstream.headers.items()
            ]
            response.body = upstream.read()
    except urllib.error.HTTPError as exc:
        # An HTTP error status is still a real answer from the target.
        response.status = int(exc.code)
        try:
            response.headers = [
                (str(key), str(value)) for key, value in exc.headers.items()
            ]
            response.body = exc.read()
        except Exception:
            logger.debug("读取上游错误响应体失败", exc_info=True)
            response.body = b""
    except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
        reason = getattr(exc, "reason", None) or str(exc)
        response.error = str(reason)
    finally:
        response.latency_ms = (time.perf_counter() - started) * 1000.0
    return response


def _requote_path(path: str) -> str:
    """Percent-encode a decoded path so urllib accepts it.

    Flask hands us a decoded path (``%E4%B8%AD`` becomes ``中`` and ``%20``
    becomes a space).  urllib refuses control characters, so quote each
    segment while keeping existing ``/`` boundaries and any stray ``%``.
    """

    if not path:
        return ""
    quoted = urllib.parse.quote(path, safe="/%:@!$&'()*+,;=~-._")
    # A literal '%' that was not part of a valid escape is now '%25'; that is
    # acceptable, while a valid escape stays intact.
    return quoted


def _requote_query(query: str) -> str:
    """Make a raw query string safe for urllib without changing separators."""

    if not query:
        return ""
    return urllib.parse.quote(query, safe="=&%+;:@!$'()*,/~-._[]")


def build_upstream_url(target: str, suffix: str, query_string: str = "") -> str:
    """Append a proxied path/query to a configured target URL.

    ``target`` may itself carry a path prefix and query string, both of which
    are preserved.  ``suffix`` is a decoded path from Flask and is re-quoted;
    ``query_string`` is already percent-encoded and is used as-is.  Request
    headers such as ``Host`` are not propagated, so a redirect from an upstream
    is returned to the caller rather than followed.
    """

    parts = urllib.parse.urlsplit(target)
    path = parts.path or ""
    cleaned_suffix = suffix or ""
    if cleaned_suffix:
        path = path.rstrip("/") + "/" + cleaned_suffix.lstrip("/")
    path = _requote_path(path)
    query = query_string if query_string else parts.query
    query = _requote_query(query)
    return urllib.parse.urlunsplit(
        (parts.scheme, parts.netloc, path, query, "")
    )


def request_headers_for_forwarding(headers: Mapping[str, str]) -> dict[str, str]:
    forwarded: dict[str, str] = {}
    for key, value in headers.items():
        lower = key.lower()
        if lower in HOP_BY_HOP_HEADERS or lower in {
            "host",
            "content-length",
            "accept-encoding",
        }:
            continue
        forwarded[key] = value
    return forwarded


# ----------------------------------------------------------- pooled business path


class _NonReusableResponse(Exception):
    """Internal signal: the connection cannot be returned to the pool."""


def _selector_of(url: str) -> str:
    parts = urllib.parse.urlsplit(url)
    selector = parts.path or "/"
    if parts.query:
        selector = f"{selector}?{parts.query}"
    return selector


def _read_full_response(pc, response) -> tuple[list[tuple[str, str]], bytes]:
    """Read the complete answer so the connection is safe to reuse."""

    headers = [
        (str(key), str(value)) for key, value in response.getheaders()
    ]
    body = response.read()
    # A framed response has been consumed to the end; without a framing
    # header the boundary is the connection close, which the pool must not
    # reuse regardless of how the read ended.
    framed = any(
        key.lower() in ("content-length", "transfer-encoding")
        for key, _ in headers
    )
    if not framed:
        raise _NonReusableResponse()
    return headers, body


def request_business_upstream(
    path: str,
    query_string: str,
    pool: BusinessConnectionPool,
    target_getter: Callable[[], str],
    *,
    method: str = "GET",
    headers: Mapping[str, str] | None = None,
    body: bytes | None = None,
    timeout: float = 20.0,
    socket_timeout: float | None = None,
) -> UpstreamResponse:
    """Forward one business request through the bounded keep-alive pool.

    The full upstream URL is built from the target the request is *granted*
    inside :meth:`BusinessConnectionPool.acquire`, so a request that waited
    for a slot always goes to the latest saved target while a request that
    already held a slot keeps its original target.

    Timeout semantics: ``timeout`` bounds the queue wait for a connection
    slot (measured from enqueue; an expired request returns
    ``pool_slot_timeout`` and never opens a socket).  ``socket_timeout`` is
    the independent per-operation timeout for connect/read/write once a slot
    is held; it defaults to ``timeout`` when omitted.  The two budgets are
    deliberately separate, so a request that waited nearly the whole queue
    budget still gets a full socket timeout against its upstream.

    A transport failure before the first byte is sent may be retried once on
    a fresh connection (idle keep-alive sockets can be stale).  Once any
    request bytes have been sent, the failure is terminal: write requests are
    never replayed.
    """

    started = time.perf_counter()
    response = UpstreamResponse(url="")
    queue_deadline = time.perf_counter() + timeout
    operation_timeout = socket_timeout if socket_timeout is not None else timeout
    header_map = dict(headers or {})
    attempts = 0
    while True:
        attempts += 1
        pc = None
        reusable = False
        try:
            pc, effective_target = pool.acquire(
                target_getter,
                queue_deadline,
                connect_timeout=operation_timeout,
            )
            url = build_upstream_url(effective_target, path, query_string)
            response.url = url
            response.effective_target = effective_target
            response.reused_connection = pc.reused
            pc.reused = False
            selector = _selector_of(url)
            # Independent per-socket operation budget once a slot is held.
            pc.conn.timeout = operation_timeout
            pc.conn.request(
                method.upper(), selector, body=body, headers=header_map
            )
            upstream = pc.conn.getresponse()
            response.status = int(upstream.status)
            try:
                response.headers, response.body = _read_full_response(pc, upstream)
            except (http.client.HTTPException, OSError):
                # The answer was truncated or unframed: drop the connection,
                # but report the upstream failure rather than retrying (the
                # request may already have been processed upstream).
                raise _NonReusableResponse()
            reusable = True
            return response
        except PoolTimeout as exc:
            response.error = "pool_slot_timeout"
            response.error_detail = str(exc)
            return response
        except PoolConnectError as exc:
            response.error = str(exc)
            return response
        except _NonReusableResponse:
            response.error = response.error or "upstream_connection_broken"
            return response
        except (http.client.HTTPException, OSError) as exc:
            already_sent = bool(pc is not None and getattr(pc.conn, "gateway_sent", False))
            if already_sent or attempts >= 2:
                # Never replay a request whose bytes have left the gateway.
                response.error = "upstream_connection_broken"
                response.error_detail = str(exc) or repr(exc)
                return response
            logger.info(
                "业务上游连接在发送前失效（%s），丢弃并换新连接重试一次",
                exc,
            )
            pool.record_stale_retry()
            continue
        finally:
            if pc is not None:
                pool.release(pc, reusable=reusable)
            response.latency_ms = (time.perf_counter() - started) * 1000
