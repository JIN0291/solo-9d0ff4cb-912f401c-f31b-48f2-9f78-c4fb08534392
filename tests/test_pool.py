"""Tests for the bounded keep-alive business connection pool.

These exercise the real Flask app over a real threaded HTTP server (no mocks
on the forwarding path) and assert the operator-facing guarantees:

* repeated business requests reuse one upstream TCP connection;
* the configured ceiling counts connecting + in-use + idle connections;
* a target switch while full evicts an idle old-origin connection;
* a request queued longer than FORWARD_TIMEOUT_SECONDS gets 503 and never
  opens an upstream socket;
* an upstream disconnect on a write drops the connection, frees the slot and
  is never replayed;
* a stale idle connection fails over once before the request is sent.
"""

from __future__ import annotations

import json
import socket
import threading
import time
import urllib.error
import urllib.request
from contextlib import closing

import pytest
from werkzeug.serving import make_server

from gateway.app import create_app
from tests.helpers import MockServer


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest.fixture()
def upstreams():
    normal = MockServer("normal").__enter__()
    alt = MockServer("alt").__enter__()
    slow = MockServer("slow", delay=1.5).__enter__()
    drop = MockServer("drop", drop_writes=True).__enter__()
    # 1.2 s < FORWARD_TIMEOUT_SECONDS (2 s): slots free before the waiter's
    # deadline, but after the target switch below.
    gate = MockServer("gate", delay=1.2).__enter__()
    try:
        yield {
            "normal": normal,
            "alt": alt,
            "slow": slow,
            "drop": drop,
            "gate": gate,
        }
    finally:
        for server in (normal, alt, slow, drop, gate):
            server.__exit__(None, None, None)


@pytest.fixture()
def live_app(tmp_path, upstreams):
    app = create_app(
        {
            "TESTING": True,
            "DATABASE_PATH": str(tmp_path / "pool-gateway.db"),
            "DEFAULT_MANAGEMENT_TARGET": upstreams["normal"].url,
            "DEFAULT_BUSINESS_TARGET": upstreams["normal"].url,
            "FORWARD_TIMEOUT_SECONDS": 2.0,
            "BUSINESS_QUEUE_TIMEOUT_SECONDS": 2.0,
            "BUSINESS_SOCKET_TIMEOUT_SECONDS": 8.0,
            "BUSINESS_CONNECTION_LIMIT": 2,
            "ENFORCE_SINGLE_INSTANCE": False,
        }
    )
    port = free_port()
    server = make_server("127.0.0.1", port, app, threaded=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{port}", app
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        app.extensions["business_pool"].close()


def get_json(base: str, path: str = "/app/ping", timeout: float = 8.0):
    with closing(
        urllib.request.urlopen(base + path, timeout=timeout)
    ) as response:
        return response.status, dict(response.headers), response.read()


def set_business(base: str, target: str):
    request = urllib.request.Request(
        base + "/api/config/business",
        data=json.dumps({"target": target}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with closing(urllib.request.urlopen(request, timeout=5)) as response:
        assert response.status == 200


# ------------------------------------------------------------------ reuse


def test_business_requests_reuse_one_connection(live_app, upstreams):
    base, app = live_app
    seen = []
    for _ in range(5):
        status, headers, body = get_json(base)
        assert status == 200
        seen.append(json.loads(body)["conn_id"])
    assert set(seen) == {seen[0]}  # one TCP connection for all five requests
    stats = app.extensions["business_pool"].stats()
    assert stats["reuses"] == 4
    assert stats["connects"] == 1
    assert stats["idle"] == 1
    assert headers["X-Gateway-Connection-Reused"] == "1"


def test_different_targets_use_separate_connections(live_app, upstreams):
    base, _ = live_app
    _, _, body_a = get_json(base)
    set_business(base, upstreams["alt"].url)
    _, _, body_b = get_json(base)
    assert json.loads(body_a)["mock"] == "normal"
    assert json.loads(body_b)["mock"] == "alt"
    # Switching back reuses the still-idle connection of the first origin.
    set_business(base, upstreams["normal"].url)
    _, headers, body_c = get_json(base)
    assert json.loads(body_c)["conn_id"] == json.loads(body_a)["conn_id"]
    assert headers["X-Gateway-Connection-Reused"] == "1"


# ------------------------------------------------------------- concurrency


def test_connection_ceiling_counters_include_in_flight(live_app, upstreams):
    base, app = live_app
    set_business(base, upstreams["slow"].url)
    results: list[object] = []

    def worker():
        try:
            results.append(get_json(base, timeout=6.0))
        except Exception as exc:  # noqa: BLE001 - recorded for assertions
            results.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for thread in threads:
        thread.start()
    time.sleep(0.5)
    stats = app.extensions["business_pool"].stats()
    assert stats["total"] == 2  # the hard ceiling, even while requests wait
    assert stats["in_use"] == 2
    assert stats["waiting"] == 2
    for thread in threads:
        thread.join(timeout=8)
    assert len(results) == 4
    assert all(not isinstance(item, Exception) for item in results)
    conn_ids = {json.loads(item[2])["conn_id"] for item in results}
    assert conn_ids == set() or len(conn_ids) <= 2


def test_full_pool_evicts_idle_old_origin_for_new_target(live_app, upstreams):
    base, app = live_app
    # Two concurrent slow requests against the normal origin hold both slots.
    set_business(base, upstreams["slow"].url)
    holders: list[threading.Thread] = []

    def holder():
        get_json(base, timeout=6.0)

    for _ in range(2):
        thread = threading.Thread(target=holder)
        thread.start()
        holders.append(thread)
    time.sleep(0.4)
    assert app.extensions["business_pool"].stats()["in_use"] == 2
    for thread in holders:
        thread.join(timeout=6)
    # Both connections are now idle: the ceiling is fully occupied.
    stats = app.extensions["business_pool"].stats()
    assert stats["total"] == 2 and stats["idle"] == 2

    set_business(base, upstreams["alt"].url)
    _, headers, body = get_json(base)
    payload = json.loads(body)
    assert payload["mock"] == "alt"
    stats = app.extensions["business_pool"].stats()
    assert stats["evictions"] >= 1
    assert stats["total"] == 2
    from gateway.pool import origin_key

    assert origin_key(upstreams["alt"].url) in stats["idle_by_origin"]
    assert headers["X-Gateway-Target"] == upstreams["alt"].url


def test_queued_request_routes_to_newly_saved_target(live_app, upstreams):
    base, app = live_app
    set_business(base, upstreams["gate"].url)  # 3.5 s responses hold both slots

    def worker():
        return get_json(base, timeout=8.0)

    holders = [threading.Thread(target=worker) for _ in range(2)]
    for thread in holders:
        thread.start()
    time.sleep(0.4)  # both slots now held against the gated origin

    queued = {}

    def waiter():
        queued["started"] = time.monotonic()
        try:
            queued["result"] = get_json(base, timeout=8.0)
        except Exception as exc:  # noqa: BLE001
            queued["result"] = exc

    waiter_thread = threading.Thread(target=waiter)
    waiter_thread.start()
    time.sleep(0.3)
    assert app.extensions["business_pool"].stats()["waiting"] >= 1
    # While the request is still queued, save a fast target.  When the gate
    # requests finish (~1 s, well inside FORWARD_TIMEOUT_SECONDS=2 s) their
    # connections become idle for the old origin and the waiter evicts one to
    # dial the new target.
    set_business(base, upstreams["alt"].url)
    waiter_thread.join(timeout=8)
    result = queued["result"]
    assert not isinstance(result, Exception), result
    _, headers, body = result
    assert json.loads(body)["mock"] == "alt"
    assert headers["X-Gateway-Target"] == upstreams["alt"].url
    for thread in holders:
        thread.join(timeout=12)


# ------------------------------------------------------------- 503 timeout


def test_queued_request_gets_503_and_never_hits_upstream(live_app, upstreams):
    """A request queued past FORWARD_TIMEOUT_SECONDS gets 503 and never dials.

    The two slots are held at the pool layer (the same state a real in-flight
    request produces) so they cannot be released early by the holders' own
    socket timeout.  The queued request must therefore exhaust its full
    FORWARD_TIMEOUT_SECONDS queue budget and fail without ever dialing.
    """

    import time as _time

    base, app = live_app
    pool = app.extensions["business_pool"]
    target = upstreams["alt"].url
    set_business(base, target)

    # Occupy both slots directly, mirroring two in-flight connections.
    held = []
    for _ in range(pool.limit):
        pc, _granted = pool.acquire(
            lambda: target, _time.monotonic() + 5.0, connect_timeout=2.0
        )
        held.append(pc)
    try:
        mid = pool.stats()
        assert mid["total"] == 2 and mid["in_use"] == 2
        gate_before = mid["connects"]

        started = _time.monotonic()
        with pytest.raises(urllib.error.HTTPError) as exc_info:
            get_json(base, timeout=8.0)
        elapsed = _time.monotonic() - started
        error = exc_info.value
        assert error.code == 503
        payload = json.loads(error.read())
        assert payload["error"] == "upstream_slot_timeout"
        # FORWARD_TIMEOUT_SECONDS is 2 s; allow scheduling slack.
        assert 1.8 <= elapsed < 3.2
        # The expired request never opened an upstream connection.
        assert pool.stats()["connects"] == gate_before
        assert pool.stats()["total"] == 2
        # Both slots remain in use (none returned to the idle list early).
        assert pool.stats()["idle"] == 0
        assert pool.stats()["in_use"] == 2
    finally:
        for pc in held:
            pool.release(pc, reusable=True)


# ------------------------------------------------- write disconnect handling


def test_write_disconnect_drops_connection_without_replay(live_app, upstreams):
    base, app = live_app
    set_business(base, upstreams["drop"].url)
    request = urllib.request.Request(
        base + "/app/orders",
        data=b'{"order":1}',
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with pytest.raises(urllib.error.HTTPError) as exc_info:
        urllib.request.urlopen(request, timeout=5)
    assert exc_info.value.code == 502
    payload = json.loads(exc_info.value.read())
    assert payload["error"] == "upstream_unreachable"

    # The broken connection was discarded and its slot released.
    stats = app.extensions["business_pool"].stats()
    assert stats["total"] == 0
    assert stats["idle"] == 0

    # Upstream-side proof: the write arrived exactly once and was never replayed.
    _, _, writes_body = get_json(base, "/app/__writes")
    assert json.loads(writes_body)["dropped_writes"] == 1

    # A later GET (drop mode only kills writes) succeeds, proving the pool is
    # still usable.  The /__writes GET above already replaced the broken
    # connection with a healthy one, so this request may reuse it.
    status, headers, _body = get_json(base)
    assert status == 200
    assert headers["X-Gateway-Target"] == upstreams["drop"].url


def test_pre_send_failure_retries_once_post_send_never():
    """Retry policy: one fresh dial before first send, none after bytes sent."""

    import http.client

    from gateway.forwarding import request_business_upstream
    from gateway.pool import (
        BusinessConnectionPool,
        PooledConnection,
        _TrackedHTTPConnection,
    )

    normal = MockServer("normal").__enter__()
    pool = BusinessConnectionPool(limit=2)
    try:
        # Prime one healthy idle connection so both scenarios start from reuse.
        primed = request_business_upstream(
            "/ping", "", pool, lambda: normal.url, timeout=3.0
        )
        assert primed.error is None and primed.reused_connection is False

        class BrokenRequest(_TrackedHTTPConnection):
            def request(self, method, url, body=None, headers=None, *, encode_chunked=False):
                raise ConnectionResetError("simulated pre-send failure")

        broken_target = f"http://127.0.0.1:{free_port()}"
        broken = PooledConnection(
            conn=BrokenRequest("127.0.0.1", normal.httpd.server_address[1]),
            origin=broken_target,
            reused=True,
        )
        pool._idle[broken_target] = [broken]
        pool._idle_count += 1
        pool._total += 1

        # Target getter first points at the broken origin, then at the healthy
        # one: the retry must re-evaluate the saved target like a real switch.
        sequence = iter([broken_target, normal.url])

        def switching_target():
            return next(sequence)

        retried = request_business_upstream(
            "/ping", "", pool, switching_target, timeout=3.0
        )
        assert retried.error is None, retried.error
        assert retried.reused_connection is True
        assert pool.stats()["stale_retries"] == 1
        assert retried.effective_target == normal.url

        # Now a connection whose failure happens *after* the first send: the
        # write request must surface the error and never be replayed.
        class SendFails(_TrackedHTTPConnection):
            def send(self, data):  # type: ignore[override]
                super().send(data)  # marks gateway_sent = True
                raise ConnectionResetError("simulated mid-write failure")

        writer = PooledConnection(
            conn=SendFails("127.0.0.1", normal.httpd.server_address[1]),
            origin=normal.url,
            reused=True,
        )
        pool._idle[normal.url] = [writer]

        before = pool.stats()["connects"]
        posted = request_business_upstream(
            "/orders",
            "",
            pool,
            lambda: normal.url,
            method="POST",
            headers={"Content-Type": "application/json"},
            body=b'{"order":1}',
            timeout=3.0,
        )
        assert posted.error == "upstream_connection_broken"
        assert pool.stats()["stale_retries"] == 1  # no new retry counted
        assert pool.stats()["connects"] == before  # no replay dial
        # The broken write connection was discarded and its slot released.
        assert pool.stats()["total"] == before - 1
        _ = http.client
    finally:
        normal.__exit__(None, None, None)
        pool.close()


# ------------------------------------------------------------- panel/status


def test_status_reports_pool_metrics(live_app):
    base, _ = live_app
    get_json(base)
    with closing(urllib.request.urlopen(base + "/api/status", timeout=5)) as resp:
        payload = json.loads(resp.read())
    pool = payload["business_pool"]
    assert pool["limit"] == 2
    assert pool["total"] == 1
    assert pool["idle"] == 1
    assert pool["connects"] == 1
    assert payload["limits"]["business_connection_limit"] == 2
    assert payload["limits"]["business_queue_timeout_seconds"] == 2.0
    assert payload["limits"]["business_socket_timeout_seconds"] == 8.0
