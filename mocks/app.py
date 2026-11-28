"""Tiny preset upstream used by docker compose and the self-tests.

Role is chosen by container hostname (mock-normal / mock-slow /
mock-unreachable / mock-drop) or by the MOCK_MODE environment variable.

Every accepted TCP connection gets a process-wide serial number, echoed back
as ``conn_id`` and the ``X-Mock-Connection`` response header.  Repeated
requests sharing one ``conn_id`` prove the gateway reused a keep-alive
connection.
"""

from __future__ import annotations

import itertools
import json
import os
import socket
import sys
import threading
import time
from http import server

MODE = os.environ.get("MOCK_MODE") or socket.gethostname().split(".")[0]

_conn_counter = itertools.count(1)
_conn_ids: dict[int, int] = {}
_conn_map_lock = threading.Lock()
# Writes accepted right before the connection is torn down (mock-drop mode).
# Exposed via GET /__writes so a test can prove the gateway never replays.
_dropped_writes = 0
_dropped_writes_lock = threading.Lock()


class CountingHTTPServer(server.ThreadingHTTPServer):
    daemon_threads = True

    def get_request(self):
        sock, addr = self.socket.accept()
        with _conn_map_lock:
            _conn_ids[sock.fileno()] = next(_conn_counter)
        return sock, addr

    def close_request(self, request):
        with _conn_map_lock:
            _conn_ids.pop(request.fileno(), None)
        super().close_request(request)


class Handler(server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    @property
    def conn_id(self) -> int:
        with _conn_map_lock:
            return _conn_ids.get(self.connection.fileno(), -1)

    def _respond(
        self, status: int, payload: bytes, content_type: str, *, close: bool = False
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("X-Mock-Mode", MODE)
        self.send_header("X-Mock-Connection", str(self.conn_id))
        if close:
            self.send_header("Connection", "close")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(payload)
        if close:
            self.close_connection = True

    def _handle(self) -> None:
        body = b""
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            body = self.rfile.read(length)
        if MODE == "mock-unreachable":
            # Name resolves, nothing listens on that port (compose maps this
            # service to a different port; this branch is a defensive fallback).
            self._respond(502, b'{"mock":"unreachable"}', "application/json")
            return
        if MODE == "mock-slow":
            time.sleep(float(os.environ.get("MOCK_SLOW_SECONDS", "5")))
        if MODE == "mock-drop":
            if self.command in ("POST", "PUT", "PATCH", "DELETE"):
                # Simulate an upstream that dies while receiving/handling a
                # write: answer nothing and tear the TCP connection down.
                # Count it first so a GET /__writes can prove the gateway did
                # not replay the request after the disconnect.
                with _dropped_writes_lock:
                    globals()["_dropped_writes"] += 1
                self.close_connection = True
                try:
                    self.wfile.flush()
                    self.connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                self.connection.close()
                return
            if self.path.split("?", 1)[0] == "/__writes":
                with _dropped_writes_lock:
                    count = _dropped_writes
                payload = json.dumps(
                    {"mock": MODE, "dropped_writes": count}
                ).encode()
                self._respond(200, payload, "application/json")
                return
        payload = json.dumps(
            {
                "mock": MODE,
                "method": self.command,
                "path": self.path,
                "body": body.decode("utf-8", errors="replace"),
                "conn_id": self.conn_id,
                "ts": time.time(),
            },
            ensure_ascii=False,
        ).encode()
        self._respond(200, payload, "application/json")

    do_GET = _handle
    do_POST = _handle
    do_PUT = _handle
    do_PATCH = _handle
    do_DELETE = _handle
    do_HEAD = _handle

    def log_message(self, fmt, *args):  # quieter compose logs
        sys.stderr.write(f"{MODE}[conn={self.conn_id}] - {fmt % args}\n")


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    CountingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
