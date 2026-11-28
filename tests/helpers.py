"""A stdlib-only upstream server for the self-tests."""

from __future__ import annotations

import itertools
import json
import socket
import threading
import time
from http import server
from typing import Self

_conn_counter = itertools.count(1)
_conn_ids: dict[int, int] = {}
_conn_map_lock = threading.Lock()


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


class _Handler(server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    mode = "normal"
    delay = 0.0
    drop_writes = False
    dropped_write_count = 0
    _drop_lock = threading.Lock()

    @property
    def conn_id(self) -> int:
        with _conn_map_lock:
            return _conn_ids.get(self.connection.fileno(), -1)

    def _respond(self, status: int, payload: bytes, *, close: bool = False):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("X-Mock", self.mode)
        self.send_header("X-Mock-Connection", str(self.conn_id))
        if close:
            self.send_header("Connection", "close")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(payload)
        if close:
            self.close_connection = True

    def _handle(self):
        body = b""
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            body = self.rfile.read(length)
        if self.drop_writes:
            if self.command in ("POST", "PUT", "PATCH", "DELETE"):
                with self._drop_lock:
                    type(self).dropped_write_count += 1
                self.close_connection = True
                try:
                    self.wfile.flush()
                    self.connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                self.connection.close()
                return
            if self.path.split("?", 1)[0] == "/__writes":
                with self._drop_lock:
                    count = type(self).dropped_write_count
                payload = json.dumps(
                    {"mock": self.mode, "dropped_writes": count}
                ).encode()
                self._respond(200, payload)
                return
        if self.mode == "fail":
            self._respond(500, b'{"mock":"fail"}')
            return
        if self.delay:
            time.sleep(self.delay)
        payload = json.dumps(
            {
                "mock": self.mode,
                "method": self.command,
                "path": self.path,
                "conn_id": self.conn_id,
                "body": body.decode("utf-8", errors="replace"),
            }
        ).encode()
        self._respond(200, payload)

    do_GET = _handle
    do_POST = _handle
    do_PUT = _handle
    do_PATCH = _handle
    do_DELETE = _handle
    do_HEAD = _handle

    def log_message(self, *args):
        pass

    def log_error(self, *args):
        # Broken-pipe style noise from the deliberate drop_writes mode.
        if self.drop_writes:
            return
        super().log_error(*args)


class MockServer:
    def __init__(
        self,
        mode: str = "normal",
        delay: float = 0.0,
        *,
        drop_writes: bool = False,
    ) -> None:
        handler = type(
            f"Handler_{mode}_{id(self)}",
            (_Handler,),
            {"mode": mode, "delay": delay, "drop_writes": drop_writes},
        )
        self.httpd = CountingHTTPServer(("127.0.0.1", 0), handler)
        self.thread = threading.Thread(
            target=self.httpd.serve_forever, daemon=True
        )

    @property
    def url(self) -> str:
        host, port = self.httpd.server_address[:2]
        return f"http://{host}:{port}"

    def __enter__(self) -> Self:
        self.thread.start()
        return self

    def __exit__(self, *exc_info) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=5)
