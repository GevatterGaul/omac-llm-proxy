"""A stand-in for an OpenAI-compatible upstream, for the sidecar tests.

Every request is recorded in the server's state (``STATE`` unless ``serve`` was
given one), under ``state.requests`` (method, path, query, headers, body) so a
test can check what actually left the sidecar. One state per server lets a test
tell two upstreams apart. Routes:

  ``/echo``              JSON echo of method, path, query, Authorization,
                         User-Agent, body (lossy UTF-8) and the body's
                         ``len`` and ``sha256`` (exact)
  ``/error``             404 with an OpenAI-shaped JSON error body
  ``/redirect?to=<url>`` 302 to the given URL
  ``/broken``            announces 100 bytes, sends 5, closes
  ``/chunked``           chunked plain text, the chunk-size line written in a
                         separate ``send()`` from the payload
  ``/interim-100``       ``100 Continue``, a pause, then the real 200 answer,
                         in two separate sends
  ``/bad-header-name``   a 200 whose header name contains a space
  ``/big-header``        a 200 with a 2 KiB ``X-Big`` header value (the size a
                         real CORS / CSP / Set-Cookie header reaches)
  ``/huge-header``       a 200 with a 9 KiB ``X-Big`` value, over the cap
  ``/slow-sse``          two SSE events one second apart
  ``/partial-sse``       one SSE event, split by a 1.5 s pause mid-event
  ``/quiet-sse``         one SSE event, then silence until the client leaves
  ``POST /chat/completions``
                         JSON for ``stream: false``, three SSE deltas plus
                         ``data: [DONE]`` for ``stream: true``
  anything else          ``200 {"reached": "<path>"}``
"""

from __future__ import annotations

import gzip
import hashlib
import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit


class State:
    def __init__(self):
        self.lock = threading.Lock()
        self.requests: list[dict] = []
        self.quiet_disconnected = threading.Event()


#: The default state: every server without its own records here, which is what
#: single-upstream tests read through ``fake_openai.STATE``.
STATE = State()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    @property
    def state(self) -> State:
        return getattr(self.server, "state", STATE)

    # ---- framing helpers ----------------------------------------------
    def _send(self, code, body, ctype="application/json", headers=()):
        raw = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(raw)))
        for key, value in headers:
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(raw)

    def _chunk_head(self, size):
        """The chunk-size line, in a send() of its own (split frame bytes)."""
        self.wfile.write(b"%x\r\n" % size)
        self.wfile.flush()
        time.sleep(0.05)

    def _chunk_body(self, data):
        self.wfile.write(data + b"\r\n")
        self.wfile.flush()

    def _chunk(self, data):
        self._chunk_head(len(data))
        self._chunk_body(data)

    def _chunk_end(self):
        self.wfile.write(b"0\r\n\r\n")
        self.wfile.flush()

    def _sse_head(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        self.wfile.flush()

    # ---- routes --------------------------------------------------------
    def _route(self):
        parts = urlsplit(self.path)
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        body = self.rfile.read(length) if length else b""
        with self.state.lock:
            self.state.requests.append(
                {
                    "method": self.command,
                    "path": parts.path,
                    "query": parts.query,
                    "headers": {k.lower(): v for k, v in self.headers.items()},
                    "body": body,
                }
            )

        if parts.path == "/echo":
            return self._send(
                200,
                {
                    "method": self.command,
                    "path": parts.path,
                    "query": parts.query,
                    "authorization": self.headers.get("Authorization"),
                    "user_agent": self.headers.get("User-Agent"),
                    "body": body.decode("utf-8", "replace"),
                    # Exact size and digest: a lossy decode on both sides would
                    # hide corruption in a binary body.
                    "len": len(body),
                    "sha256": hashlib.sha256(body).hexdigest(),
                },
            )
        if parts.path == "/error":
            return self._send(404, {"error": {"message": "no such model"}})
        if parts.path == "/interim-100":
            # An interim response, then the real one, in two separate sends.
            self.wfile.write(b"HTTP/1.1 100 Continue\r\n\r\n")
            self.wfile.flush()
            time.sleep(0.05)
            return self._send(200, {"after": "100", "len": len(body)})
        if parts.path == "/big-header":
            return self._send(
                200, {"big": True}, headers=[("X-Big", "a" * 2048)]
            )
        if parts.path == "/huge-header":
            return self._send(
                200, {"big": True}, headers=[("X-Big", "a" * 9000)]
            )
        if parts.path == "/bad-header-name":
            self.wfile.write(
                b"HTTP/1.1 200 OK\r\n"
                b"Bad Header: x\r\n"
                b"Content-Length: 2\r\n"
                b"\r\n"
                b"hi"
            )
            self.wfile.flush()
            self.close_connection = True
            return None
        if parts.path == "/redirect":
            target = parse_qs(parts.query).get("to", [""])[0]
            return self._send(302, b"", headers=[("Location", target)])
        if parts.path == "/broken-sse":
            self._sse_head()
            self._chunk(b"data: partial\n\n")
            self.close_connection = True
            return None
        if parts.path == "/compressed-sse":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            self._chunk(gzip.compress(b"data: hello\r\n\r\n"))
            self._chunk_end()
            return None
        if parts.path == "/broken":
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", "100")
            self.end_headers()
            self.wfile.write(b"short")
            self.wfile.flush()
            self.close_connection = True
            return None
        if parts.path == "/chunked":
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            self.wfile.flush()
            for piece in (b"abc", b"def"):
                self._chunk(piece)
                time.sleep(0.05)
            self._chunk_end()
            return None
        if parts.path == "/slow-sse":
            self._sse_head()
            self._chunk(b"data: one\n\n")
            time.sleep(1.0)
            self._chunk(b"data: two\n\n")
            self._chunk_end()
            return None
        if parts.path == "/partial-sse":
            self._sse_head()
            self._chunk(b"data: par")
            time.sleep(1.5)
            self._chunk(b"tial\n\n")
            self._chunk_end()
            return None
        if parts.path in ("/quiet-sse", "/stalled-event"):
            self._sse_head()
            self._chunk(b"data: hello\n\n" if parts.path == "/quiet-sse" else b"data: mid")
            self.connection.settimeout(0.2)
            while True:
                try:
                    if self.connection.recv(1, socket.MSG_PEEK) == b"":
                        break  # the sidecar closed the upstream connection
                except socket.timeout:
                    continue
                except OSError:
                    break
            self.state.quiet_disconnected.set()
            self.close_connection = True
            return None
        if parts.path == "/chat/completions":
            try:
                request = json.loads(body or b"{}")
            except ValueError:
                request = {}
            if request.get("stream"):
                self._sse_head()
                for text in ("Hel", "lo", "!"):
                    event = (
                        b"data: "
                        + json.dumps({"choices": [{"delta": {"content": text}}]}).encode()
                        + b"\n\n"
                    )
                    self._chunk(event)
                self._chunk(b"data: [DONE]\n\n")
                self._chunk_end()
                return None
            return self._send(
                200,
                {
                    "id": "chatcmpl-test",
                    "object": "chat.completion",
                    "choices": [
                        {"message": {"role": "assistant", "content": "hi"}}
                    ],
                },
            )
        return self._send(200, {"reached": parts.path})

    do_GET = _route
    do_POST = _route
    do_PUT = _route
    do_DELETE = _route
    do_PATCH = _route
    do_OPTIONS = _route

    def do_HEAD(self):
        with self.state.lock:
            self.state.requests.append(
                {
                    "method": self.command,
                    "path": urlsplit(self.path).path,
                    "query": urlsplit(self.path).query,
                    "headers": {k.lower(): v for k, v in self.headers.items()},
                    "body": b"",
                }
            )
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", "12")
        self.end_headers()


def serve(host: str = "127.0.0.1", port: int = 0,
          state: State | None = None) -> ThreadingHTTPServer:
    """Serve the fake on host:port. Each server records into its own ``state``,
    so a test with two upstreams can attribute every request."""
    srv = ThreadingHTTPServer((host, port), Handler)
    srv.state = state if state is not None else STATE
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv
