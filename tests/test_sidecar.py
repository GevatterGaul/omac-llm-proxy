"""Tests for the omac-llm-proxy omac sidecar.

Run from the skill directory (Python 3 standard library only):

    python3 -m unittest discover -s tests -v

Runs the Go sidecar against loopback providers with dummy credentials.
"""

from __future__ import annotations

import functools
import gzip
import hashlib
import http.client
import json
import os
import select
import socket
import struct
import subprocess
import sys
import time
import unittest
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
SKILL = os.path.dirname(HERE)
SCRIPTS = os.path.join(SKILL, "scripts")
SIDECAR = os.path.join(SCRIPTS, "omac-llm-proxy")

sys.path.insert(0, HERE)

import fake_openai  # noqa: E402

TOKEN = "tok_test_123456"

# Two loopback addresses, so that listeners can share one TCP port. That is
# what a sandbox with Landlock net rules needs: omac's kernel-enforced mode
# permits TCP bind/connect only on a fixed port list, and then the only way to
# run a sidecar and a fake upstream side by side is one port on separate
# loopback addresses (Landlock filters by port, not by address). On an
# unrestricted host none of this applies: every listener gets its own
# ephemeral port.
LOOPBACK_ALIASES = ("127.0.0.1", "127.0.0.2", "127.0.0.3", "127.0.0.4")
SANDBOX_PORT_PROBES = range(3000, 3020)


def _bindable(host: str, port: int) -> bool:
    with socket.socket() as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind((host, port))
        except OSError:
            return False
        return True


def free_endpoints(count: int = 2):
    """Return ``count`` (host, port) pairs that are free to listen on.

    The first pair is meant for the sidecar, later ones for fake upstreams.
    """
    if all(_bindable("127.0.0.1", 0) for _ in range(count)):
        ports = []
        while len(ports) < count:
            with socket.socket() as s:
                s.bind(("127.0.0.1", 0))
                port = s.getsockname()[1]
            if port not in ports:
                ports.append(port)
        return [("127.0.0.1", port) for port in ports]
    for port in SANDBOX_PORT_PROBES:
        if all(_bindable(host, port) for host in LOOPBACK_ALIASES[:count]):
            return [(LOOPBACK_ALIASES[i], port) for i in range(count)]
    raise RuntimeError("no usable loopback TCP port for the tests")


@functools.lru_cache
def build_sidecar() -> None:
    subprocess.run(["go", "build", "-o", SIDECAR, "."], cwd=SKILL, check=True)


def clean_env(**overrides) -> dict:
    """The parent environment minus every LLM_/SIDECAR_ var, plus overrides.

    The sidecar reads only LLM_ROUTE_<n>_* and the two tuning vars, so a stray
    LLM_* value in the developer's shell must not leak into a test.
    """
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("LLM_", "SIDECAR_"))
    }
    env.update(overrides)
    return env


def slot(n, name: str, base_url: str, token: str) -> dict:
    """The three env vars that make up route slot ``n`` (1..4; a string such as
    "02" builds the non-canonical name a padded config would produce)."""
    return {
        f"LLM_ROUTE_{n}_NAME": name,
        f"LLM_ROUTE_{n}_BASE_URL": base_url,
        f"LLM_ROUTE_{n}_TOKEN": token,
    }


def read_until(stream, needle: bytes, timeout: float = 10.0) -> bytes:
    """Read a pipe until ``needle`` appeared (or the timeout); return all of it."""
    buf = b""
    deadline = time.time() + timeout
    while needle not in buf and time.time() < deadline:
        ready, _, _ = select.select([stream], [], [], 0.1)
        if not ready:
            continue
        chunk = os.read(stream.fileno(), 4096)
        if not chunk:
            break
        buf += chunk
    return buf


def wait_up(host: str, port: int, timeout: float = 10.0) -> None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            url = f"http://{host}:{port}/status"
            with urllib.request.urlopen(url, timeout=1) as resp:
                if resp.status == 200:
                    return
        except OSError as exc:  # not listening yet
            last = exc
            time.sleep(0.05)
    raise RuntimeError(f"sidecar did not come up: {last}")


class Base(unittest.TestCase):
    timeout_ms = "5000"
    token = TOKEN
    #: Name of the route every proxied request in this harness goes through.
    route = "test"

    @classmethod
    def setUpClass(cls):
        build_sidecar()
        own, up = free_endpoints(2)
        cls.host, cls.port = own
        cls.up_host, cls.up_port = up
        cls.upstream = fake_openai.serve(cls.up_host, cls.up_port)
        cls.base_url = f"http://{cls.up_host}:{cls.up_port}"
        env = clean_env(
            SIDECAR_PORT=str(cls.port),
            LLM_TIMEOUT_MS=cls.timeout_ms,
            **slot(1, cls.route, cls.base_url, cls.token),
        )
        cls.proc = subprocess.Popen([SIDECAR], env=env, stderr=subprocess.DEVNULL)
        try:
            wait_up(cls.host, cls.port)
        except Exception:
            cls.proc.kill()
            cls.proc.wait(timeout=5)
            cls.upstream.shutdown()
            raise

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        cls.proc.wait(timeout=5)
        if cls.proc.stderr:
            cls.proc.stderr.close()
        cls.upstream.shutdown()
        cls.upstream.server_close()

    def setUp(self):
        with fake_openai.STATE.lock:
            fake_openai.STATE.requests.clear()
        fake_openai.STATE.quiet_disconnected.clear()

    def proxied(self, path: str) -> str:
        """The client-visible path for a request through route ``self.route``."""
        return f"/{self.route}{path}"

    def request(self, method, path, body=None, headers=None, timeout=10):
        """Request a proxied path: ``path`` is the upstream path, not the target."""
        return self.raw_request(method, self.proxied(path), body, headers, timeout)

    def raw_request(self, method, target, body=None, headers=None, timeout=10):
        conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
        conn.request(method, target, body=body, headers=headers or {})
        return conn, conn.getresponse()

    def get_json(self, method, path, body=None, headers=None):
        conn, resp = self.request(method, path, body, headers)
        try:
            return resp.status, json.loads(resp.read() or b"null")
        finally:
            conn.close()

    def upstream_requests(self):
        with fake_openai.STATE.lock:
            return list(fake_openai.STATE.requests)

    def upstream_paths(self):
        return [r["path"] for r in self.upstream_requests()]

    def raw_exchange(self, data: bytes) -> bytes:
        with socket.create_connection((self.host, self.port), timeout=10) as sock:
            sock.sendall(data.replace(b"\r\n", b"\r\nConnection: close\r\n", 1))
            return sock.makefile("rb").read()

    def raw_status(self, target: bytes, method: bytes = b"GET", headers=None) -> int:
        if headers is None:
            headers = [b"Host: x"]
        request = (
            method + b" " + target + b" HTTP/1.1\r\n"
            + b"\r\n".join(headers) + b"\r\n\r\n"
        )
        return int(self.raw_exchange(request).split(b"\r\n", 1)[0].split()[1])

    def assert_refused(self, path, code, method="GET"):
        conn, resp = self.request(method, path)
        body = resp.read()
        conn.close()
        self.assertEqual(resp.status, code, f"{path}: {body!r}")
        self.assertEqual(self.upstream_paths(), [], f"{path} reached upstream")


class LocalRoutesTest(Base):
    def test_status_reports_skill_and_routes(self):
        conn, resp = self.raw_request("GET", "/status")
        data = json.loads(resp.read())
        conn.close()
        self.assertEqual(resp.status, 200)
        self.assertTrue(data["ok"])
        self.assertEqual(data["skill"], "omac-llm-proxy")
        self.assertEqual(
            data["routes"],
            [{"name": self.route, "base_url": self.base_url, "token_present": True}],
        )

    def test_whoami_shows_fingerprint_not_token(self):
        conn, resp = self.raw_request("GET", "/whoami")
        raw = resp.read()
        conn.close()
        self.assertEqual(resp.status, 200)
        digest = hashlib.sha256(TOKEN.encode()).hexdigest()[:12]
        self.assertEqual(
            json.loads(raw),
            {"routes": [{"name": self.route, "token": f"sha256:{digest}"}]},
        )
        self.assertNotIn(TOKEN.encode(), raw)

    def test_a_failed_local_write_never_falls_through_to_the_upstream(self):
        # A local route whose answer cannot be written must end the request.
        # SO_LINGER 0 makes close() send an RST; the request bytes that were
        # sent before it stay readable, so the sidecar reads /status fine and
        # only its response write fails. It must not then proxy /status to the
        # provider.
        request = b"GET /status HTTP/1.1\r\nHost: x\r\n\r\n"
        with socket.create_connection((self.host, self.port), timeout=10) as sock:
            sock.sendall(request)
            sock.setsockopt(
                socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
            )
        time.sleep(0.2)  # let the server finish the request
        self.assertEqual(
            self.upstream_paths(), [], "a local route was forwarded upstream"
        )


class ForwardingTest(Base):
    def test_fragmented_request_headers_and_body(self):
        head = (b"POST /test/echo HTTP/1.1\r\nHost: x\r\n"
                b"Content-Length: 5\r\nConnection: close\r\n\r\n")
        for split in range(1, len(head)):
            with self.subTest(split=split), socket.create_connection(
                    (self.host, self.port), timeout=2) as sock:
                sock.sendall(head[:split])
                time.sleep(0.01)
                sock.sendall(head[split:] + b"hello")
                with http.client.HTTPResponse(sock) as response:
                    response.begin()
                    self.assertEqual(response.status, 200)
                    self.assertEqual(json.loads(response.read())["body"], "hello")


    def test_json_keeps_method_path_query_body_and_adds_bearer(self):
        status, data = self.get_json(
            "POST",
            "/echo?a=1&b=two",
            body=b'{"model":"m"}',
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(status, 200)
        self.assertEqual(data["method"], "POST")
        self.assertEqual(data["path"], "/echo")
        self.assertEqual(data["query"], "a=1&b=two")
        self.assertEqual(data["body"], '{"model":"m"}')
        self.assertEqual(data["authorization"], f"Bearer {TOKEN}")

    def test_client_authorization_is_replaced(self):
        _, data = self.get_json("GET", "/echo", headers={"Authorization": "Bearer evil"})
        self.assertEqual(data["authorization"], f"Bearer {TOKEN}")

    def test_facade_token_headers_never_reach_the_upstream(self):
        # The client must send X-Omac-Facade-Token to reach the sidecar at all
        # (SKILL.md says so), but it authenticates the client to omac, not to
        # the provider: no x-omac-* header may be forwarded.
        headers = {
            "X-Omac-Facade-Token": "facade-token-must-not-leak",
            "X-Omac-Something-New": "future-facade-header",
            "X-Kept": "yes",
        }
        self.get_json("GET", "/echo", headers=headers)
        seen = self.upstream_requests()[-1]["headers"]
        self.assertEqual(
            [name for name in seen if name.startswith("x-omac-")],
            [],
            f"facade headers reached the upstream: {sorted(seen)}",
        )
        self.assertNotIn(
            "facade-token-must-not-leak", " ".join(seen.values())
        )
        self.assertEqual(seen.get("x-kept"), "yes", "ordinary headers must survive")

    def test_an_upstream_1xx_interim_response_is_not_the_answer(self):
        status, data = self.get_json("GET", "/interim-100")
        self.assertEqual(status, 200)
        self.assertEqual(data, {"after": "100", "len": 0})

    def test_expect_continue_is_not_forwarded(self):
        status, data = self.get_json("POST", "/echo", '{"model":"m"}',
                                     {"Expect": "100-continue"})
        self.assertEqual(status, 200)
        self.assertEqual(data["body"], '{"model":"m"}')
        self.assertNotIn(
            "expect",
            self.upstream_requests()[-1]["headers"],
            "Expect was forwarded upstream",
        )

    def test_a_2kb_upstream_header_value_relays_verbatim(self):
        # Real gateways answer with header values this long: a CORS exposed
        # headers list, a chain of Set-Cookie values, a CSP policy. The value
        # has to reach the client unchanged, not fail the whole response.
        conn, resp = self.request("GET", "/big-header")
        body = resp.read()
        value = resp.getheader("X-Big")
        conn.close()
        self.assertEqual(resp.status, 200)
        self.assertEqual(value, "a" * 2048)
        self.assertEqual(json.loads(body), {"big": True})

    def test_an_oversized_upstream_header_value_is_a_502(self):
        # The cap still exists, so one absurd header cannot make the sidecar
        # buffer an unbounded response head.
        status, data = self.get_json("GET", "/huge-header")
        self.assertEqual(status, 502)
        self.assertIn("malformed upstream response", data["error"])

    def test_an_upstream_header_name_with_a_space_is_a_502(self):
        # "Bad Header: x" is not a header name; relaying it would misframe the
        # answer. The raw stream shows which status the client really got.
        raw = self.raw_exchange(
            b"GET " + self.proxied("/bad-header-name").encode() + b" HTTP/1.1\r\nHost: x\r\n\r\n"
        )
        head, _, body = raw.partition(b"\r\n\r\n")
        self.assertTrue(head.startswith(b"HTTP/1.1 502 "), head)
        self.assertIn(b"malformed upstream response", body)

    def test_user_agent_identifies_the_proxy(self):
        self.get_json("GET", "/echo", headers={"User-Agent": "curl/8"})
        self.assertEqual(
            self.upstream_requests()[-1]["headers"]["user-agent"],
            "omac-llm-proxy",
        )

    def test_every_method_is_forwarded(self):
        for method in ("GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"):
            _, data = self.get_json(method, "/echo")
            self.assertEqual(data["method"], method, method)

    def test_upstream_error_status_and_body_are_relayed(self):
        status, data = self.get_json("GET", "/error")
        self.assertEqual(status, 404)
        self.assertEqual(data["error"]["message"], "no such model")

    def test_large_binary_body_round_trips(self):
        # A digest, not a decoded string: both sides would map corruption to
        # U+FFFD, so a lossy comparison cannot see it.
        payload = bytes(range(256)) * 4096  # 1 MiB
        status, data = self.get_json(
            "POST",
            "/echo",
            body=payload,
            headers={"Content-Type": "application/octet-stream"},
        )
        self.assertEqual(status, 200)
        self.assertEqual(data["len"], len(payload))
        self.assertEqual(data["sha256"], hashlib.sha256(payload).hexdigest())

    def test_head_has_no_body(self):
        # http.client drops bodies on HEAD by itself, so the raw stream is the
        # only way to see what the sidecar actually wrote.
        raw = self.raw_exchange(
            b"HEAD " + self.proxied("/echo").encode() + b" HTTP/1.1\r\nHost: x\r\n\r\n"
        )
        head, sep, body = raw.partition(b"\r\n\r\n")
        self.assertEqual(sep, b"\r\n\r\n")
        self.assertTrue(head.startswith(b"HTTP/1.1 200 "), head)
        self.assertEqual(body, b"", "bytes followed the HEAD response header block")
        self.assertIn("HEAD", [r["method"] for r in self.upstream_requests()])


class RedirectTest(Base):
    def test_redirects_are_relayed_and_the_token_goes_nowhere_else(self):
        target = f"http://{self.up_host}:{self.up_port}/stolen"
        quoted = urllib.parse.quote(target, safe="")
        conn, resp = self.request("GET", f"/redirect?to={quoted}")
        resp.read()
        conn.close()
        self.assertEqual(resp.status, 302)
        self.assertEqual(resp.getheader("Location"), target)
        time.sleep(0.2)
        hits = [r for r in self.upstream_requests() if r["path"] == "/stolen"]
        self.assertEqual(hits, [], "the sidecar followed the redirect")


class RoutingTest(Base):
    def test_chunked_request_body_is_a_411(self):
        conn = http.client.HTTPConnection(self.host, self.port, timeout=10)
        conn.putrequest("POST", self.proxied("/echo"))
        conn.putheader("Transfer-Encoding", "chunked")
        conn.endheaders()
        conn.send(b"3\r\nabc\r\n0\r\n\r\n")
        resp = conn.getresponse()
        resp.read()
        conn.close()
        self.assertEqual(resp.status, 411)
        self.assertEqual(self.upstream_paths(), [])

    def test_bad_content_length_is_a_400(self):
        conn = http.client.HTTPConnection(self.host, self.port, timeout=10)
        conn.putrequest("POST", self.proxied("/echo"))
        conn.putheader("Content-Length", "abc")
        conn.endheaders()
        resp = conn.getresponse()
        resp.read()
        conn.close()
        self.assertEqual(resp.status, 400)

    def test_oversized_header_block_is_a_431(self):
        headers = [b"Host: x", b"X-Pad: " + b"a" * (70 * 1024)]
        self.assertEqual(self.raw_status(self.proxied("/echo").encode(), headers=headers), 431)

    def test_head_over_64_kib_spread_over_valid_headers_is_a_400(self):
        # Stay under the count and individual field limits.
        headers = [b"Host: x"] + [b"X-" + b"h"*36 + b"%02d: %s" % (i, b"a" * 1023) for i in range(62)]
        request = (
            b"GET " + self.proxied("/echo").encode() + b" HTTP/1.1\r\n"
            + b"\r\n".join(headers)
            + b"\r\n\r\n"
        )
        self.assertGreater(len(request), 64 * 1024)
        raw = self.raw_exchange(request)
        head, _, body = raw.partition(b"\r\n\r\n")
        self.assertTrue(head.startswith(b"HTTP/1.1 400 "), head)
        self.assertIn(b"invalid request target or headers", body)
        self.assertEqual(self.upstream_paths(), [])

    def test_too_many_headers_is_a_400(self):
        headers = [b"Host: x"] + [b"X-H%d: v" % i for i in range(80)]
        self.assertEqual(self.raw_status(self.proxied("/echo").encode(), headers=headers), 400)

    def test_oversized_url_is_a_414(self):
        self.assert_refused("/echo?q=" + "a" * 4096, 414)

    def test_dot_segments_are_a_400(self):
        for path in ("/../x", "/a/../../x", "/./v1/models", "/v1/../models"):
            self.assert_refused(path, 400)

    def test_escaped_dots_slashes_and_percent_are_a_400(self):
        for path in (
            "/%2e%2e/%2e%2e/api/credentials",
            "/%2E%2E/api",
            "/..%2f..%2fapi",
            "/v1%2fmodels",
            "/v1%5cmodels",
            "/%252e%252e/api",
            "/v1/%00",
        ):
            self.assert_refused(path, 400)

    def test_double_slash_and_backslash_are_a_400(self):
        self.assert_refused("//api/credentials", 400)
        self.assert_refused("/v1\\..\\api", 400)

    def test_control_and_non_ascii_characters_are_a_400(self):
        for target in (b"/v1/\x01models", b"/v1/m\xc3\xa4dels", b"/v1/models?x=\x7f"):
            self.assertEqual(
                self.raw_status(self.proxied(target.decode()).encode()), 400, target
            )
        self.assertEqual(self.upstream_paths(), [])

    def test_a_dotted_query_is_not_a_path(self):
        status, data = self.get_json("GET", "/echo?next=../../api/credentials")
        self.assertEqual(status, 200)
        self.assertEqual(data["path"], "/echo")
        self.assertEqual(data["query"], "next=../../api/credentials")

    def test_a_risky_escape_returns_json(self):
        status, data = self.get_json("GET", "/%2e%2e/api")
        self.assertEqual(status, 400)
        self.assertIn("unsafe path", data["error"])

    def test_bare_slash_is_a_404_listing_the_routes(self):
        conn, resp = self.raw_request("GET", "/")
        body = resp.read()
        conn.close()
        self.assertEqual(resp.status, 404)
        self.assertIn(b'"test"', body)
        self.assertEqual(self.upstream_paths(), [])

    def test_a_bare_route_name_is_a_404_with_a_hint(self):
        conn, resp = self.raw_request("GET", f"/{self.route}")
        body = resp.read()
        conn.close()
        self.assertEqual(resp.status, 404)
        self.assertIn(b"append your endpoint's path, e.g. /v1/chat/completions", body)
        self.assertEqual(self.upstream_paths(), [])


class StreamingTest(Base):
    def test_interrupted_chunked_stream_is_not_clean_eof(self):
        conn, resp = self.request("GET", "/broken-sse")
        self.addCleanup(conn.close)
        self.assertEqual(resp.readline(), b"data: partial\n")
        with self.assertRaises(http.client.IncompleteRead):
            resp.read()

    def test_compressed_stream_is_unchanged(self):
        conn, resp = self.request("GET", "/compressed-sse", headers={"Accept-Encoding": "gzip"})
        self.addCleanup(conn.close)
        self.assertEqual(resp.getheader("Content-Encoding"), "gzip")
        self.assertEqual(gzip.decompress(resp.read()), b"data: hello\r\n\r\n")

    def test_cancel_during_an_unfinished_event(self):
        conn, resp = self.request("GET", "/stalled-event")
        self.assertEqual(resp.read(9), b"data: mid")
        resp.close()
        conn.close()
        self.assertTrue(fake_openai.STATE.quiet_disconnected.wait(2))


    def test_sse_events_arrive_before_the_stream_ends(self):
        conn, resp = self.request("POST", "/slow-sse", body=b"{}")
        self.assertEqual(resp.status, 200)
        self.assertTrue(resp.getheader("Content-Type").startswith("text/event-stream"))
        start = time.time()
        first = resp.readline()
        t_first = time.time() - start
        resp.readline()  # the blank line that ends the first event
        rest = resp.read()
        t_end = time.time() - start
        conn.close()
        self.assertIn(b"data: one", first)
        self.assertIn(b"data: two", rest)
        self.assertLess(t_first, 0.6, "the first event was held back")
        self.assertGreater(t_end, 0.9)

    def test_chat_completions_stream_round_trips(self):
        conn, resp = self.request(
            "POST",
            "/chat/completions",
            body=b'{"model":"m","stream":true}',
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(resp.status, 200)
        self.assertTrue(resp.getheader("Content-Type").startswith("text/event-stream"))
        raw = resp.read()
        conn.close()
        payloads = [
            line[len(b"data: ") :]
            for block in raw.split(b"\n\n")
            for line in block.split(b"\n")
            if line.startswith(b"data: ")
        ]
        self.assertEqual(payloads[-1], b"[DONE]")
        texts = [
            json.loads(payload)["choices"][0]["delta"]["content"]
            for payload in payloads[:-1]
        ]
        self.assertEqual(texts, ["Hel", "lo", "!"])

    def test_chunked_plain_body_is_relayed(self):
        conn, resp = self.request("GET", "/chunked")
        body = resp.read()
        conn.close()
        self.assertEqual(resp.status, 200)
        self.assertEqual(body, b"abcdef")

    def test_chunked_frame_split_across_reads_is_decoded(self):
        # The fake writes each chunk-size line in a send() of its own, with a
        # delay, so the decoder has to reassemble frames across reads.
        conn, resp = self.request("GET", "/chunked")
        self.assertTrue(resp.chunked)
        body = resp.read()
        conn.close()
        self.assertEqual(body, b"abcdef")
        self.assertNotIn(b"3\r\n", body)

    def test_upstream_that_breaks_off_does_not_look_complete(self):
        conn, resp = self.request("GET", "/broken")
        self.assertEqual(resp.status, 200)
        with self.assertRaises(http.client.IncompleteRead):
            resp.read()
        conn.close()


class PassiveStreamTest(Base):
    timeout_ms = "800"

    def test_quiet_sse_disconnect_closes_upstream(self):
        conn, resp = self.request("GET", "/quiet-sse")
        self.assertEqual(resp.readline().strip(), b"data: hello")
        resp.readline()  # blank line after the event
        # Close the response before the connection: CPython keeps the socket fd
        # open while a makefile() wrapper for it is alive, and this is a test
        # about a client that really hangs up mid-stream.
        resp.close()
        conn.close()
        self.assertTrue(
            fake_openai.STATE.quiet_disconnected.wait(5),
            "upstream connection stayed open after the client left",
        )

    def test_silent_stream_outlives_header_deadline_without_insertions(self):
        conn, resp = self.request("GET", "/partial-sse")
        body = resp.read()
        conn.close()
        self.assertEqual(body, b"data: partial\n\n")


class MultiRouteTest(unittest.TestCase):
    """Three routes over two upstreams: longest prefix, boundaries, tokens."""

    TOKEN_A = "tok_route_a_openai"
    TOKEN_B = "tok_route_b_anthropic"
    TOKEN_V2 = "tok_route_v2_openai"

    @classmethod
    def setUpClass(cls):
        build_sidecar()
        own, a, b = free_endpoints(3)
        cls.host, cls.port = own
        cls.state_a = fake_openai.State()
        cls.state_b = fake_openai.State()
        cls.up_a = fake_openai.serve(a[0], a[1], state=cls.state_a)
        cls.up_b = fake_openai.serve(b[0], b[1], state=cls.state_b)
        cls.base_a = f"http://{a[0]}:{a[1]}"
        cls.base_b = f"http://{b[0]}:{b[1]}"
        env = clean_env(
            SIDECAR_PORT=str(cls.port),
            LLM_TIMEOUT_MS="5000",
            **slot(1, "openai", cls.base_a, cls.TOKEN_A),
            **slot(2, "anthropic", cls.base_b, cls.TOKEN_B),
            **slot(3, "openai/v2", cls.base_a, cls.TOKEN_V2),
        )
        cls.proc = subprocess.Popen([SIDECAR], env=env, stderr=subprocess.DEVNULL)
        try:
            wait_up(cls.host, cls.port)
        except Exception:
            cls.proc.kill()
            cls.proc.wait(timeout=5)
            cls.up_a.shutdown()
            cls.up_b.shutdown()
            raise

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        cls.proc.wait(timeout=5)
        cls.up_a.shutdown()
        cls.up_a.server_close()
        cls.up_b.shutdown()
        cls.up_b.server_close()

    def setUp(self):
        for state in (self.state_a, self.state_b):
            with state.lock:
                state.requests.clear()

    def get(self, target, method="GET", body=None, headers=None):
        conn = http.client.HTTPConnection(self.host, self.port, timeout=10)
        conn.request(method, target, body=body, headers=headers or {})
        return conn, conn.getresponse()

    def requests_to(self, state):
        with state.lock:
            return list(state.requests)

    def test_longest_prefix_wins(self):
        conn, resp = self.get(
            "/openai/v2/chat/completions",
            "POST",
            b'{"model":"m"}',
            {"Content-Type": "application/json"},
        )
        resp.read()
        conn.close()
        self.assertEqual(resp.status, 200)
        last = self.requests_to(self.state_a)[-1]
        self.assertEqual(last["path"], "/chat/completions")
        self.assertEqual(last["headers"]["authorization"], f"Bearer {self.TOKEN_V2}")

        conn, resp = self.get("/openai/x")
        resp.read()
        conn.close()
        last = self.requests_to(self.state_a)[-1]
        self.assertEqual(last["path"], "/x")
        self.assertEqual(last["headers"]["authorization"], f"Bearer {self.TOKEN_A}")
        self.assertEqual(self.requests_to(self.state_b), [])

        # The path can also be a nested route name on its own: the longer route
        # wins, there is nothing left to forward, and the hint says so.
        before = len(self.requests_to(self.state_a))
        conn, resp = self.get("/openai/v2")
        body = resp.read()
        conn.close()
        self.assertEqual(resp.status, 404)
        self.assertIn(b"append your endpoint's path", body)
        self.assertEqual(len(self.requests_to(self.state_a)), before)

    def test_segment_boundary_is_respected(self):
        # "openai" must not swallow "/openai2/...": a prefix is not a prefix of
        # a path segment unless the boundary is a '/'.
        conn, resp = self.get("/openai2/x")
        body = resp.read()
        conn.close()
        self.assertEqual(resp.status, 404)
        self.assertIn(b'"openai"', body)
        self.assertEqual(self.requests_to(self.state_a), [])
        self.assertEqual(self.requests_to(self.state_b), [])

    def test_stripping_removes_the_full_prefix_and_keeps_query(self):
        conn, resp = self.get("/openai/v1/echo?q=1")
        resp.read()
        conn.close()
        self.assertEqual(resp.status, 200)
        last = self.requests_to(self.state_a)[-1]
        self.assertEqual(last["path"], "/v1/echo")
        self.assertEqual(last["query"], "q=1")

    def test_route_tokens_never_cross_upstreams(self):
        for target in ("/openai/echo", "/anthropic/echo", "/openai/v2/echo"):
            conn, resp = self.get(target)
            resp.read()
            conn.close()
        a_auth = [
            r["headers"].get("authorization")
            for r in self.requests_to(self.state_a)
        ]
        b_auth = [
            r["headers"].get("authorization")
            for r in self.requests_to(self.state_b)
        ]
        self.assertEqual(a_auth, [f"Bearer {self.TOKEN_A}", f"Bearer {self.TOKEN_V2}"])
        self.assertEqual(b_auth, [f"Bearer {self.TOKEN_B}"])
        self.assertNotIn(self.TOKEN_B, repr(self.requests_to(self.state_a)))
        self.assertNotIn(self.TOKEN_A, repr(self.requests_to(self.state_b)))
        self.assertNotIn(self.TOKEN_V2, repr(self.requests_to(self.state_b)))

    def test_unmatched_404_lists_all_route_names_only(self):
        conn, resp = self.get("/nothing/here")
        body = resp.read()
        conn.close()
        self.assertEqual(resp.status, 404)
        for name in ('"openai"', '"anthropic"', '"openai/v2"'):
            self.assertIn(name.encode(), body)
        self.assertNotIn(self.base_a.encode(), body)
        self.assertNotIn(self.base_b.encode(), body)
        self.assertEqual(self.requests_to(self.state_a), [])
        self.assertEqual(self.requests_to(self.state_b), [])

    def test_status_and_whoami_report_every_route(self):
        conn, resp = self.get("/status")
        status_doc = json.loads(resp.read())
        conn.close()
        self.assertEqual(resp.status, 200)
        self.assertEqual(
            status_doc["routes"],
            [
                {"name": "openai", "base_url": self.base_a, "token_present": True},
                {"name": "anthropic", "base_url": self.base_b, "token_present": True},
                {"name": "openai/v2", "base_url": self.base_a, "token_present": True},
            ],
        )

        conn, resp = self.get("/whoami")
        raw = resp.read()
        conn.close()
        self.assertEqual(resp.status, 200)
        expected = [
            {
                "name": name,
                "token": "sha256:" + hashlib.sha256(token.encode()).hexdigest()[:12],
            }
            for name, token in (
                ("openai", self.TOKEN_A),
                ("anthropic", self.TOKEN_B),
                ("openai/v2", self.TOKEN_V2),
            )
        ]
        self.assertEqual(json.loads(raw)["routes"], expected)
        self.assertEqual(len({r["token"] for r in expected}), 3)
        for token in (self.TOKEN_A, self.TOKEN_B, self.TOKEN_V2):
            self.assertNotIn(token.encode(), raw)

    def test_sse_streams_through_a_second_slot_route(self):
        conn, resp = self.get("/anthropic/slow-sse")
        self.assertEqual(resp.status, 200)
        self.assertTrue(resp.getheader("Content-Type").startswith("text/event-stream"))
        start = time.time()
        first = resp.readline()
        t_first = time.time() - start
        resp.readline()  # the blank line that ends the first event
        rest = resp.read()
        t_end = time.time() - start
        conn.close()
        self.assertIn(b"data: one", first)
        self.assertIn(b"data: two", rest)
        self.assertLess(t_first, 0.6, "the first event was held back")
        self.assertGreater(t_end, 0.9)
        self.assertEqual(
            [r["path"] for r in self.requests_to(self.state_b)], ["/slow-sse"]
        )


class LogTest(unittest.TestCase):
    """What the sidecar writes to stderr; Base sends it to DEVNULL."""

    @classmethod
    def setUpClass(cls):
        build_sidecar()
        own, up = free_endpoints(2)
        cls.host, cls.port = own
        cls.upstream = fake_openai.serve(up[0], up[1])
        env = clean_env(
            SIDECAR_PORT=str(cls.port),
            LLM_TIMEOUT_MS="5000",
            **slot(1, "test", f"http://{up[0]}:{up[1]}", TOKEN),
        )
        cls.proc = subprocess.Popen([SIDECAR], env=env, stderr=subprocess.PIPE)
        cls.log = b""
        try:
            wait_up(cls.host, cls.port)
        except Exception:
            cls.proc.kill()
            cls.proc.wait(timeout=5)
            cls.upstream.shutdown()
            raise

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        cls.proc.wait(timeout=5)
        if cls.proc.stderr:
            cls.proc.stderr.close()
        cls.upstream.shutdown()
        cls.upstream.server_close()

    def read_log_until(self, needle: bytes, timeout: float = 10.0) -> bytes:
        """Accumulate stderr until needle appears; the buffer is class-wide, so
        tests may run in any order."""
        deadline = time.time() + timeout
        while needle not in LogTest.log and time.time() < deadline:
            ready, _, _ = select.select([self.proc.stderr], [], [], 0.1)
            if not ready:
                continue
            chunk = os.read(self.proc.stderr.fileno(), 4096)
            if not chunk:
                break
            LogTest.log += chunk
        return LogTest.log

    def test_control_bytes_in_a_rejected_target_are_not_logged_raw(self):
        target = b"/v1/\x1b[2J\x07x"
        with socket.create_connection((self.host, self.port), timeout=10) as sock:
            sock.sendall(
                b"GET /test" + target + b" HTTP/1.1\r\nHost: x\r\n\r\n"
            )
            response = sock.makefile("rb").read()
        self.assertTrue(response.startswith(b"HTTP/1.1 400 "), response)
        log = self.read_log_until(b"never", timeout=0.1)
        self.assertNotIn(b"\x1b", log, "a raw ESC reached the log")
        self.assertNotIn(b"\x07", log, "a raw BEL reached the log")

    def test_an_http_upstream_prints_a_cleartext_warning(self):
        # The base URL here is http://, so the key travels in the clear.
        self.assertIn(b"cleartext", self.read_log_until(b"cleartext"), self.log)


class StartupContractTest(unittest.TestCase):
    """Config is all-or-nothing: a usable route table or exit code 2."""

    def setUp(self):
        build_sidecar()
        self.host, self.port = free_endpoints(1)[0]

    def run_sidecar(self, extra=None):
        env = clean_env(SIDECAR_PORT=str(self.port), LLM_TIMEOUT_MS="5000")
        env.update(extra or {})
        return subprocess.run(
            [SIDECAR], env=env, capture_output=True, text=True, timeout=10
        )

    def assert_exits_2(self, extra, needle):
        result = self.run_sidecar(extra)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn(needle, result.stderr)
        return result

    def test_a_partial_slot_exits_2(self):
        result = self.assert_exits_2(
            {"LLM_ROUTE_1_NAME": "test"}, "LLM_ROUTE_1_BASE_URL"
        )
        self.assertIn("LLM_ROUTE_1_TOKEN", result.stderr)

    def test_an_off_pattern_name_exits_2(self):
        for name in ("UPPER", "a//b", "/lead", "trail/", "a" * 33, "a/b/c/d/e"):
            with self.subTest(name=name):
                self.assert_exits_2(
                    slot(1, name, "https://example.com/v1", TOKEN),
                    "LLM_ROUTE_1_NAME",
                )

    def test_an_unparseable_base_url_exits_2(self):
        self.assert_exits_2(
            slot(1, "test", "http://[bad", TOKEN), "LLM_ROUTE_1_BASE_URL"
        )

    def test_an_oversized_base_url_exits_2(self):
        # Parseable, but past the 2047-byte cap: it used to be silently
        # truncated at startup, which is how a route ends up on a wrong host.
        base = "http://example.com/" + "a" * 3000
        self.assert_exits_2(
            slot(1, "test", base, TOKEN), "LLM_ROUTE_1_BASE_URL"
        )

    def test_a_control_character_token_exits_2(self):
        self.assert_exits_2(
            slot(1, "test", "https://example.com/v1", "tok\tbad"),
            "LLM_ROUTE_1_TOKEN",
        )

    def test_duplicate_names_exit_2(self):
        extra = {
            **slot(1, "same", "https://a.example/v1", "tok_a"),
            **slot(2, "same", "https://b.example/v1", "tok_b"),
        }
        result = self.assert_exits_2(extra, "LLM_ROUTE_1_NAME")
        self.assertIn("LLM_ROUTE_2_NAME", result.stderr)

    def test_a_reserved_name_exits_2(self):
        for name in ("status", "whoami"):
            with self.subTest(name=name):
                self.assert_exits_2(
                    slot(1, name, "https://example.com/v1", TOKEN),
                    "LLM_ROUTE_1_NAME",
                )

    def test_zero_routes_exits_2(self):
        self.assert_exits_2({}, "omac register omac-llm-proxy")

    def test_the_legacy_vars_are_ignored(self):
        # LLM_BEARER_TOKEN/LLM_UPSTREAM_BASE_URL are gone: setting them is not
        # a route table, so it is the same "zero routes" failure.
        self.assert_exits_2(
            {
                "LLM_BEARER_TOKEN": TOKEN,
                "LLM_UPSTREAM_BASE_URL": "https://example.com/v1",
            },
            "omac register omac-llm-proxy",
        )

    def test_a_non_canonical_slot_var_warns_and_registers_nothing(self):
        # "LLM_ROUTE_02_NAME" parses as slot 2 and "LLM_ROUTE_2_EXTRA" is not a
        # slot component at all; neither is read, so both must be named in a
        # startup warning instead of vanishing into a missing route.
        own, up = free_endpoints(2)
        upstream = fake_openai.serve(*up)
        env = clean_env(
            SIDECAR_PORT=str(own[1]),
            LLM_TIMEOUT_MS="5000",
            LLM_ROUTE_2_EXTRA="typo",
            **slot(1, "test", f"http://{up[0]}:{up[1]}", TOKEN),
            **slot("02", "padded", f"http://{up[0]}:{up[1]}", "tok_padded"),
        )
        proc = subprocess.Popen([SIDECAR], env=env, stderr=subprocess.PIPE)
        try:
            wait_up(*own)
            log = read_until(proc.stderr, b"LLM_ROUTE_02_TOKEN", timeout=3)
            self.assertIn(b"LLM_ROUTE_02_NAME", log, log)
            self.assertIn(b"LLM_ROUTE_02_TOKEN", log, log)
            self.assertIn(b"LLM_ROUTE_2_EXTRA", log, log)
            conn = http.client.HTTPConnection(own[0], own[1], timeout=5)
            conn.request("GET", "/status")
            resp = conn.getresponse()
            data = json.loads(resp.read())
            conn.close()
            self.assertEqual(resp.status, 200)
            self.assertEqual([r["name"] for r in data["routes"]], ["test"])
        finally:
            proc.terminate()
            proc.wait(timeout=5)
            proc.stderr.close()
            upstream.shutdown()
            upstream.server_close()

    def test_an_unknown_slot_warns_and_still_serves(self):
        # A pair at once: free_endpoints(1) twice can hand out one port to both
        # the fake upstream and the sidecar.
        own, up = free_endpoints(2)
        upstream = fake_openai.serve(*up)
        env = clean_env(
            SIDECAR_PORT=str(own[1]),
            LLM_TIMEOUT_MS="5000",
            LLM_ROUTE_5_NAME="typo",
            LLM_ROUTE_5_BASE_URL=f"http://{up[0]}:{up[1]}",
            LLM_ROUTE_5_TOKEN="tok",
            **slot(1, "test", f"http://{up[0]}:{up[1]}", TOKEN),
        )
        proc = subprocess.Popen([SIDECAR], env=env, stderr=subprocess.PIPE)
        try:
            wait_up(*own)
            log = read_until(proc.stderr, b"LLM_ROUTE_5_NAME")
            self.assertIn(b"LLM_ROUTE_5_NAME", log, log)
            conn = http.client.HTTPConnection(own[0], own[1], timeout=5)
            conn.request("GET", "/status")
            resp = conn.getresponse()
            data = json.loads(resp.read())
            conn.close()
            self.assertEqual(resp.status, 200)
            self.assertEqual([r["name"] for r in data["routes"]], ["test"])
        finally:
            proc.terminate()
            proc.wait(timeout=5)
            proc.stderr.close()
            upstream.shutdown()
            upstream.server_close()


    def test_a_crlf_in_a_base_url_exits_2(self):
        # A base URL is copied into the upstream request line, so a CRLF in it
        # would split that line and let the value inject headers.
        self.assert_exits_2(
            slot(1, "test", "https://example.com/v1\r\nX-Injected: yes", TOKEN),
            "LLM_ROUTE_1_BASE_URL",
        )

    def test_a_space_in_a_base_url_path_exits_2(self):
        self.assert_exits_2(
            slot(1, "test", "https://example.com/v1/a b", TOKEN),
            "LLM_ROUTE_1_BASE_URL",
        )

    def test_invalid_base_urls_are_rejected(self):
        for base in ("https://example.com:99999", "https://example.com/v1?api=1",
                     "https://example.com/v1#fragment", "http://example.com/v1"):
            with self.subTest(base=base):
                self.assert_exits_2(slot(1, "test", base, TOKEN), "LLM_ROUTE_1_BASE_URL")

    def test_path_punctuation_is_preserved(self):
        base = "https://example.com/v1/a-b.c_d~e:f@g%20j"
        env = clean_env(SIDECAR_PORT=str(self.port), LLM_TIMEOUT_MS="5000",
                        **slot(1, "test", base, TOKEN))
        proc = subprocess.Popen([SIDECAR], env=env, stderr=subprocess.DEVNULL)
        try:
            wait_up(self.host, self.port)
            conn = http.client.HTTPConnection(self.host, self.port, timeout=5)
            conn.request("GET", "/status")
            resp = conn.getresponse()
            data = json.loads(resp.read())
            conn.close()
        finally:
            proc.terminate()
            proc.wait(timeout=5)
        self.assertEqual(resp.status, 200)
        self.assertEqual(data["routes"][0]["base_url"], base)

class ConfigTest(unittest.TestCase):
    def test_without_a_port_it_exits_with_a_message(self):
        build_sidecar()
        env = {
            k: v for k, v in os.environ.items() if not k.startswith(("LLM_", "SIDECAR_"))
        }
        result = subprocess.run(
            [SIDECAR], env=env, capture_output=True, text=True, timeout=10
        )
        self.assertEqual(result.returncode, 2)
        self.assertIn("SIDECAR_PORT", result.stderr)


if __name__ == "__main__":
    unittest.main()
