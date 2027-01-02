"""`python -m telelem_wire.peer` as a real process, against a local stand-in for the gateway.

The stand-in is not the product gateway: these tests cover the peer, not telelem. Like the product
listener, it completes a handshake only for SNI ``localhost``.
"""

import http.client
import json
import os
import socket
import ssl
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from telelem_wire import certs, peer

TOKEN = "synthetic-peer-token-0123456789"
RID = "stand-in-rid-1"


def _dispatch(lane):
    return {"kind": "dispatch", "deployment_id": lane}


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _head(self, status, *headers):
        self.close_connection = True
        self.send_response(status)
        for k, v in (*headers, ("connection", "close")):
            self.send_header(k, v)
        self.end_headers()

    def do_GET(self):
        gw = self.server
        right = self.path == f"/v1/receipts/{RID}" and self.headers["authorization"] == f"Bearer {gw.token}"
        change = gw.receipts.pop(0) if right and gw.receipts else None
        receipt = {"request_id": RID, "completeness": "complete", "observed_outcome": "done",
                   "events": [{"kind": "ingress", "deployment_id": None}, *map(_dispatch, gw.relayed)]}
        data = json.dumps({"error": "not_found"} if change is None else receipt | change).encode()
        self._head(404 if change is None else 200, ("content-type", "application/json"), ("content-length", str(len(data))))
        self.wfile.write(data)

    def do_POST(self):
        gw = self.server
        gw.seen.append({k.lower(): v for k, v in self.headers.items()})
        body = self.rfile.read(int(self.headers["content-length"]))
        auth = self.headers["authorization"]
        if gw.mode == "redirect":
            return self._head(307, ("location", f"https://127.0.0.1:{gw.ports['b']}/v1/chat/completions"),
                              ("content-length", "0"))
        if gw.mode == "unavailable":
            return self._head(503, ("retry-after", "0"), ("content-length", "0"))
        if auth != f"Bearer {gw.token}" or gw.mode == "echo":
            data = json.dumps({"error": {"message": auth} if gw.mode == "echo" else "unauthenticated"}).encode()
            self._head(401, ("content-type", "application/json"), ("content-length", str(len(data))),
                       *([("x-telelem-rid", auth)] if gw.mode == "echo" else []))
            return self.wfile.write(data)

        path, headers = "/v1/chat/completions", {"content-type": "application/json"}
        if gw.mode == "leak_path":
            path += "/" + TOKEN
        elif gw.mode == "leak_query":
            path += "?key=" + TOKEN
        elif gw.mode == "leak_header":
            headers["x-api-key"] = TOKEN
        elif gw.mode == "leak_authorization":
            headers["authorization"] = auth
        elif gw.mode == "leak_body":
            body = json.dumps({**json.loads(body), "user": TOKEN}).encode()
        for lane in {"both_lanes": ("b", "a"), "lane_b": ("b",)}.get(gw.mode, ("a",)):
            up = http.client.HTTPSConnection("127.0.0.1", gw.ports[lane], context=gw.upstream_tls, timeout=10)
            up.request("POST", path, body, headers)
            events = up.getresponse().read()
            up.close()
            gw.relayed.append(lane)
        if gw.mode == "usage":  # a string where the SDK's model has an int
            usage = {"prompt_tokens": gw.token, "completion_tokens": 1, "total_tokens": 1}
            chunk = {"id": "x", "object": "chat.completion.chunk", "created": 0, "model": "m", "choices": [],
                     "usage": usage}
            events = events.replace(b"data: [DONE]", b"data: " + json.dumps(chunk).encode() + b"\n\ndata: [DONE]")
        if gw.mode in ("cut", "short"):  # only the first event
            events = events[:events.index(b"\n\n") + 2]
        self._head(200, ("content-type", "text/event-stream"), ("transfer-encoding", "chunked"),
                   *[("x-telelem-rid", v) for v in gw.rids],
                   *([("x-debug", auth)] if gw.mode == "leak_response_header" else []))
        end = b"" if gw.mode == "cut" else b"0\r\n\r\n"
        self.wfile.write(f"{len(events):x}\r\n".encode() + events + b"\r\n" + end)


@pytest.fixture
def gateway(tmp_path):
    trust = tmp_path / "trust"
    certs.generate(trust)
    server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_tls.load_cert_chain(trust / "server.pem", trust / "server.key")
    sni = []

    def only_localhost(_sock, name, _ctx):  # also called without SNI, with name None
        sni.append(name)
        return None if name == "localhost" else ssl.ALERT_DESCRIPTION_UNRECOGNIZED_NAME

    server_tls.sni_callback = only_localhost
    with socket.socket() as s, socket.socket() as t:
        s.bind(("127.0.0.1", 0))
        t.bind(("127.0.0.1", 0))
        ports = {"a": s.getsockname()[1], "b": t.getsockname()[1]}
    with ThreadingHTTPServer(("127.0.0.1", 0), _Handler) as gw:
        gw.socket = server_tls.wrap_socket(gw.socket, server_side=True)
        gw.mode, gw.rids, gw.seen, gw.ports, gw.trust = "relay", [RID], [], ports, trust
        gw.server_tls, gw.sni, gw.token = server_tls, sni, TOKEN
        gw.relayed, gw.receipts = [], [{}]  # what each read of the receipt changes in a right one; then 404
        gw.upstream_tls = ssl.create_default_context(cafile=trust / "ca.pem")
        thread = threading.Thread(target=gw.serve_forever, daemon=True)
        thread.start()
        yield gw
        gw.shutdown()
        thread.join(5)


def _peer(gw, tmp_path, *options, token=TOKEN.encode() + b"\n", base_url=None, **env):
    token_file = tmp_path / "token"
    token_file.write_bytes(token)
    out = subprocess.run(
        [sys.executable, "-m", "telelem_wire.peer", "--trust-dir", str(gw.trust), "--token-file", str(token_file),
         "--port", f"a={gw.ports['a']}", "--port", f"b={gw.ports['b']}",
         "--base-url", base_url or f"https://127.0.0.1:{gw.server_address[1]}/v1", *options],
        stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=60, env={**os.environ, **env})
    secret = token.decode("latin-1").strip()
    assert not secret or secret not in out.stdout + out.stderr
    return out


def _failed(out):
    """The checks a run failed; its JSON is the only output."""
    assert out.stderr == "" and out.stdout.count("\n") == 1, out.stderr
    r = json.loads(out.stdout)
    failed = {name for name, passed in r["checks"].items() if not passed}
    assert (out.returncode, r["ok"]) == ((1, False) if failed else (0, True))
    return r, failed


def test_one_authenticated_stream(gateway, tmp_path):
    r, failed = _failed(_peer(gateway, tmp_path, OPENAI_LOG="debug", OPENAI_ORG_ID="ambient-org",
                              OPENAI_API_KEY="ambient-key", OPENAI_BASE_URL="https://ambient.invalid/v1"))
    assert failed == set()
    assert r["sends"] == 1 and r["sdk"]["status"] == [200] and r["sdk"]["x_telelem_rid"] == [RID]
    assert (r["sdk"]["chunks"], r["sdk"]["finish_reason"], r["sdk"]["exception"]) == (7, "stop", None)
    a, b = r["lanes"]["a"], r["lanes"]["b"]
    assert (a["tcp_accepts"], a["requests"], b["tcp_accepts"], b["requests"]) == (1, 1, 0, 0)
    assert gateway.sni == ["localhost"] * 2  # the stream and the receipt
    assert r["receipt"]["request_id"] == RID and r["receipt"]["events"][1:] == [_dispatch("a")]
    [headers] = gateway.seen
    assert headers["authorization"] == f"Bearer {TOKEN}"
    assert headers["x-stainless-retry-count"] == "0"
    assert "openai-organization" not in headers


def test_wrong_token_is_a_failed_401_without_arrivals(gateway, tmp_path):
    r, failed = _failed(_peer(gateway, tmp_path, token=b"another-synthetic-token-0123456789"))
    assert {"status_200", "no_exception", "one_rid", "lane_a_one_complete_request"} <= failed
    assert not failed & {"one_send", "lane_b_untouched", "token_not_echoed"}
    assert r["sdk"]["status"] == [401] and r["sdk"]["exception"]["type"] == "openai.AuthenticationError"
    assert r["lanes"]["a"]["tcp_accepts"] == 0 and len(gateway.seen) == 1


@pytest.mark.parametrize("mode, exception", [("cut", "openai.APIConnectionError"), ("short", None)])
def test_truncated_stream_fails(gateway, tmp_path, mode, exception):
    gateway.mode = mode
    r, failed = _failed(_peer(gateway, tmp_path))
    assert failed == {"finish_reason_stop", "lane_a_text"} | ({"no_exception"} if exception else set())
    assert r["sdk"]["chunks"] == 1 and r["sends"] == 1
    assert (r["sdk"]["exception"] or {}).get("type") == exception


def test_redirect_is_not_followed(gateway, tmp_path):
    gateway.mode = "redirect"
    r, failed = _failed(_peer(gateway, tmp_path))
    assert "status_200" in failed and not failed & {"one_send", "lane_b_untouched"}
    assert r["sdk"]["status"] == [307] and r["lanes"]["b"]["tcp_accepts"] == 0


def test_echoed_token_is_removed_and_fails(gateway, tmp_path):
    gateway.mode = "echo"
    r, failed = _failed(_peer(gateway, tmp_path))  # _peer checks that the output has no token
    assert "token_not_echoed" in failed
    assert r["sdk"]["x_telelem_rid"] == ["Bearer <token>"] and "<token>" in r["sdk"]["exception"]["message"]


def test_token_in_the_upstream_path_is_removed_and_fails(gateway, tmp_path):
    gateway.mode = "leak_path"
    r, failed = _failed(_peer(gateway, tmp_path))
    assert {"token_not_echoed", "lane_a_one_complete_request"} <= failed
    assert r["lanes"]["a"]["by_path"] == {"POST /v1/chat/completions/<token>": 1}


@pytest.mark.parametrize("mode, more", [
    ("leak_query", set()), ("leak_header", set()), ("leak_body", set()), ("leak_response_header", set()),
    ("leak_authorization", {"no_authorization_upstream"})])
def test_token_outside_the_report_fails(gateway, tmp_path, mode, more):
    gateway.mode = mode
    assert _failed(_peer(gateway, tmp_path))[1] == {"token_not_echoed"} | more


@pytest.mark.parametrize("ambient", ["", "error::UserWarning"], ids=["default-filter", "error-filter"])
@pytest.mark.parametrize("token", [TOKEN, TOKEN * 3], ids=["short", "long"])  # pydantic shortens the long one
def test_token_in_a_mistyped_field_reaches_neither_stream(gateway, tmp_path, token, ambient):
    gateway.mode, gateway.token = "usage", token
    out = _peer(gateway, tmp_path, token=token.encode(), PYTHONWARNINGS=ambient)
    r, failed = _failed(out)  # stderr is empty
    assert failed == {"token_not_echoed", "no_stderr"}  # no_stderr: the SDK did warn
    assert r["sdk"]["usage"]["prompt_tokens"] == "<token>" and r["sdk"]["exception"] is None
    for part in (token[:12], token[-12:]):
        assert part not in out.stdout + out.stderr


def test_both_lanes_fails(gateway, tmp_path):
    gateway.mode = "both_lanes"
    assert _failed(_peer(gateway, tmp_path))[1] == {"lane_b_untouched", "receipt"}


def test_lane_b_is_right_only_with_any_lane(gateway, tmp_path):
    gateway.mode = "lane_b"
    r, failed = _failed(_peer(gateway, tmp_path))
    assert failed == {"lane_a_text", "lane_a_one_complete_request", "lane_b_untouched", "receipt"} and r["lane"] == "a"
    gateway.relayed, gateway.receipts = [], [{}]
    r, failed = _failed(_peer(gateway, tmp_path, "--any-lane"))
    assert failed == set() and r["lane"] == "b" and r["sdk"]["content"] == "Hello from lane b."
    assert {"lane_b_text", "lane_b_one_complete_request", "lane_a_untouched"} < r["checks"].keys()


@pytest.mark.parametrize("mode, wrong", [("relay", set()), ("both_lanes", {"lane_b_untouched", "receipt"}),
                                         ("short", {"finish_reason_stop", "lane_a_text"}),
                                         ("unavailable", {"status_200", "no_exception", "finish_reason_stop", "lane_a_text",
                                                          "one_rid", "lane_a_one_complete_request", "receipt"})])
def test_any_lane_still_wants_one_whole_answer_from_one_lane(gateway, tmp_path, mode, wrong):
    gateway.mode = mode
    r, failed = _failed(_peer(gateway, tmp_path, "--any-lane"))
    assert failed == wrong and r["lane"] == "a"


@pytest.mark.parametrize("rids", [[], [RID, "stand-in-rid-2"], ["stand-in.rid"], ["x" * 65]],
                         ids=["none", "two", "bad-character", "too-long"])
def test_request_id_must_be_one_valid_value(gateway, tmp_path, rids):
    gateway.rids = rids
    r, failed = _failed(_peer(gateway, tmp_path))
    assert failed == {"one_rid", "receipt"} and r["sdk"]["x_telelem_rid"] == rids and r["receipt"] == {}


@pytest.mark.parametrize("wrong", [
    {"request_id": "stand-in-rid-2"}, {"observed_outcome": "incomplete"}, {"events": []},
    {"events": [_dispatch("b")]}, {"events": [_dispatch("a"), _dispatch("a")]}],
    ids=["other-request", "other-outcome", "no-dispatch", "other-lane", "two-dispatches"])
def test_a_receipt_that_says_something_else_fails(gateway, tmp_path, wrong):
    gateway.receipts = [wrong]
    r, failed = _failed(_peer(gateway, tmp_path))
    assert failed == {"receipt"} and r["sdk"]["content"] == "Hello from lane a." and r["receipt"].items() >= wrong.items()


def test_the_receipt_is_read_until_it_is_complete(gateway, tmp_path):
    gateway.receipts = [{"completeness": "incomplete"}, {}]
    r, failed = _failed(_peer(gateway, tmp_path))
    assert failed == set() and r["receipt"]["completeness"] == "complete" and gateway.receipts == []


@pytest.mark.parametrize("receipts, shown", [([{"completeness": "incomplete"}], "incomplete"), ([], None)],
                         ids=["incomplete", "unreadable"])
def test_a_receipt_that_stays_incomplete_or_unreadable_fails(gateway, monkeypatch, receipts, shown):
    gateway.receipts = receipts
    monkeypatch.setattr(peer, "RECEIPT_S", 0)
    r = peer.run_peer(f"https://127.0.0.1:{gateway.server_address[1]}/v1", TOKEN, str(gateway.trust), gateway.ports)
    assert r["ok"] is False and [k for k, ok in r["checks"].items() if not ok] == ["receipt"]
    assert r["receipt"].get("completeness") == shown


def test_token_in_the_receipt_is_removed_and_fails(gateway, tmp_path):
    gateway.receipts = [{"usage": TOKEN}]
    r, failed = _failed(_peer(gateway, tmp_path))
    assert failed == {"token_not_echoed"} and r["receipt"]["usage"] == "<token>"


def test_503_is_not_retried(gateway, tmp_path):
    gateway.mode = "unavailable"
    r, failed = _failed(_peer(gateway, tmp_path))
    assert "status_200" in failed and "one_send" not in failed
    assert r["sdk"]["status"] == [503] and len(gateway.seen) == 1


def test_proxy_variables_are_ignored(gateway, tmp_path):
    proxy = f"http://127.0.0.1:{gateway.ports['b']}"  # using it would fail the run and show up on lane b
    names = ("http_proxy", "https_proxy", "all_proxy")
    env = {n: proxy for name in names for n in (name, name.upper())}
    assert _failed(_peer(gateway, tmp_path, **env, no_proxy="", NO_PROXY=""))[1] == set()


def test_tls_keys_are_not_logged(gateway, tmp_path):
    log = tmp_path / "tls-keys"  # Python creates it as soon as a context honours the variable
    assert _failed(_peer(gateway, tmp_path, SSLKEYLOGFILE=str(log)))[1] == set()
    assert not log.exists()


@pytest.mark.parametrize("name, sent", [(None, None), ("127.0.0.1", None), ("example.invalid", "example.invalid")],
                         ids=["absent", "numeric", "wrong"])  # Python sends no SNI for a numeric name
def test_stand_in_refuses_any_sni_but_localhost(gateway, name, sent):
    tls = ssl.create_default_context(cafile=gateway.trust / "ca.pem")
    tls.check_hostname = False  # so that only the stand-in can refuse
    with socket.create_connection(gateway.server_address, timeout=10) as s:
        with pytest.raises(ssl.SSLError, match="(?i)unrecognized.name"):
            tls.wrap_socket(s, server_hostname=name)
    assert gateway.sni == [sent] and gateway.seen == []


def _serve_certificate_for(gw, tmp_path, host):
    """Only the gateway gets it. The peer trusts its CA too, so the name alone decides."""
    other = certs.generate(tmp_path / "other", hosts=(host,))
    with open(gw.trust / "ca.pem", "ab") as fh:
        fh.write(other.ca_file.read_bytes())
    gw.server_tls.load_cert_chain(other.cert_file, other.key_file)


def test_certificate_for_localhost_alone_is_enough(gateway, tmp_path):
    _serve_certificate_for(gateway, tmp_path, "localhost")
    assert _failed(_peer(gateway, tmp_path))[1] == set()


def test_certificate_must_name_localhost(gateway, tmp_path):
    _serve_certificate_for(gateway, tmp_path, "127.0.0.1")  # the address in the URL does not count
    r, failed = _failed(_peer(gateway, tmp_path))
    assert "no_exception" in failed and gateway.seen == []
    assert gateway.sni == ["localhost"]  # the stand-in went on; the peer refused the certificate
    assert "not valid for 'localhost'" in json.dumps(r["sdk"]["exception"]["cause_chain"])


@pytest.mark.parametrize("token", [b"", b"short", b"synthetic-peer-token 0123456789", TOKEN.encode() + b"\n\n",
                                   b"\xff" * 32], ids=["empty", "short", "space", "two-lines", "not-ascii"])
def test_bad_token_file_sends_nothing(gateway, tmp_path, token):
    out = _peer(gateway, tmp_path, token=token)
    assert (out.returncode, out.stdout, gateway.seen) == (2, "", [])


@pytest.mark.parametrize("url", ["http://127.0.0.1:1/v1", "https://localhost:1/v1", "https://example.invalid:1/v1",
                                 "https://127.0.0.1/v1", "https://127.0.0.1:0/v1", "https://127.0.0.1:65536/v1",
                                 "https://127.0.0.1:1@example.invalid:1/v1"])
def test_base_url_must_be_numeric_loopback_https_with_a_port(gateway, tmp_path, url):
    out = _peer(gateway, tmp_path, base_url=url)
    assert (out.returncode, out.stdout, gateway.seen) == (2, "", [])
