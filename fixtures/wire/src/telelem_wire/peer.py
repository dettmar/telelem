"""SDK peer: both upstream lanes plus one stock-SDK stream through a gateway and its receipt, in one process.

    python -m telelem_wire.peer --trust-dir DIR --port a=18443 --port b=18444 \\
        --base-url https://127.0.0.1:PORT/v1 --token-file FILE

Prints one JSON line. Exit 0: every check passed. 1: a check failed (see "checks"), or the
peer could not start (no JSON line). 2: bad arguments or token file, nothing was started.
Callers go by the exit status alone: `scripts/telelem try` judges nothing again.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import re
import sys
import time
import traceback
import warnings
from typing import Any

from .cli import _parse_port
from .client import run_stream, sdk_client
from .server import WireFixture

LANES = ("a", "b")
RECEIPT_S = 10  # how long to wait for a complete receipt
# token68 (RFC 9110), at least 128 bits of base64: the gateway refuses anything shorter.
_TOKEN = re.compile(rb"([A-Za-z0-9._~+/-]{22,1000}=*)\n?")
_RID = re.compile(r"[A-Za-z0-9_-]{1,64}")
# Numeric, so that no resolver decides where the token goes.
_BASE_URL = re.compile(r"https://127\.0\.0\.1:([0-9]{1,5})(?:/[A-Za-z0-9._~/-]*)?")
# TLS only: the SNI, and the name the certificate is checked for. The gateway serves only this name,
# and for a numeric host Python would send no SNI at all.
_SERVER_NAME = "localhost"


def _loopback_url(s: str) -> str:
    m = _BASE_URL.fullmatch(s)
    if m is None or not 1 <= int(m[1]) <= 65535:
        raise ValueError
    return s


class _Lanes(WireFixture):
    """Keeps the bytes of every request: the records leave out queries, repeated headers and long bodies."""

    def __init__(self, **options: Any):
        super().__init__(**options)
        self.raw: list[bytes] = []

    def _parse_head(self, head: bytes) -> Any:
        self.raw.append(head)
        return super()._parse_head(head)

    def _read_body(self, conn: Any, headers: dict[str, str]) -> bytes:
        body = super()._read_body(conn, headers)
        self.raw.append(body)
        return body


def _receipt(client: Any, rid: str) -> Any:
    """The receipt once it is complete, or what there is of it after RECEIPT_S: {} if it cannot be read."""
    until = time.monotonic() + RECEIPT_S
    while True:
        receipt: Any = {}
        with contextlib.suppress(Exception):
            receipt = client.get(f"/receipts/{rid}", cast_to=object)
        if receipt.get("completeness") == "complete" or time.monotonic() > until:
            return receipt
        time.sleep(0.2)


def run_peer(base_url: str, token: str, trust_dir: str, ports: dict[str, int], any_lane: bool = False) -> dict[str, Any]:
    """One request, never retried or redirected, and then its receipt. It connects to the host in ``base_url`` with SNI
    ``localhost``; the gateway's certificate must be valid for ``localhost`` and chain to
    ``trust_dir``'s ca.pem. Lane a must answer it, or with ``any_lane`` either one: then the same
    checks are about the lane that got it, and the other one must be untouched."""
    sends: list[str] = []
    responses: list[Any] = []

    def on_request(request: Any) -> None:
        sends.append(request.method)
        request.extensions["sni_hostname"] = _SERVER_NAME  # becomes wrap_socket's server_hostname

    hooks = {"request": [on_request], "response": [responses.append]}
    # Library warnings and logging can quote what the gateway sent. pydantic also shortens it, and a
    # shortened token is not recognised below. So this text is caught and only its presence is reported;
    # "always" keeps an ambient "error" filter from turning it into a reported exception.
    with (contextlib.redirect_stderr(io.StringIO()) as err,
          warnings.catch_warnings(action="always", category=UserWarning),
          _Lanes(lanes=LANES, ports=ports, trust_dir=trust_dir) as fx):
        with sdk_client(base_url, fx.ca_file, api_key=token, event_hooks=hooks, follow_redirects=False) as client:
            seen = run_stream(client)
            sent = len(sends)
            seen["status"] = [r.status_code for r in responses]
            seen["x_telelem_rid"] = [v for r in responses for v in r.headers.get_list("x-telelem-rid")]
            rid = seen["x_telelem_rid"][0] if [bool(_RID.fullmatch(v)) for v in seen["x_telelem_rid"]] == [True] else None
            receipt = _receipt(client, rid) if rid else {}
        settled = fx.wait_settled()
        records = {name: fx.requests(name) for name in LANES}
        lanes = {name: {**fx.counts(name),
                        "authorization_headers": sum("authorization" in r["headers"] for r in records[name])}
                 for name in LANES}
        raw = b"\n".join(fx.raw).decode("latin-1")

    lane, other = ("b", "a") if any_lane and not lanes["a"]["tcp_accepts"] and lanes["b"]["tcp_accepts"] else LANES

    # Where the gateway could have put the credential, reported or not. The parsed records are here
    # as well as the bytes because JSON may escape a "/".
    evidence = json.dumps([seen, receipt, lanes, records, [r.headers.multi_items() for r in responses]]) + raw + err.getvalue()
    checks = {
        "one_send": sent == 1,
        "status_200": seen["status"] == [200],
        "no_exception": seen["exception"] is None,
        "finish_reason_stop": seen["finish_reason"] == "stop",
        f"lane_{lane}_text": seen["content"] == f"Hello from lane {lane}.",
        "one_rid": rid is not None,
        # A dispatch is the permission to send, one for each attempt.
        "receipt": [receipt.get(k) for k in ("request_id", "completeness", "observed_outcome")]
        + [e["deployment_id"] for e in receipt.get("events", []) if e["kind"] == "dispatch"] == [rid, "complete", "done", lane],
        "token_not_echoed": token not in evidence,
        "no_stderr": err.getvalue() == "",
        "settled": settled,
        f"lane_{lane}_one_complete_request": (lanes[lane]["tcp_accepts"], lanes[lane]["by_path"], lanes[lane]["outcomes"])
        == (1, {"POST /v1/chat/completions": 1}, {"complete": 1}),
        f"lane_{other}_untouched": lanes[other]["tcp_accepts"] == 0,
        "no_authorization_upstream": all(ln["authorization_headers"] == 0 for ln in lanes.values()),
    }
    report = {"ok": all(checks.values()), "checks": checks, "lane": lane, "sends": sent, "sdk": seen, "receipt": receipt,
              "lanes": lanes}
    return json.loads(json.dumps(report).replace(token, "<token>"))  # all of it: by_path holds upstream paths


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m telelem_wire.peer", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--trust-dir", required=True, help="ca.pem, server.pem, server.key; read only")
    p.add_argument("--port", action="append", type=_parse_port, required=True, metavar="LANE=PORT",
                   help="give both lanes, a and b")
    p.add_argument("--base-url", type=_loopback_url, required=True, help="the gateway: https://127.0.0.1:PORT[/path]")
    p.add_argument("--token-file", required=True, help="the bearer token, on one line")
    p.add_argument("--any-lane", action="store_true", help="the answer may come from lane b instead, as after a route change")
    a = p.parse_args(argv)
    ports = dict(a.port)
    if len(a.port) != len(LANES) or set(ports) != set(LANES):
        p.error("--port: give a=PORT and b=PORT once each")
    try:
        with open(a.token_file, "rb") as fh:
            token = _TOKEN.fullmatch(fh.read(2048))
    except OSError as e:
        p.error(f"--token-file: {e.strerror}")
    if token is None:  # never show what the file held
        p.error("--token-file: not one line with a bearer token of at least 22 characters")

    # No ambient SDK headers or logging, and no TLS key log. openai is not imported and no TLS context exists yet.
    for name in [n for n in os.environ if n.startswith("OPENAI_") or n == "SSLKEYLOGFILE"]:
        del os.environ[name]
    secret = token[1].decode("ascii")
    try:
        result = run_peer(a.base_url, secret, a.trust_dir, ports, a.any_lane)
    except Exception:
        sys.stderr.write(traceback.format_exc().replace(secret, "<token>"))
        return 1
    print(json.dumps(result, separators=(",", ":")), flush=True)
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
