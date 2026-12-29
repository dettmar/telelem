"""The pinned OpenAI SDK against the built gateway. `run` starts this in one container in the gateway's network.

The upstream is the repository's own wire fixture (fixtures/wire) with two additions that it lacks: a `length` finish
and a Retry-After header. Both SDK clients are stock: OpenAI and AsyncOpenAI with the SDK's own default HTTP client,
its default limits and idle time, this run's CA as only trust, and no retries unless a case says so.

Prints JSON lines, the last one a summary; `run` checks that all are there. Exit 0: no check failed. The checks compare
with docs/m2a-contracts.md section 2. What the SDK does on its own, and times, are recorded and not judged ("note").

Exact figures are checked only where the contract fixes them: answers, requests sent, receipts, limits, and that a
connection is not used past its idle limit. Whether the next call finds a kept connection is a race on a busy machine: the
gateway and the async SDK each wait at most 100 ms for the other side to finish. So reuse is checked with a margin that
no build without reuse can meet. Two cases need a full gateway within a time limit and may try three times to get there.

All cases use one gateway, and many make lane a fail. The gateway counts such failures, and after enough of them it sends
new requests to b. So before each case the operator applies the route once more, unchanged: a new revision starts at lane a
with nothing counted. Only the case "backup" is about that rule.
"""
import argparse
import asyncio
import json
import os
import signal
import ssl
import sys
import tempfile
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path[:0] = ["/src", "/site"]
import httpx2  # noqa: E402
import openai  # noqa: E402
from telelem_wire import certs  # noqa: E402
from telelem_wire.server import TOOL_ARGS, TOOL_FRAGMENT, WireFixture  # noqa: E402

PORTS = {"a": 18443, "b": 18444}
TOOLS = [{"type": "function", "function": {"name": "get_weather", "parameters": {
    "type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"]}}}]
DEADLINE_S, IDLE_S = 5, 15  # the route's deadline in the sandbox; the gateway's limit for an idle client connection
TRIES = 3
LIMIT_S = 600

failed, total, current = [], 0, ""


def say(**line):
    print(json.dumps(line, default=str), flush=True)


def check(name, want, got, **figures):
    global total
    total += 1
    if want != got:
        failed.append(f"{current}: {name}")
    say(check=name, case=current, ok=want == got, **({"got": got} if want == got else {"want": want, "got": got}), **figures)


def reused(name, connections, calls, least=1):
    """At most half as many connections as calls. Without reuse there is one for each call."""
    n = len(set(connections))
    check(f"{name}: connections are used again", True, least <= n <= calls // 2, connections=n, calls=calls)


def event(delta, finish=None):
    return b"data: " + json.dumps({"id": "chatcmpl-script", "object": "chat.completion.chunk", "created": 1_700_000_000, "model": "check",
                                   "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}).encode() + b"\n\n"


ROLE, HELLO, STOP, DONE = event({"role": "assistant", "content": ""}), event({"content": "Hello"}), event({}, "stop"), b"data: [DONE]\n\n"


class Upstream(WireFixture):
    """The answer repeats the prompt, so a swapped or repeated answer is seen."""

    scripts = {}  # prompt: (the events of its answer, whether the HTTP body then ends as it should)

    def _stream(self, lane, conn, rec, body, spec):
        script = self.scripts.get(body["messages"][0]["content"])
        if not script:
            return super()._stream(lane, conn, rec, body, spec)
        events, whole = script
        self._sse_head(conn, rec)
        for e in events:
            self._chunk(conn, rec, e)
        if whole:
            self._end_chunked(conn, rec)
            self._finish(lane, rec, "complete")
        else:
            self._finish(lane, rec, "fin_truncated")
            self._abort(conn, "fin")
        return whole

    def _script(self, rec, body, spec):
        if not spec.get("tool_call") and spec.get("text"):
            spec = spec | {"text": [body["messages"][0]["content"], " from {lane}"]}
        events = super()._script(rec, body, spec)
        if body.get("max_completion_tokens") == 2:
            events[-1] = events[-1].replace(b'"finish_reason":"stop"', b'"finish_reason":"length"')
        return events

    def holding(self, n):
        """Waits until n requests are held. Only then does release() reach them."""
        return self.wait_for(lambda f: sum(r.phase == "holding" for r in f._records) == n, DEADLINE_S)

    def _resp_head(self, rec, status, extra):
        return super()._resp_head(rec, status, extra + ([("retry-after", "1")] if status == 429 else []))


# ── one SDK call ────────────────────────────────────────────────────────────────────────

class Seen:
    """What the SDK gave its caller for one streamed call."""

    def __init__(self, prompt):
        self.prompt, self.text, self.args, self.finish, self.usage, self.error = prompt, "", "", None, None, None
        self.rid = self.port = self.status = None

    def head(self, response):
        self.status = response.status_code
        rids = response.headers.get_list("x-telelem-rid")
        self.rid = rids[0] if len(rids) == 1 else None
        if self.status == 200:  # the local port names the client's connection; an error answer has closed it
            self.port = response.extensions["network_stream"].get_extra_info("client_addr")[1]

    def chunk(self, c):
        self.usage = c.usage or self.usage
        for choice in c.choices:
            self.text += choice.delta.content or ""
            self.args += "".join(t.function.arguments or "" for t in choice.delta.tool_calls or [])
            self.finish = choice.finish_reason or self.finish

    def fail(self, e):
        cause = e.__cause__ or e.__context__
        self.error = {"type": type(e).__name__, "cause": type(cause).__name__ if cause else None, "message": str(e), "why": str(cause)}
        if isinstance(e, openai.APIStatusError):
            self.head(e.response)
            self.error |= {"status": e.status_code, "code": e.code, "body": e.body,
                           "retry_after": e.response.headers.get("retry-after"),
                           "should_retry": e.response.headers.get("x-should-retry")}

    def right(self, lane="a"):
        return (self.error, self.text, self.finish) == (None, f"{self.prompt} from {lane}", "stop")

    def dump(self):
        return self.__dict__


def ask(prompt, more):
    return {"model": "check", "stream": True, "messages": [{"role": "user", "content": prompt}]} | more


def call(client, prompt, on_chunk=None, **more):
    seen = Seen(prompt)
    try:
        stream = client.chat.completions.create(**ask(prompt, more))
        seen.head(stream.response)
        for c in stream:
            seen.chunk(c)
            if on_chunk:
                on_chunk(seen)
    except openai.OpenAIError as e:
        seen.fail(e)
    return seen


async def acall(client, prompt, **more):
    seen = Seen(prompt)
    try:
        stream = await client.chat.completions.create(**ask(prompt, more))
        seen.head(stream.response)
        async for c in stream:
            seen.chunk(c)
    except openai.OpenAIError as e:
        seen.fail(e)
    return seen


REQUEST = {"Telelem.Wire.Upstream.guarded/1": "attempt", "Telelem.Handoff.init/1": "handoff", "Bandit.DelegatingHandler.init/1": "handler"}


class Node:
    """The fault process (integration/m2a/faults) when it serves instead of the gateway: one command, then one JSON line."""

    def __init__(self, commands, answers):
        self.commands, self.answers = open(commands, "w"), open(answers)
        self.answers.seek(0, os.SEEK_END)

    def processes(self):
        """Live processes of the VM, counted by the function that each was started with."""
        print("processes", file=self.commands, flush=True)
        line, until = "", time.monotonic() + 10
        while not line.endswith("\n"):
            line += self.answers.readline()
            if time.monotonic() > until:
                raise TimeoutError("the node gave no answer")
        return json.loads(line)["processes"]

    def more(self, idle):
        """The processes that are there now and were not in `idle`."""
        return {k: n - idle.get(k, 0) for k, n in self.processes().items() if n > idle.get(k, 0)}

    def gone(self, idle, until):
        """Asks until there are no more than in `idle`, or until the time is up: what the last answer had, and whether it came in time."""
        while True:
            more = self.more(idle)
            in_time = time.monotonic() < until
            if not more or not in_time:
                return [more, in_time]
            time.sleep(0.01)


class Check:
    node = None

    def __init__(self, a, up):
        if a.node_in:
            self.node = Node(a.node_in, a.node_out)
        with open(a.token_file) as f:
            self.key = f.read()
        with open(a.operator_token_file) as f:
            self.operator_key = f.read()
        self.ca, self.port, self.up, self.rids = a.ca, a.port, up, set()
        self.n_slots, self.n_clients = a.slots, a.connections
        self.url = f"https://localhost:{a.port}/v1"
        self.sync = self.client()

    def tls(self, ca=None):
        return ssl.create_default_context(cafile=ca or self.ca)

    def client(self, retries=0, key=None, url=None, ca=None, **http):
        return openai.OpenAI(api_key=key or self.key, base_url=url or self.url, max_retries=retries,
                             http_client=openai.DefaultHttpx2Client(verify=self.tls(ca), trust_env=False, **http))

    def aclient(self, url=None, **http):
        return openai.AsyncOpenAI(api_key=self.key, base_url=url or self.url, max_retries=0,
                                  http_client=openai.DefaultAsyncHttpx2Client(verify=self.tls(), trust_env=False, **http))

    def apply_route(self):
        """Read, plan and apply the route with lane a preferred, as it already is. Raises if any step fails."""
        with httpx2.Client(verify=self.tls(), trust_env=False, headers={"authorization": f"Bearer {self.operator_key}"}) as c:
            def op(verb, **body):
                r = c.post(f"{self.url}/ops/{verb}", json={"route_id": "chat"} | body)
                r.raise_for_status()
                return r.json()
            change = {"expected_rev": op("read")["effective_revision"]["rev"], "preferred": "a"}
            op("apply", **change, plan_digest=op("plan", **change)["plan_digest"])

    # what the upstream saw since `mark`
    def mark(self):
        return len(self.up.requests("a")), len(self.up.requests("b"))

    def since(self, mark, lane="a"):
        self.up.wait_settled(timeout=10)
        return self.up.requests(lane)[mark[lane == "b"]:]

    def receipts(self, seen, outcome, exposure="possible", kinds=("ingress", "dispatch", "commit", "terminal")):
        """Every call has its own ID, and the receipt read with the SDK by that ID says what happened."""
        ids = [s.rid for s in seen]
        check("every answer has one new request ID", True, None not in ids and len(set(ids)) == len(ids) and not self.rids & set(ids))
        self.rids |= set(ids)
        got = {json.dumps(self.receipt(i)) for i in ids if i}
        check("receipts by returned ID", [[200, "complete", outcome, exposure, list(kinds)]], [json.loads(x) for x in sorted(got)])

    def receipt(self, rid):
        until = time.monotonic() + 10
        while True:
            try:
                r = self.sync.get(f"/receipts/{rid}", cast_to=object)
            except openai.APIStatusError as e:
                return [e.status_code]
            if r["request_id"] != rid:
                return ["another request's receipt"]
            if r["completeness"] == "complete" or time.monotonic() > until:
                return [200, r["completeness"], r["observed_outcome"], r["exposure"], [e["kind"] for e in r["events"]]]
            time.sleep(0.05)

    # ── cases ───────────────────────────────────────────────────────────────────────────

    def sequential(self):
        """10 streamed calls after another, with each client, through the gateway and directly to the upstream."""
        mark = self.mark()
        seen = [call(self.sync, f"seq-sync-{i}") for i in range(10)]
        got = self.since(mark)
        check("sync: 10 right answers", 10, sum(s.right() for s in seen))
        check("sync: 10 upstream requests", 10, len(got))
        reused("sync, upstream side", [r["conn_id"] for r in got], 10)
        say(note="sync client connections for 10 calls through the gateway", got=len({s.port for s in seen}))
        self.receipts(seen, "done")

        async def tenfold(client, name):
            async with client as c:
                return [await acall(c, f"{name}-{i}") for i in range(10)]
        mark = self.mark()
        seen = asyncio.run(tenfold(self.aclient(), "seq-async"))
        got = self.since(mark)
        check("async: 10 right answers", 10, sum(s.right() for s in seen))
        check("async: 10 upstream requests", 10, len(got))
        reused("async, client side", [s.port for s in seen], 10)
        reused("async, upstream side", [r["conn_id"] for r in got], 10)
        self.receipts(seen, "done")

        # The control: the same SDK straight to the fixture, which keeps every connection open.
        url = f"https://localhost:{PORTS['a']}/v1"
        with self.client(url=url, key="not-a-key") as c:
            say(note="control: sync client connections for 10 calls directly to the upstream",
                got=len({call(c, f"direct-{i}").port for i in range(10)}))
        direct = openai.AsyncOpenAI(api_key="not-a-key", base_url=url, max_retries=0, http_client=openai.DefaultAsyncHttpx2Client(
            verify=self.tls(), trust_env=False))
        say(note="control: async client connections for 10 calls directly to the upstream",
            got=len({s.port for s in asyncio.run(tenfold(direct, "direct-async"))}))

    def drained(self):
        """The sync client's own raw-line reader reads to the end of the body, so it can keep its connection."""
        ports, whole = set(), 0
        with self.client() as c:
            for i in range(5):
                with c.chat.completions.with_streaming_response.create(**ask(f"raw-{i}", {})) as r:
                    ports.add(r.http_response.extensions["network_stream"].get_extra_info("client_addr")[1])
                    whole += [x for x in r.iter_lines() if x][-1] == "data: [DONE]"
        check("5 whole answers on one connection", [5, 1], [whole, len(ports)])

    def thousand(self):
        """The gateway takes 1,000 requests on one connection and announces the end, on both sides."""
        async def run():
            async with self.aclient() as c:
                return [await acall(c, f"many-{i}") for i in range(1010)]
        mark = self.mark()
        seen = asyncio.run(run())
        got = self.since(mark)
        check("1,010 right answers", 1010, sum(s.right() for s in seen))
        check("1,010 upstream requests", 1010, len(got))
        reused("client side", [s.port for s in seen], 1010, least=2)
        reused("upstream side", [r["conn_id"] for r in got], 1010, least=2)
        self.receipts(seen, "done")

    def concurrent(self):
        """HTTP/1.1 carries one stream at a time, so 8 at once need 8 connections; later rounds can use them again."""
        async def rounds():
            async with self.aclient() as c:
                return [await asyncio.gather(*(acall(c, f"conc-{r}-{i}", max_tokens=64) for i in range(8))) for r in range(5)]
        self.up.set_fault("a", "valid", interval=0.02)  # so that the 8 overlap
        mark = self.mark()
        got = asyncio.run(rounds())
        seen = [s for r in got for s in r]
        reqs = self.since(mark)
        check("async: 40 right answers, none swapped", 40, sum(s.right() for s in seen))
        check("async: 40 upstream requests", 40, len(reqs))
        reused("async, client side", [s.port for s in seen], 40)
        reused("async, upstream side", [r["conn_id"] for r in reqs], 40)
        self.receipts(seen, "done")
        mark = self.mark()
        with ThreadPoolExecutor(8) as pool:
            seen = list(pool.map(lambda i: call(self.sync, f"conc-sync-{i}"), range(40)))
        check("sync, 8 threads: 40 right answers, none swapped", 40, sum(s.right() for s in seen))
        check("sync, 8 threads: 40 upstream requests", 40, len(self.since(mark)))
        self.receipts(seen, "done")

    def idle(self):
        """Pauses past the gateway's upstream limit (3 s), the SDK's own limit (5 s) and the gateway's client limit (15 s)."""
        async def run():
            out = []
            keep = httpx2.Limits(max_connections=1000, max_keepalive_connections=100, keepalive_expiry=60)
            async with self.aclient() as stock, self.aclient(limits=keep) as patient:
                for name, c, pause in (("4 s", stock, 4), ("6 s", stock, 6), ("16.5 s, SDK limit raised to 60 s", patient, 16.5)):
                    mark = self.mark()
                    first = await acall(c, "before")
                    await asyncio.sleep(pause)
                    second = await acall(c, "after")
                    conns = [r["conn_id"] for r in self.since(mark)]
                    out.append((name, [first, second], [len({first.port, second.port}), len(set(conns))]))
            return out
        for name, seen, (client, upstream) in asyncio.run(run()):
            check(f"{name}: both answers right", 2, sum(s.right() for s in seen))
            check(f"{name}: a new upstream connection", 2, upstream)
            if name == "4 s":  # below both limits for the client's connection
                say(note="client connections before and after 4 s", got=client)
            else:
                check(f"{name}: a new client connection", 2, client)
            self.receipts(seen, "done")

    def tool_calls(self):
        self.up.set_fault("a", "valid", tool_call=True)
        s = call(self.sync, "tool", tools=TOOLS)
        check("arguments, finish and no error", [TOOL_ARGS, "tool_calls", None], [s.args, s.finish, s.error])
        self.receipts([s], "done")
        with self.sync.chat.completions.stream(model="check", messages=[{"role": "user", "content": "tool"}], tools=TOOLS) as stream:
            done = stream.get_final_completion().choices[0]
        check("the SDK's stream helper builds the call", ["get_weather", TOOL_ARGS, "tool_calls"],
              [done.message.tool_calls[0].function.name, done.message.tool_calls[0].function.arguments, done.finish_reason])

    def length(self):
        s = call(self.sync, "long", max_completion_tokens=2)
        check("text, finish and no error", ["long from a", "length", None], [s.text, s.finish, s.error])
        self.receipts([s], "done")

    def usage(self):
        s = call(self.sync, "usage", stream_options={"include_usage": True})
        check("right answer with the usage chunk after the finish", [True, 9], [s.right(), s.usage and s.usage.total_tokens])
        self.receipts([s], "done")

    def upstream_errors(self):
        """Both lanes give the same error. After a 429 or 503 the gateway tries b, once."""
        once, twice = ("ingress", "dispatch", "terminal"), ("ingress", "dispatch", "upstream_refused", "dispatch", "terminal")
        for status, sent, kinds, want in (
                (500, [1, 0], once, ["InternalServerError", 502, "upstream_error", 500, None, "false"]),
                (429, [1, 1], twice, ["RateLimitError", 429, "upstream_rate_limited", 429, "1", "false"]),
                (503, [1, 1], twice, ["InternalServerError", 502, "upstream_error", 503, None, "false"])):
            for lane in PORTS:
                self.up.set_fault(lane, "status", code=status, message="upstream text")
            mark = self.mark()
            s = call(self.sync, f"status-{status}")
            e = s.error or {}
            check(f"{status}: type, status, code, upstream_status, Retry-After, x-should-retry", want,
                  [e.get("type"), e.get("status"), e.get("code"), (e.get("body") or {}).get("upstream_status"), e.get("retry_after"),
                   e.get("should_retry")])
            check(f"{status}: sent to a and to b, no upstream text", [*sent, False],
                  [len(self.since(mark)), len(self.since(mark, "b")), "upstream text" in json.dumps(e)])
            say(note=f"{status}: message the user sees", got=e.get("message"))
            self.receipts([s], "failed", kinds=kinds)
        self.up.set_fault("b", "valid")
        self.apply_route()  # so that these failures of a do not add up to a move to b
        for status in (429, 503):
            self.up.set_fault("a", "status", code=status)
            mark = self.mark()
            s = call(self.sync, f"served-{status}")
            check(f"{status} from a only: the right answer from b", True, s.right("b"))
            check(f"{status} from a only: sent once to each", [1, 1], [len(self.since(mark)), len(self.since(mark, "b"))])
            self.receipts([s], "done", kinds=(*twice[:-1], "commit", "terminal"))
        self.up.set_fault("a", "valid")
        check("the next call works", True, call(self.sync, "after errors").right())

    def default_retries(self):
        """The SDK's default is 2 retries. It repeats a 429 that only one lane can have got the request for, and nothing else that may
        have been sent. So one call makes at most two sends if both lanes always refuse, and not six."""
        with self.client(retries=openai.DEFAULT_MAX_RETRIES) as c:
            for status, error in ((429, "RateLimitError"), (503, "InternalServerError")):
                for lane in PORTS:
                    self.up.set_fault(lane, "status", code=status)
                mark = self.mark()
                s = call(c, f"both-{status}")
                check(f"{status} from both, always: the error at once, 1 send to each", [error, 1, 1],
                      [(s.error or {}).get("type"), len(self.since(mark)), len(self.since(mark, "b"))])
            self.up.set_fault("a", "valid")
            self.up.set_fault("b", "refuse")
            time.sleep(4.5)  # past the idle limit of kept upstream connections, which still work
            self.up.queue_faults("a", [{"kind": "status", "code": 429}])
            mark, start = self.mark(), time.monotonic()
            s = call(c, "retry-429")
            waited = time.monotonic() - start
            check("429 then valid, and b refuses the connection: right answer after Retry-After, 2 sends to a, none to b", [True, True, 2, 0],
                  [s.right(), waited >= 1, len(self.since(mark)), len(self.since(mark, "b"))])
            self.up.set_fault("b", "valid")
            self.up.set_fault("a", "status", code=500)
            mark = self.mark()
            s = call(c, "retry-500")
            check("500: the error at once, 1 send", ["InternalServerError", 1], [(s.error or {}).get("type"), len(self.since(mark))])

    def retry_failures(self):
        """Only on a route with `retry_failures`: the other failures before any output reaches the client go to b too, once, and so
        can be carried out and paid for twice. Never once the client has output, and never a third time, whatever the SDK's own two retries do."""
        kinds = ("ingress", "dispatch", "attempt_failed", "dispatch", "commit", "terminal")
        self.up.scripts |= {"broken from both": ([ROLE], False), "cut after output": ([ROLE, HELLO], False)}
        with self.client(retries=openai.DEFAULT_MAX_RETRIES) as c:
            for status in (500, 401):
                self.up.set_fault("a", "status", code=status)
                mark = self.mark()
                s = call(c, f"served-{status}")
                check(f"{status} from a only: the right answer from b, sent once to each", [True, 1, 1],
                      [s.right("b"), len(self.since(mark)), len(self.since(mark, "b"))])
                self.receipts([s], "done", kinds=kinds)
            for lane in PORTS:
                self.up.set_fault(lane, "status", code=500)
            mark = self.mark()
            s = call(c, "500 from both")
            check("500 from both, always: the error at once, sent once to each", ["InternalServerError", "false", 1, 1],
                  [(s.error or {}).get("type"), (s.error or {}).get("should_retry"), len(self.since(mark)), len(self.since(mark, "b"))])
            self.receipts([s], "failed", kinds=(*kinds[:4], "terminal"))
            for lane in PORTS:
                self.up.set_fault(lane, "valid")
            self.apply_route()  # so that these failures of a do not add up to a move to b
            for prompt, error, sent in (("broken from both", "InternalServerError", [1, 1]), ("cut after output", "APIConnectionError", [1, 0])):
                mark = self.mark()
                s = call(c, prompt)
                check(f"{prompt}: the error, and what was sent", [error, *sent],
                      [(s.error or {}).get("type"), len(self.since(mark)), len(self.since(mark, "b"))])

    def cut_stream(self):
        """The upstream breaks off once the SDK has the fragment. Any sooner, and a reset could overtake it."""
        def cut(seen):
            if seen.args:
                self.up.holding(1)
                self.up.release(lane="a")
        for close, cause in (("rst", "a reset"), ("fin", "a close")):
            self.up.set_fault("a", "reset_after_tool_fragment", close=close, hold=True)
            mark = self.mark()
            s = call(self.sync, f"cut-{close}", on_chunk=cut, tools=TOOLS)
            check(f"{cause} after a tool fragment: the fragment, then an exception", [TOOL_FRAGMENT, None, "APIConnectionError"],
                  [s.args, s.finish, (s.error or {}).get("type")])
            check(f"{cause}: sent once, not to b", [1, 0], [len(self.since(mark)), len(self.since(mark, "b"))])
            say(note=f"{cause}: cause below the SDK's exception", got=(s.error or {}).get("cause"))
            self.receipts([s], "incomplete")

        # Without the wait the reset may overtake the fragment, and even the first output. It is never a success or a retry.
        self.up.set_fault("a", "reset_after_tool_fragment", close="rst")
        mark = self.mark()
        s = call(self.sync, "cut at once", tools=TOOLS)
        e = s.error or {}
        path = "nothing committed" if e.get("status") == 502 else "committed, then cut" if e.get("type") == "APIConnectionError" else None
        check("a reset at once: an error, whichever comes first", [True, None], [path is not None and TOOL_FRAGMENT.startswith(s.args), s.finish])
        check("a reset at once: sent once, not to b", [1, 0], [len(self.since(mark)), len(self.since(mark, "b"))])
        say(note="a reset at once: what came first", got=[path, s.args])
        self.up.set_fault("a", "valid")
        check("the next call works", True, call(self.sync, "after cut").right())

    def endings(self):
        """An answer is complete only with a finish reason, exactly [DONE] and the end of the HTTP body. The SDK stops at any data that
        starts with [DONE] and takes it for a success, so the gateway must keep back every one that it does not accept."""
        error = b'data: {"error": {"message": "scripted upstream error", "type": "server_error"}}\n\n'
        for name, events, whole, want, outcome in (
                ("control, a whole answer", [HELLO, STOP, DONE], True, [None, "Hello", "stop"], "done"),
                ("[DONE], then a cut", [HELLO, STOP, DONE], False, ["APIConnectionError", "Hello", "stop"], "incomplete"),
                ("[DONE] with more behind it", [HELLO, STOP, b"data: [DONE]junk\n\n"], True, ["APIConnectionError", "Hello", "stop"], "incomplete"),
                ("[DONE] without a finish reason", [HELLO, DONE], True, ["APIConnectionError", "Hello", None], "incomplete"),
                ("an error event, then [DONE]", [HELLO, error, DONE], True, ["APIError", "Hello", None], "incomplete"),
                ("an error event before any text", [error, DONE], True, ["InternalServerError", "", None], "failed")):
            self.up.scripts[name] = ([ROLE] + events, whole)
            mark = self.mark()
            s = call(self.sync, name)
            e = s.error or {}
            check(f"{name}: exception, text, finish", want, [e.get("type"), s.text, s.finish])
            check(f"{name}: sent once, not to b", [1, 0], [len(self.since(mark)), len(self.since(mark, "b"))])
            if want[0] == "APIError":
                check(f"{name}: the SDK has the upstream's message", "scripted upstream error", e.get("message"))
            if outcome == "failed":
                check(f"{name}: status", 502, e.get("status"))
                self.receipts([s], outcome, kinds=("ingress", "dispatch", "terminal"))
            else:
                self.receipts([s], outcome)

    def left(self, name, mark, seen, start, bound=3000, idle=None):
        """The upstream sees the close soon after `start`, when the client left. The receipt says incomplete. With `idle`, the node's
        processes before the request, no process of the request is left by then either."""
        ok = self.up.wait_for(lambda f: f.requests("a")[mark[0]:] and f.requests("a")[-1]["outcome"] is not None, 10)
        took = round((time.monotonic() - start) * 1000)
        check(f"{name}: the upstream sees the close within {bound} ms", [True, ["client_closed"], True],
              [ok, [r["outcome"] for r in self.up.requests("a")[mark[0]:]], took < bound])
        say(note=f"{name}: ms from cancel to the upstream's close", got=took)
        if idle:
            check(f"{name}: attempt, handoff, handler and every other process of the request are gone within {bound} ms", [{}, True],
                  self.node.gone(idle, start + bound / 1000))
        self.receipts([seen], "incomplete")

    def slow_reader(self):
        """The SDK stops reading. The gateway holds only so much, so it stops reading too, and the upstream stands still in the middle of
        its answer. Then the SDK closes the stream, and both sides end, well before the route's deadline could end them."""
        pieces, size = 400, 30_000
        idle = self.node and self.node.processes()
        self.up.scripts["slow"] = ([ROLE] + [event({"content": "x" * size})] * pieces + [STOP, DONE], True)
        mark, start, s = self.mark(), time.monotonic(), Seen("slow")
        stream = self.sync.chat.completions.create(**ask("slow", {}))
        s.head(stream.response)
        for _ in range(3):
            next(stream)
        sent, since = -1, start
        while (now := time.monotonic()) - since < 1 and now - start < DEADLINE_S - 1:
            if (n := self.up.requests("a")[mark[0]]["body_bytes_sent"]) != sent:
                sent, since = n, now
            time.sleep(0.05)
        check("the upstream stands still for 1 s in the middle of its answer", [True, True], [now - since >= 1, 0 < sent < pieces * size],
              sent=sent, planned=pieces * size)
        if idle:
            more = self.node.more(idle)
            check("meanwhile the request has one attempt, one handoff and one handler", dict.fromkeys(REQUEST.values(), 1),
                  {what: more.get(function) for function, what in REQUEST.items()}, all=more)
        closing = time.monotonic()
        stream.close()
        self.left("stream.close() of a reader that had stopped", mark, s, closing, bound=1000, idle=idle)
        check("before the deadline, and nothing to b", [True, 0], [closing + 1 - start < DEADLINE_S, len(self.since(mark, "b"))])
        check("the next call works", True, call(self.sync, "after slow").right())

    def trust(self):
        """A certificate from another CA, on either side: no request goes over that connection, and none goes to b instead."""
        with tempfile.TemporaryDirectory(dir="/dev/shm") as d:  # nothing else here can be written to
            other = certs.generate(Path(d))
            mark = self.mark()
            with self.client(ca=other.ca_file) as c:
                e = call(c, "untrusted gateway").error or {}
            check("a client that trusts another CA refuses the gateway", ["APIConnectionError", True],
                  [e.get("type"), "CERTIFICATE_VERIFY_FAILED" in e.get("why", "")])
            check("nothing was sent for it", [0, 0], [len(self.since(mark)), len(self.since(mark, "b"))])

            time.sleep(4.5)  # past the idle limit of kept upstream connections, which need no new handshake
            self.up.reset_counts()
            wrong = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            wrong.load_cert_chain(other.cert_file, other.key_file)
            wrong.set_alpn_protocols(["http/1.1"])
            right, self.up._ssl = self.up._ssl, wrong
            try:
                s = call(self.sync, "untrusted upstream")
                self.up.wait_counter("a", "tls_failed", 1)
            finally:
                self.up._ssl = right
        a, b = self.up.counts("a"), self.up.counts("b")
        check("an upstream with a certificate from another CA: a 502", ["InternalServerError", 502],
              [(s.error or {}).get("type"), (s.error or {}).get("status")])
        check("one failed handshake with a, no request, no connection to b", [1, 1, 0, 0],
              [a["tcp_accepts"], a["tls_failed"], a["requests"], b["tcp_accepts"]])
        self.receipts([s], "failed", exposure="none", kinds=("ingress", "terminal"))
        check("the next call works", True, call(self.sync, "after trust").right())

    def cancel(self):
        """The gateway notices a client that left at its next write, or at the route's 5 s deadline if the upstream is silent
        (docs/transport-experiment.md). So the upstream's close comes at once in the first case and late in the second."""
        def closed(name, **bound):
            mark, s = self.mark(), Seen("cancel")
            stream = self.sync.chat.completions.create(**ask("cancel", {}))
            s.head(stream.response)
            next(stream), next(stream)
            start = time.monotonic()
            stream.close()
            self.left(name, mark, s, start, **bound)
        self.up.set_fault("a", "stall", after_events=2)
        closed("sync stream.close(), silent upstream", bound=8000)
        self.up.set_fault("a", "slow", events=40, interval=0.1)
        closed("sync stream.close(), text every 100 ms")

        async def run():
            async with self.aclient() as c:
                got, s = asyncio.Event(), Seen("cancel")

                async def read():
                    stream = await c.chat.completions.create(**ask("cancel", {}))
                    s.head(stream.response)
                    async for x in stream:
                        s.chunk(x)
                        if s.text:
                            got.set()
                task = asyncio.create_task(read())
                await asyncio.wait_for(got.wait(), 4)
                start = time.monotonic()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                return s, start, task.cancelled()
        mark = self.mark()
        s, start, was = asyncio.run(run())
        check("async task.cancel(): the task ends as cancelled", True, was)
        self.left("async task.cancel(), text every 100 ms", mark, s, start)
        self.up.set_fault("a", "valid")
        check("the next call works", True, call(self.sync, "after cancel").right())

    def refusals(self):
        """Cheap answers that an SDK user meets early."""
        with self.client(key="x" * 43) as c:
            e = call(c, "bad key").error or {}
        check("wrong key", ["AuthenticationError", 401], [e.get("type"), e.get("status")])
        try:
            self.sync.get("/receipts/no-such-id", cast_to=object)
            got = None
        except openai.OpenAIError as e:
            got = type(e).__name__
        check("unknown receipt", "NotFoundError", got)
        s = call(self.sync, "not streamed", stream=False)
        e = s.error or {}
        check("stream=False: a 502 that names the upstream's 200", ["InternalServerError", "upstream_error", 200],
              [e.get("type"), e.get("code"), (e.get("body") or {}).get("upstream_status")])

    def fallback(self):
        self.up.set_fault("a", "refuse")
        time.sleep(4.5)  # past the idle limit of kept upstream connections, which still work
        s = call(self.sync, "refused")
        check("lane a refuses: the answer comes from b", True, s.right("b"))
        self.up.wait_settled(timeout=10)
        a, b = self.up.counts("a"), self.up.counts("b")
        check("nothing arrived at a, one request at b", [0, 0, 1], [a["tcp_accepts"], a["requests"], b["requests"]])
        self.receipts([s], "done", kinds=("ingress", "connect_refused", "dispatch", "commit", "terminal"))

    def backup(self):
        """Five failures of lane a in a row, and new calls go to b. A failed call stays failed, and nothing is sent twice, also
        with the SDK's default retries. Errors that say nothing about the lane do not count."""
        def once(name, calls, mark, lanes):
            got = [(r["body"]["messages"][0]["content"], lane) for lane in PORTS for r in self.since(mark, lane)]
            where = dict(got)
            check(f"{name}: each sent exactly once, over both lanes", {s.prompt: 1 for s in calls}, dict(Counter(p for p, _ in got)))
            check(f"{name}: calls by lane", lanes, dict(Counter(where.values())))
            events = {s.prompt: self.sync.get(f"/receipts/{s.rid}", cast_to=object)["events"] for s in calls}
            check(f"{name}: each receipt names the lane that got it", where,
                  {p: ",".join(e["deployment_id"] for e in es if e["kind"] == "dispatch") for p, es in events.items()})

        with self.client(retries=openai.DEFAULT_MAX_RETRIES) as c:
            self.up.set_fault("a", "status", code=400)
            mark = self.mark()
            once("ten 400s", [call(c, f"backup-400-{i}") for i in range(10)], mark, {"a": 10})

            self.up.set_fault("a", "status", code=500)
            mark = self.mark()
            lost = [call(c, f"backup-500-{i}") for i in range(5)]
            check("five 500s: each an error for its call", [["InternalServerError", 500]] * 5,
                  [[(s.error or {}).get("type"), ((s.error or {}).get("body") or {}).get("upstream_status")] for s in lost])
            served = [call(c, f"backup-served-{i}") for i in range(10)]
            check("then ten right answers from b", 10, sum(s.right("b") for s in served))
            once("the five 500s and the ten after them", lost + served, mark, {"a": 5, "b": 10})

            self.up.set_fault("a", "valid")
            self.apply_route()
            check("the route applied again: back to a", True, call(c, "backup-applied").right())

    def slots(self):
        """As many streams at once as the gateway has memory for, by its "ready" event, then one more. All of it must fit
        into the route's deadline."""
        slots = self.n_slots

        async def run():
            async with self.aclient() as c:
                for attempt in range(TRIES):
                    self.up.set_fault("a", "stall", after_events=2)
                    mark, start = self.mark(), time.monotonic()
                    tasks = [asyncio.create_task(acall(c, f"slot-{i}")) for i in range(slots)]
                    full = await asyncio.to_thread(self.up.holding, slots)
                    extra = await acall(c, "one too many")
                    self.up.set_fault("a", "valid")
                    await asyncio.to_thread(self.up.release, lane="a")
                    held = await asyncio.gather(*tasks)
                    took = round(time.monotonic() - start, 1)
                    say(note="seconds for all of them, of the 5 s they have", got=took, all_held=full, streams=slots)
                    if full and took < DEADLINE_S - 0.5:
                        break
                    await asyncio.sleep(1)
                return mark, held, extra, await acall(c, "after")
        mark, held, extra, after = asyncio.run(run())
        e = extra.error or {}
        # Refused before its body was read and before it became a request with an ID.
        check("one call more: type, status, code, x-should-retry, request ID", ["InternalServerError", 503, None, None, None],
              [e.get("type"), e.get("status"), e.get("code"), e.get("should_retry"), extra.rid])
        say(note="one call more: message the user sees", got=e.get("message"))
        check("the others end right, and so does the next call", [slots, True], [sum(s.right() for s in held), after.right()])
        check("the upstream never got that call", slots + 1, len(self.since(mark)))
        self.receipts(held + [after], "done")

    def connections(self):
        """More client connections than the gateway serves, idle and without a request, then an SDK call. All of it must
        fit into the gateway's idle limit. The SDK's default connect timeout is 5 s."""
        clients = self.n_clients

        async def run():
            for attempt in range(TRIES):
                ctx, writers, start = self.tls(), [], time.monotonic()

                async def connect():
                    _, w = await asyncio.open_connection("127.0.0.1", self.port, ssl=ctx, server_hostname="localhost", ssl_handshake_timeout=30)
                    writers.append(w)
                tasks = [asyncio.create_task(connect()) for _ in range(clients + 40)]
                while len(writers) < clients and time.monotonic() - start < 7:
                    await asyncio.sleep(0.05)
                opened = round(time.monotonic() - start, 1)
                await asyncio.sleep(1)  # so that one more would show
                served = len(writers)
                async with self.aclient() as c:
                    s = await acall(c, "no room")
                took = round(time.monotonic() - start, 1)
                say(note="seconds to open the connections, and in all", got=[opened, took], connections=clients)
                for t in tasks:
                    t.cancel()
                for w in writers:
                    w.close()
                await asyncio.gather(*tasks, *(w.wait_closed() for w in writers), return_exceptions=True)
                await asyncio.sleep(1)
                if served >= clients and took < IDLE_S - 0.5:
                    break
            return served, s
        served, s = asyncio.run(run())
        check("connections served at once", clients, served)
        check("one more SDK call: no answer, a timeout", "APITimeoutError", (s.error or {}).get("type"))
        check("with the others gone, a call works", True, call(self.sync, "room again").right())


CASES = ("sequential", "drained", "thousand", "concurrent", "idle", "tool_calls", "length", "usage", "upstream_errors", "default_retries",
         "cut_stream", "endings", "slow_reader", "trust", "cancel", "refusals", "fallback", "backup", "slots", "connections")
OPT_IN = ("retry_failures",)  # only by name: they need a route that was made with that setting


def main():
    global current
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--ca", required=True)
    ap.add_argument("--trust-dir", required=True)
    ap.add_argument("--token-file", required=True)
    ap.add_argument("--operator-token-file", required=True)
    ap.add_argument("--slots", type=int, help="limits.slots of the gateway's \"ready\" event")
    ap.add_argument("--connections", type=int, help="limits.connections of the same")
    ap.add_argument("--node-in", help="the fault process serves; its commands go here")
    ap.add_argument("--node-out", help="and its answers come here")
    ap.add_argument("--only", choices=CASES + OPT_IN, action="append")
    a = ap.parse_args()
    signal.signal(signal.SIGTERM, lambda *_: os._exit(143))  # as PID 1 the default action is ignored
    timer = threading.Timer(LIMIT_S, os._exit, (124,))
    timer.daemon = True
    timer.start()
    say(event="start", python=sys.version.split()[0], openai=openai.__version__, httpx2=httpx2.__version__, openssl=ssl.OPENSSL_VERSION)
    with Upstream(ports=PORTS, trust_dir=a.trust_dir, max_hold=20) as up:
        c = Check(a, up)
        for current in a.only or CASES:
            up.wait_settled(timeout=10)
            up.reset_counts()
            for lane in PORTS:
                up.set_fault(lane, "valid")
            start = time.monotonic()
            try:
                c.apply_route()
                getattr(c, current)()
            except Exception as e:  # a case that breaks does not stop the others
                say(broke=type(e).__name__, at=[f.tb_lineno for f in tracebacks(e)], text=str(e)[:300])
                check("the case ran to its end", True, False)
            say(case=current, seconds=round(time.monotonic() - start, 1))
    say(event="end", checks=total, failed=failed)
    sys.stdout.flush()
    os._exit(1 if failed else 0)


def tracebacks(e):
    tb = e.__traceback__
    while tb:
        yield tb
        tb = tb.tb_next


if __name__ == "__main__":
    main()
