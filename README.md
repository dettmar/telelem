<p align="center">
  <img src="docs/telelem-logo.png" alt="telelem: resilient token routing" width="480">
</p>

# telelem

[![CI](https://github.com/dettmar/telelem/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/dettmar/telelem/actions/workflows/ci.yml)
[![Security checks](https://github.com/dettmar/telelem/actions/workflows/security.yml/badge.svg?branch=main)](https://github.com/dettmar/telelem/actions/workflows/security.yml)

An LLM gateway in Elixir/OTP that switches deployments only when that is safe, and keeps a receipt of what it did with each request.

> [!IMPORTANT]
> **Status: engineering experiment, not for production.** telelem runs on one machine, on loopback, with synthetic data and throwaway keys. No real provider is supported, and there is no release.
>
> Automated tests cover the parts below, some of them with stand-ins. One of them, `integration/sdk/run`, builds the gateway, starts it with `up` and uses it with the OpenAI SDK. CI runs it.

## What works today

- **Streaming chat completions.** `POST /v1/chat/completions` over HTTPS. The request body is passed on unchanged. CI uses the built gateway with the OpenAI Python SDK 3.52.0.
- **Safe fallback.** One route has two deployments. If the preferred one refuses the connection, or answers the request with a 429 or 503, the gateway can try the other, once, if it is available and there is time and capacity left. After any other failure it does not send a request again that may have reached an upstream, unless the route opted in (next point), and never once an answer has started. A 503 can come from a proxy after the model server already had the request, so both deployments may then carry it out and charge for it. An upstream can prevent the second try with `x-should-retry: false` on its 503.
- **Retry after other failures, off by default.** A route created with `--retry-failures` also tries the other deployment, once, after most other failures before any output reaches the client: a 500, a broken connection or a timeout. **This can bill or execute a request twice:** the first deployment may still be working on it, or may already have generated and billed part of an answer that the client never sees. The [contracts](docs/m2a-contracts.md) list the failures and say how to set it.
- **Backup during a failure.** While the preferred deployment keeps failing, new requests go to the other one. Now and then a live request tries the preferred one, and one complete answer brings traffic back. This changes only where new requests go: it does not repeat one that failed.
- **Kept connections.** After a complete answer, the connections to the client and to the upstream stay open for the next request.
- **Receipts.** Each receipt lists what the gateway did for one request: dispatches, refusals and the outcome.
- **Route changes.** Read, plan and apply from a command line client, MCP tools or a small web page. All three change the same route, and a change based on an old revision is refused. No test runs the web page's script.
- **Separate keys.** The client key sends requests and reads its receipts. The operator key reads and changes the route.

## Quickstart

You need Linux with a local Docker daemon, `git`, `jq`, Python 3 and [`uv`](https://docs.astral.sh/uv/). You need no provider key. Only the clone and the two setup commands use the network.

```sh
git clone https://github.com/dettmar/telelem.git
cd telelem
scripts/setup
(cd fixtures/wire && uv sync --locked)
```

### See how broken streams are handled

```sh
integration/sdk/run
```

This builds the gateway from your last commit and runs the real SDK against it, with scripted upstreams that refuse connections or break off mid-stream. It takes a few minutes, prints every check and names the folder with the evidence.

### Start the sandbox gateway

Build it once, from a clean checkout:

```sh
umask 077
WORK=$HOME/telelem-sandbox; mkdir "$WORK"
OUT=$WORK/artifact DIR=$WORK/sandbox
IMG=$(docker image inspect --format '{{.Id}}' telelem-mix:elixir-1.20.5-otp-28.5.0.8-hex-2.7.0)
scripts/runtime/build --image-id "$IMG" --commit "$(git rev-parse HEAD)" --out "$OUT"
SHA=...   # the "artifact identity" that the build printed
```

Then start it, in the same shell:

```sh
LOG=$WORK/up-1.log
scripts/telelem up --sandbox --dir "$DIR" --out "$OUT" --artifact-sha256 "$SHA" >"$LOG" &
UP=$!
```

It is up when `$LOG` has a line with `"event":"ready"`. The gateway publishes no port, so clients must join its container's network. Continue with [step 2 of the sandbox guide](docs/sandbox.md#2-start) to send a request, read its receipt, change the route and stop the gateway.

## When something goes wrong

For a request that the gateway has accepted, before a stream starts:

| What happened | What the client gets |
| --- | --- |
| The preferred deployment refused a new connection, and the other one is available | The other deployment's answer. If that attempt fails too, a 502, 503 or 504 for the reasons below |
| The preferred deployment refused a new connection, and there is no other to try | 502 |
| The preferred deployment answered with a complete 429 or 503, and the other one is available | The other deployment's answer or error. If the request could not be sent to that one, the first error, as if there had been no second try |
| The preferred deployment keeps failing | Each failed request gets its own answer from this table. After five failures in a row, new requests go to the other deployment, but not on a route with a deadline above 60 seconds. If that one refuses the connection, 502 |
| The last upstream that got the request answered with a complete 429 | 429, with `upstream_status` |
| It answered with another complete response that is not an event stream with status 200 | 502, with the upstream's status in `upstream_status` |
| It recorded a timeout | 504 |
| There is no memory for one more request, no slot is free, or the first attempt could not be started | 503. Without memory or a slot, the request is not sent to an upstream. Without memory, its body is not read either, and the answer has no request ID |
| Another failure, such as an upstream response that broke off, or a kept upstream connection that closed just as the request was sent | 502. The other deployment is not tried, unless the route has `retry_failures` |

If a stream breaks or times out after it has started, the client gets the part that arrived, then a closed connection without `[DONE]`. In the stream experiment, the OpenAI SDK then raises an error.

An answer with `upstream_status` also passes on the upstream's `Retry-After`, but only if it is one whole number of seconds from 0 to 3600. Dates and larger values are dropped. The gateway itself never waits or retries because of it.

By default the OpenAI SDKs can repeat a failed request. If the request may already have reached an upstream, the error answer has the header `x-should-retry: false`, and the SDK does not repeat it. A 429 does not have it if only one deployment was sent the request: whether to repeat that one is up to the client. If both were, it has the header, since each repeat could make two more sends. The header cannot help if the client gets no answer at all, for example because its own timeout ends first. To rule out every automatic repeat, set `max_retries=0`.

A stream carries its request ID in the `x-telelem-rid` header. So does an error answer to a request that can have a receipt. A request refused earlier, for example for its key, has no receipt and no ID.

Read a receipt at `GET /v1/receipts/ID` with the client key. It says whether its own evidence is complete, and never contains message content or keys. Receipts are kept in memory and are gone after a restart. When the store is full, it drops events of finished requests, roughly in the order in which they finished, one by one and not as whole receipts: the `completeness` of such a receipt first becomes `incomplete`, and the receipt is not found once all its events are gone. A request that is still open keeps its events as long as there is a finished one to drop.

The [contracts](docs/m2a-contracts.md) have the exact rules.

## Limits

- **Synthetic use only.** Do not use real provider keys or real data, and do not expose the gateway to a network.
- **Small scope.** One machine, one route, two deployments of the same protocol, streaming answers only.
- **No spending limit.** The gateway does not limit how many requests it sends in all. Before any real provider is connected, that needs its own spending decision.
- **Limits from the machine.** How much the gateway serves at once follows from the memory that its container and the machine have left for it, and from its open files, read once at the start. With `--memory 512m` it is up to 139 streams at a time, with `1g` up to 397. The `ready` event lists all limits and what set them. These figures are calculated from measurements with up to 743 clients that read slowly, the costliest kind measured, and 1,583 that stopped reading. Full loads with the limits that follow from them then passed for memory and refusals in containers of 256 MiB to 4 GiB, with at most about 83 % of the memory in use: on one machine, over loopback, with a scripted upstream, and not for hours ([details](docs/m2a-contracts.md)). Without room for one more, a request gets a 503 at once, and an `at_limit` event says how many were refused, at most once a minute. `--max-streams` replaces the number of streams with your own. Clients beyond the connection limit, a little more than two for each stream, wait without an answer.
- **Time limits.** The sandbox's route gives a request 5 seconds unless its first start says otherwise, and 65 minutes at most. On a route with a deadline above 60 seconds, the upstream may take 10 minutes to the first output and 5 minutes between two outputs; heartbeats do not count. The gateway notices only at its next write that a client has left.
- **Size limits.** A request body may have up to 1 MiB, or 16 MiB on a route with a deadline above 60 seconds. Bodies above 1 MiB can take at most half of the memory for requests, and in a small container the largest one is smaller than 16 MiB. The gateway closes the connection after each of them.
- **A simple rule for the backup.** It does not compare the two deployments, so traffic can stay on a backup that fails more often than the preferred one. Nothing shows yet where new requests go, except the receipts.
- **No usage or cost figures.** Receipts always report usage as `unknown`.
- **No license yet.** You can read the code, but no permission to reuse it has been granted.

## Documentation

- [Sandbox guide](docs/sandbox.md): build, start, use and stop the gateway
- [Contracts](docs/m2a-contracts.md): routes, receipts, error answers and route operations
- [Stream experiment](docs/m1-results.md): what was tested, and what it does not show
- [Roadmap](docs/roadmap.md): proposed work, not shipped features
- [Test runner](docs/runner.md) and [CI and releases](docs/releasing.md)
- [Index for agents](llms.txt)

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) has the setup, the checks to run and what to include in a change.

## Security

Do not report a vulnerability in a public issue. [SECURITY.md](SECURITY.md) explains how to report one privately.
