# Run the sandbox gateway

`scripts/telelem up --sandbox` starts the built gateway on this machine for a synthetic rehearsal. It keeps one route and two throwaway keys between runs.

**Scope.** Use throwaway credentials and synthetic data only. The gateway listens on the loopback of its own container. That container has no other network and publishes no port, so clients must join its network, as shown below. `up` checks neither the data nor whether you may run it: each run needs its own authorization. Running `scripts/telelem start` is that authorization for the run that it starts, within these limits only. A native crash may hand the gateway's memory to this host's crash handler, and trusted host users could observe the process.

**Status: tested in parts.** No automated test follows this guide from start to finish.

- `integration/sdk/run` builds the gateway, starts it with `up`, sends requests and reads receipts with the OpenAI SDK, and stops it. CI runs it. The refusals of `up` are tested only with a stand-in for Docker.
- The same run reads, plans and applies route changes in the built gateway with the operator key, over `/v1/ops`. The MCP tools and the delivery of the web page are tested over TLS in an ordinary test VM, not in the built gateway. `scripts/telelem-ops` is tested only with a stand-in for `curl`.
- No test uses an MCP client. The `mcp` helper below is plain `curl`.
- No test runs the web page's script or the browser command below.

You need Linux with a local Docker daemon, `git`, `jq` and [`uv`](https://docs.astral.sh/uv/). The web page also needs `openssl` and a container image with Chromium. Run every command in one Bash shell, from a clean checkout.

## The short way: start, try, stop

After `scripts/setup` and the `uv sync` of step 1, from a clean checkout:

```sh
scripts/telelem start
scripts/telelem try
scripts/telelem stop
```

`start` builds the last commit if that is not done yet, starts the gateway with `up` and returns when it is ready. Every check of `up` stays. The artifact identity is the one that the build printed: it is kept in the name of the artifact's folder, so nobody copies it, and a changed artifact is refused. `start` never rebuilds a refused one by itself; `start --rebuild` makes a new one and puts the old one aside. It takes the options of `up` below except `--sandbox`, `--dir`, `--out` and `--artifact-sha256`. If the gateway runs already, `start` says so and changes nothing. If `start` is cut off, run it again: finished steps are kept.

`try` sends one request through that gateway with the OpenAI SDK, and shows the answer and its receipt. **No model answers:** the same client plays both upstreams, from a script, and the output says so. It also works after a route change. It succeeds only if the client got the whole answer and a complete receipt has one permission to send, for the deployment that answered. The client alone decides that, and its exit status says it. The receipt alone does not prove that a request arrived there: the upstreams in the client counted that. It uses the client container of step 3 and its ports, so stop upstream lanes of your own first.

`stop` succeeds only if the gateway says that it closed its store. Otherwise it says what a person has to check, and does none of it.

Everything is kept in a private folder for each checkout, `~/.local/state/telelem/checkout-KEY`. Nothing in it is removed, and every commit that you start adds an artifact.

With `--json`, each prints exactly one JSON object on standard output, also after a failure. It then has a `code`, a `message`, a `fix`, and a `next_command` if there is one that is safe to run as it is. To go on with step 3, in place of the variables of steps 1 and 2:

```sh
WORK=$HOME/telelem-sandbox; (umask 077; mkdir -p "$WORK")
S=$(scripts/telelem start --json); get() { jq -r ".$1" <<<"$S"; }
DIR=$(get sandbox_dir) RUN=$(get run_dir) ID=$(get container_id) PORT=$(get port) IMG=$(get image_id) LOG=$(get log)
```

The exit status is 0, 1 if it ran but failed, 2 if it was refused before the gateway started or the request was sent, and 75 if the store is busy. Others are those of `up` (step 5). Tests cover the three commands with a stand-in for Docker; no automated test uses them with the built gateway yet.

## 1. Build once

Only the first two commands use the network.

```sh
scripts/setup
(cd fixtures/wire && uv sync --locked)

umask 077
WORK=$HOME/telelem-sandbox; mkdir "$WORK"
OUT=$WORK/artifact DIR=$WORK/sandbox
IMG=$(docker image inspect --format '{{.Id}}' telelem-mix:elixir-1.20.5-otp-28.5.0.8-hex-2.7.0)
scripts/runtime/build --image-id "$IMG" --commit "$(git rev-parse HEAD)" --out "$OUT"
SHA=...   # the "artifact identity" that the build printed
```

Stay on that commit: `up` refuses if `scripts/` or `lib/` differ from it. `scripts/runtime/README.md` explains the build and the optional `verify`.

## 2. Start

```sh
LOG=$WORK/up-1.log
scripts/telelem up --sandbox --dir "$DIR" --out "$OUT" --artifact-sha256 "$SHA" >"$LOG" &
UP=$!
```

Wait until `$LOG` has a line with `"event":"ready"`. Nothing else means that the gateway is up, and `up` has no deadline of its own. Then set:

```sh
RUN=...    # the "this run" path that up printed
NAME=$(sed -n 's/^container //p' "$RUN/launch")
ID=$(docker container inspect --format '{{.Id}}' "$NAME")
PORT=$(jq -r 'select(.event == "ready").listener_port' "$LOG")
```

| Path | Content |
| --- | --- |
| `$DIR/store` | The route store |
| `$DIR/keys/client-token` | May send requests and read its own receipts. Every route operation is denied |
| `$DIR/keys/operator-token` | May read and change the route, nothing else |
| `$RUN/boot/fixture-ca.pem` | The CA to trust, for this run only |
| `$RUN/peer` | CA, certificate and key for the two upstream lanes, for this run only |
| `$RUN/launch` | Container name, pins and paths, for manual recovery |

The first run creates `$DIR`, whose parent must be a directory that only you can use (mode 700, as `$WORK` is), and provisions route `chat`, revision 1: deployments `a` and `b`, `a` preferred, fallback on refusal, a deadline of 5000 ms, two attempts, no retry after other failures. The gateway expects lane `a` on `127.0.0.1:18443` and lane `b` on `127.0.0.1:18444`, inside its own container network.

**To retry other failures on the other lane too,** add `--retry-failures` to that first `up`. **It can bill or execute a request twice.** Without it, the gateway sends a request to both lanes only if the first one answered 429 or 503. With it, it also does so after most other failures before any output reaches the client, such as a 500, a broken connection or a timeout, when nobody knows whether the first lane is still working on the request, or has already generated and billed part of an answer. It sends at most once to each lane, and never once output has reached the client. It cannot be changed later, on or off: choose a new `--dir`. `read` shows it as `retry_failures`. With the default deadline of 5 seconds a lane that says nothing is not retried, because the time is over by then. `docs/m2a-contracts.md` §2, "Retry after other failures", has the exact list.

**For answers that take longer than 5 seconds,** add `--deadline-ms N` to that first `up`, with `N` up to 3900000 (65 minutes). It is the most time that one request may take. It cannot be changed later: `up` refuses the option for an existing `--dir`, so choose a new one for another deadline. Above 60000 the route is a *long route*: the upstream may take 10 minutes to the first output and 5 minutes between two outputs, and new requests never move to the other lane because of earlier failures. Only a long route takes request bodies above 1 MiB, up to 16 MiB. `docs/m2a-contracts.md` §2, "Time limits" and "Memory for each request", has every limit.

**To choose how much of the machine it may use,** add `--memory 512m` (whole MiB or GiB, as `512m` or `4g`) and `--cpus 0.5` to any `up`. They limit the container of that run. Without `--memory` it gets what the machine has available at that moment, so give one if other programs need memory later. How many streams the gateway serves at once follows from the memory: up to 10 with `256m`, 139 with `512m`, 397 with `1g`. It needs at least `252m` to start. If the machine has less available than you give, it follows from that instead. One more gets a 503 at once, and the client can try again. `jq -c 'select(.event == "at_limit")' "$LOG"` shows how many were refused and by which limit; keep reading the output of `up` while it runs, or send it to a file as here. `jq 'select(.event == "ready").limits' "$LOG"` shows all limits and what set them. With too little memory the gateway does not start, and the `error` event says in `needs_mib` how much would do (`docs/m2a-contracts.md` §2, "Limits from the machine").

**To set the number of streams yourself,** add `--max-streams N` to any `up`. It holds for that run only, and nothing sets it for you. A lower number leaves more memory for each stream and for large bodies. With a higher one, **clients that read slowly or stop reading can make the gateway run out of memory, which kills it.**

## 3. Use it

These helpers start short-lived containers in the gateway's network. The key goes in as a file or on standard input, never as an argument.

```sh
join() { docker run --rm --pull never --log-driver none --network "container:$ID" --read-only \
  --cap-drop ALL --security-opt no-new-privileges --user "$(id -u):$(id -g)" --workdir / \
  --no-healthcheck --mount "type=bind,source=$RUN/boot/fixture-ca.pem,target=/ca.pem,readonly" "$@"; }

PY=$(realpath "$(cd fixtures/wire && uv run --locked --offline python -c 'import sys; print(sys.base_prefix)')")
wire() { join --mount "type=bind,source=$PY,target=/py,readonly" \
  --mount "type=bind,source=$PWD/fixtures/wire/.venv/lib/python3.13/site-packages,target=/site,readonly" \
  --mount "type=bind,source=$PWD/fixtures/wire/src,target=/src,readonly" \
  --mount "type=bind,source=$RUN/peer,target=/peer,readonly" \
  --mount "type=bind,source=$DIR/keys/client-token,target=/client-token,readonly" \
  --entrypoint /usr/bin/env "$IMG" -i PATH=/usr/bin:/bin HOME=/nonexistent LANG=C.UTF-8 \
  PYTHONPATH=/src:/site PYTHONPYCACHEPREFIX=/nonexistent /py/bin/python3.13 -B -s -P "$@"; }

ops() { join --mount "type=bind,source=$PWD/scripts/telelem-ops,target=/telelem-ops,readonly" \
  --mount "type=bind,source=$DIR/keys/operator-token,target=/operator-token,readonly" \
  --entrypoint /telelem-ops "$IMG" --port "$PORT" --cacert /ca.pem --token-file /operator-token "$@"; }

# web KEY_FILE PATH [curl options]
web() { local key=$1 path=$2; shift 2
  { printf 'Authorization: Bearer '; cat -- "$key"; echo; } |
    join -i --entrypoint curl "$IMG" --disable --silent --show-error --http1.1 --noproxy '*' --max-time 30 \
      --cacert /ca.pem --capath /dev/null --resolve "localhost:$PORT:127.0.0.1" --header @- "$@" \
      "https://localhost:$PORT$path"; }

# call FILE COMMAND...: run it once and keep its answer in FILE only if the transfer was complete
call() { local file=$1 rc=0; shift
  rm -f -- "$file"
  "$@" >"$file" || rc=$?
  if ((rc == 0)) && [[ -s $file ]]; then return 0; fi
  rm -f -- "$file"
  echo "no usable answer (exit $rc); if this was an apply, do not repeat it: read back" >&2
  return 1; }
```

Do not pipe `ops`, `web` or `mcp` straight into `jq`. Part of an answer can look like a whole one, and a pipeline reports only the exit status of `jq`. `call` checks the transfer first and throws an unusable answer away.

Clients must use the server name `localhost`; the gateway refuses the TLS handshake for any other name.

### SDK request

```sh
wire -m telelem_wire.peer --trust-dir /peer --port a=18443 --port b=18444 \
  --base-url "https://127.0.0.1:$PORT/v1" --token-file /client-token >"$WORK/peer.json"; echo "exit $?"
jq . "$WORK/peer.json"
```

This starts both lanes, sends one streamed request with the OpenAI SDK, reads its receipt, and stops the lanes. Exit 0 with `"ok": true` means that lane `a` gave the whole answer and that the complete receipt says the same. While `b` is preferred, add `--any-lane`: without it the command exits 1, since its checks are for `a`, and `lanes` shows one request on `b`.

To script a fault such as a refused lane `a`, or to use another client, keep the lanes up in the background instead (`fixtures/wire/README.md` lists the faults):

```sh
wire -m telelem_wire.cli serve --trust-dir /peer --port a=18443 --port b=18444 --fault a=refuse &
web "$DIR/keys/client-token" /v1/chat/completions --include --no-buffer \
  --header 'Content-Type: application/json' \
  --data-raw '{"model":"telelem-wire-model","stream":true,"messages":[{"role":"user","content":"hi"}]}'
```

Unless the route is a long one: after five failed requests in a row on the preferred lane, new requests go straight to the other one, and a later one tries the preferred lane again after 60 seconds at the earliest (`docs/m2a-contracts.md` §2, "Backup while the preferred deployment keeps failing"). To start again at the preferred lane, apply the route once more, unchanged.

Send the request only after the lanes have printed their `telelem-wire/1` line. Stop them with `kill %N`, where `N` is their number in `jobs`.

**With your own client,** send `POST /v1/chat/completions` over HTTP/1.1 with one `Authorization` and one `Content-Length` header, and no `Transfer-Encoding` or `Expect`. The gateway does not parse the body: it passes the bytes on unchanged, and no field in it, `model` included, affects the route or the tenant. The client's headers, its key included, are not passed on. The client can send its next request on the same connection after a complete stream, unless the body was above 1 MiB; after any other answer the gateway closes it (`docs/m2a-contracts.md` §2, "Client connections"). The upstream must answer with a stream, so set `"stream": true` if yours needs it.

**With your own upstream,** listen on those two addresses with the files in `$RUN/peer`. For a complete stream, send:

1. Status 200 over HTTP/1.1 with `Content-Type: text/event-stream` and `Transfer-Encoding: chunked`, without `Content-Length`.
2. Events of one `data:` line with a JSON object, the last of them with the `finish_reason` `stop`, `length`, `tool_calls`, `content_filter` or `function_call`.
3. `data: [DONE]`, then the final empty chunk.

The gateway may send its next request on the same connection. If your upstream does not support that, answer with `Connection: close`. Send nothing on a connection between two requests, and close an idle one after 5 seconds or later: the gateway drops it after 3. To see a refused connection, wait those 3 seconds after the last request, or end the upstream (`docs/m2a-contracts.md` §2, "Upstream connections").

For other answers, see "Truthful termination rules" in `docs/transport-experiment.md`: the gateway uses the upstream reader described there.

### Receipt

```sh
RID=$(jq -r '.sdk.x_telelem_rid[0]' "$WORK/peer.json")
call "$WORK/receipt.json" web "$DIR/keys/client-token" "/v1/receipts/$RID" && jq . "$WORK/receipt.json"
```

A streamed response carries its request ID in the `x-telelem-rid` header. So does an error answer to a request that can have a receipt, such as the 502 when both lanes refuse or the 502 with `"upstream_status":401` when the lane refuses the gateway. `docs/m2a-contracts.md` §2 lists these answers.

A request refused earlier, for example for its key, has no receipt and no ID. If a client lost the ID, the gateway has no way to look it up: only the test process in `integration/m2a/faults/README.md` can list IDs, and only for its own requests.

### Change the route

The CLI, MCP and the web page change the same route with the same operator key, so a change made in one shows in the others. In each one:

1. **Read** the route. Note its revision (`rev`).
2. **Plan** the change against that revision. This writes nothing and returns a `plan_digest`.
3. **Apply** the same change with that digest, once. The revision goes up by one, and requests that arrive later use it.

`preferred` is the only setting that can change, to `a` or `b`. If the route changed after you read it, plan and apply give `conflict` and write nothing: start again from the read.

**If an apply ends without a clear answer, do not repeat it.** That is so if `call` finds no usable answer, or if the answer's `error` is `apply_outcome_unknown`. Read the route and compare `last_plan_digest` with the digest you sent. If they are equal, the change was made. If not, it may still have been made and then replaced by a later one.

The client key gets `denied` for all three operations. `docs/m2a-contracts.md` §4 has the digest format and every result.

### Route, from the CLI

Read, then plan. Each answer is shown only after its transfer was checked:

```sh
A=$WORK/answer.json
call "$A" ops read '{"route_id":"chat"}' && jq . "$A"
REV=$(jq -er 'select(.ok).effective_revision.rev' "$A")

CHANGE=$(jq -cn --argjson rev "$REV" '{route_id: "chat", expected_rev: $rev, preferred: "b"}')
call "$A" ops plan "$CHANGE" && jq . "$A"
DIGEST=$(jq -er 'select(.ok).plan_digest' "$A") || echo "no plan: do not apply" >&2
```

If the plan is what you want, apply it once:

```sh
[[ -n $DIGEST ]] && APPLY=$(jq -ce --arg digest "$DIGEST" '. + {plan_digest: $digest}' <<<"$CHANGE") &&
  call "$A" ops apply "$APPLY" && jq . "$A"
```

`"ok":true` means that the change was made. Without a clear answer, read back. This works for an apply over MCP too:

```sh
call "$A" ops read '{"route_id":"chat"}' && jq --arg sent "$DIGEST" \
  'if .ok then {rev: .effective_revision.rev, sent_plan_is_last: (.last_plan_digest == $sent)} else . end' "$A"
```

The answer has `"ok":true`, or `"ok":false` with an `error`. `ops` prints the HTTP status on standard error. Its exit status is only about the transfer: a `conflict` or `denied` is also exit 0. Exit 2 or 69 means that nothing was sent, and exit 5 that the transfer was incomplete or its outcome is unknown.

### Route, over MCP

The endpoint is `POST /v1/mcp`. It has three tools, `read_route`, `plan_route` and `apply_route`, which take the same fields as the CLI.

```sh
mcp() { local message
  message=$(jq -cn --arg tool "$1" --argjson args "$2" '{jsonrpc: "2.0", id: 1, method: "tools/call",
    params: {name: $tool, arguments: $args, _meta: {"io.modelcontextprotocol/protocolVersion": "2026-07-28",
      "io.modelcontextprotocol/clientCapabilities": {}}}}')
  web "${KEY:-$DIR/keys/operator-token}" /v1/mcp --header 'Content-Type: application/json' \
    --header 'Accept: application/json, text/event-stream' --header 'MCP-Protocol-Version: 2026-07-28' \
    --header 'Mcp-Method: tools/call' --header "Mcp-Name: $1" --data-raw "$message"; }

A=$WORK/answer.json
SHOW='.result.structuredContent // .'
call "$A" mcp read_route '{"route_id":"chat"}' && jq "$SHOW" "$A"
REV=$(jq -er '.result.structuredContent | select(.ok).effective_revision.rev' "$A")

CHANGE=$(jq -cn --argjson rev "$REV" '{route_id: "chat", expected_rev: $rev, preferred: "a"}')
call "$A" mcp plan_route "$CHANGE" && jq "$SHOW" "$A"
DIGEST=$(jq -er '.result.structuredContent | select(.ok).plan_digest' "$A") || echo "no plan: do not apply" >&2
```

Then apply it once. If there is no clear answer, read back as for the CLI.

```sh
[[ -n $DIGEST ]] && APPLY=$(jq -ce --arg digest "$DIGEST" '. + {plan_digest: $digest}' <<<"$CHANGE") &&
  call "$A" mcp apply_route "$APPLY" && jq "$SHOW" "$A"
```

The client key is denied:

```sh
KEY=$DIR/keys/client-token call "$A" mcp read_route '{"route_id":"chat"}' && jq "$SHOW" "$A"
```

`structuredContent` is the same JSON that the CLI prints. Without it, these commands show the whole answer: a message that is not a valid tool call has a JSON-RPC `error` instead of a `result`, and a refused key has only `{"error":"unauthenticated"}`.

To use your own MCP client, run it in the gateway's network, as `join` does. It must speak protocol revision `2026-07-28`, trust only `$RUN/boot/fixture-ca.pem`, connect to `https://localhost:$PORT/v1/mcp` and send the operator key as a bearer token. The endpoint refuses a client that starts with `initialize` (an earlier revision), any request with an `Origin` header, and a message in which an object repeats a member name. `docs/m2a-contracts.md` §4 has a complete request.

### Route, in a browser

The page is `https://localhost:$PORT/v1/ui`, inside the gateway's network. To use it, you need a browser inside the gateway container's network. Do not publish a port or relay one to the host: other processes on the host could then reach the gateway. **This guide does not provide a driver for that browser yet,** so it does not show how to type and click in the page.

**Do not type the operator key into a browser yet.** A browser that gets the key should trust only this run's CA, and this guide does not yet say how to set one up. The two checks below send no key.

The first compares the page with its source in this checkout:

```sh
call "$WORK/ui.html" web /dev/null /v1/ui && cmp "$WORK/ui.html" lib/telelem/ops/ui.html && echo "same page"
```

The second loads it in Chromium, which does not know this run's CA. The option in `EXCEPTION` makes Chromium ignore certificate errors for this run's server key. It only adds that exception: Chromium still trusts all its usual CAs, so this is not a way to trust this run's certificate alone. It works only together with `--user-data-dir`.

```sh
SPKI=$(openssl x509 -in "$RUN/boot/downstream-cert.pem" -noout -pubkey |
  openssl pkey -pubin -outform der | openssl dgst -sha256 -binary | base64)
EXCEPTION=--ignore-certificate-errors-spki-list=$SPKI
```

This loads the page in a container and prints it, nothing more:

```sh
BROWSER_IMG=mcr.microsoft.com/playwright:v1.52.0-noble   # pull it beforehand
docker run --rm --init --pull never --log-driver none --network "container:$ID" --read-only \
  --cap-drop ALL --security-opt no-new-privileges --user "$(id -u):$(id -g)" --workdir /tmp \
  --no-healthcheck --tmpfs /tmp:rw,nosuid,nodev,mode=1777 --env HOME=/tmp --entrypoint /bin/bash "$BROWSER_IMG" \
  -c 'exec /ms-playwright/chromium-*/chrome-linux/chrome "$@"' chrome --headless --no-sandbox \
  --disable-dev-shm-usage --user-data-dir=/tmp/profile "$EXCEPTION" --dump-dom "https://localhost:$PORT/v1/ui"
```

`--no-sandbox` is there because Chromium's own sandbox usually cannot start in such a container. Open nothing but this page with it.

**What the page does,** for when there is a driver and a browser that trusts only this run's CA:

1. Type `chat` as **Route ID** and the content of `$DIR/keys/operator-token` as **Key**. Do not let the browser save the key.
2. Click **Open**. **Result** says `ok`, and the route's settings appear as text. **Effective revision**, **Revision digest** and **Last plan digest** are `rev`, `digest` and `last_plan_digest` in the CLI's answer.
3. Choose a deployment under **Prefer** and click **Plan**. The page shows the proposed revision and the plan digest. Nothing is written yet.
4. Click **Apply**. It sends exactly the plan shown, once. **Result** says `ok` and `Applied.`, and the page shows the new revision.

The page never refreshes, plans again or retries by itself. After a `conflict` or another refusal of an apply, click **Open** again. With the client key, **Result** says `denied`. If the page says that the outcome is unknown, follow the rule above: open the route again and compare the digests.

Close the browser before you stop the gateway.

## 4. Stop, and start again

Finish every client first: a request that is still running after one second turns an orderly stop into exit 1, and so can a client that has connected and not yet sent a request. A connection that is only kept open after a complete answer is closed at once.

```sh
kill -TERM "$UP"; wait "$UP"; echo "exit $?"; jq -c 'select(.event == "stopped")' "$LOG"
```

An orderly stop is exit 0 and a line with `"event":"stopped"` and `"store":"closed"`. That is the last lifecycle event, but an `at_limit` line that was already waiting for a slow reader may follow it, so do not look for it by its place. Ctrl-C (SIGINT) promises nothing.

To start again, repeat step 2 with a new `LOG`. The route and keys stay as they were; the certificates, port, container and `RUN` are new. Compare the route that both runs reported:

```sh
jq -c 'select(.event == "ready").record' "$WORK"/up-*.log
```

Certificates expire after seven days and the gateway does not check that at start, so do not reuse an old `RUN`. Old run directories hold throwaway private keys. `up` never removes them.

## 5. If it does not start

| Exit | Meaning |
| --- | --- |
| 2 | Refused before the gateway started; the message says why |
| 3 | The store refused |
| 5, 6 | A boot input or runtime check refused; `$LOG` or the terminal has the reason |
| 75 | Another writer holds the store, usually another `up`. The route and keys are unchanged; only a new run directory was added |
| other | See `scripts/route-store/launch` |

**"Not a finished sandbox directory".** The first run was interrupted, or a file is missing or readable by others. `up` changes nothing there. Choose a new `--dir`.

**No `ready`, or `up` was killed.** The container may still run and hold the store. Nothing cleans it up for you. Follow "boot-artifact manual recovery" in `scripts/route-store/launch`, using `$RUN/launch`. It acts only on the full container ID after you have checked that the container is yours. If `up` ended before it wrote `$RUN/launch`, look for the names `telelem-up-ID-provision` and `telelem-up-ID-inputs`, where `ID` ends the run directory's name.

**Refused paths.** `--dir` and `--out` must be apart from each other, the checkout, and the product's production paths `/etc/telelem`, `/var/lib/telelem`, `/run/telelem` and `/run/secrets`.

## 6. Start with an edited binding

`up` always writes correct bindings. To test a missing or a disallowed one, stop the gateway, edit a copy of the last run's boot inputs, and start that copy directly:

```sh
EDIT='del(.fixture_targets.b)'                      # b has no binding
# EDIT='.fixture_targets.b.host = "192.0.2.1"'      # b is outside loopback

NEW=$WORK/boot-edited; cp -a "$RUN/boot" "$NEW"
jq -cj "$EDIT" "$RUN/boot/bootstrap.json" >"$NEW/bootstrap.json"
digest() { sha256sum <"$1" | cut -d' ' -f1; }
jq -cj --argjson bytes "$(stat -c %s "$NEW/bootstrap.json")" --arg sha256 "$(digest "$NEW/bootstrap.json")" \
  '.files.bootstrap = {bytes: $bytes, sha256: $sha256}' "$RUN/boot/manifest.json" >"$NEW/manifest.json"

NAME=telelem-edited-$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')
LOG=$WORK/$NAME.log
scripts/route-store/boot-artifact --store "$DIR/store" --boot "$NEW" --out "$OUT" --image-id "$IMG" \
  --commit "$(git rev-parse HEAD)" --artifact-sha256 "$SHA" --boot-sha256 "$(digest "$NEW/manifest.json")" \
  --tenant local --route chat --container-name "$NAME" >"$LOG" &
UP=$!
```

- **Missing binding:** the gateway starts. `b` is not used, so a request fails if `a` refuses it. Set `ID` and `PORT` again as in step 2, without changing `NAME` or `RUN`: the certificates are still the ones in `$RUN`.
- **Outside loopback:** the gateway does not start. It exits 5 with the reason `bootstrap_rejected`. Another loopback address is not refused, because the sandbox allows any loopback target that you enroll.

Remove `$NEW` before you repeat this with another edit.
