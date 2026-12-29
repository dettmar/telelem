# M2a fault process

`node.exs` serves the same code as the gateway, behind the same TLS listener, and also takes commands on standard input. Use it only for acceptance rows that need a part killed or internal state read. Every other row runs on the built gateway (`docs/sandbox.md`).

**Scope.** Throwaway credentials and synthetic data only, on the loopback of a container without another network. Each run needs its own authorization.

**Status.** `test/telelem/serve/fault_node_test.exs` covers the commands. `integration/sdk/run` starts the node in a container, on the modules of the built artifact, and asks for `processes` around a client that stopped reading. The container commands below, and running the node under a tracer, have not been tried.

## Commands

One command per line. The node answers each with one JSON object on one line, in order. `{"error":"refused"}` means that the command is unknown or not possible now.

| Command | Answer | Row |
| --- | --- | --- |
| `grants` | Current authority and incarnation, unit counts, and every live grant and the newest 64 finished ones (`INCARNATION.SEQUENCE`) with state and owner. `folded` counts the older finished grants; their units stay in the unit counts. `available_units` is `"infinity"`: the gateway counts dispatched units and limits none | A1–A4 |
| `kill-authority` | The killed pid, the reason in its `:DOWN`, the successor's pid and incarnation | A1–A4 |
| `old-grants` | Offers every listed grant of an earlier incarnation to the current authority; `refused` is its reason, or `null` if it was accepted | A4 |
| `attach-observer` | Attaches the optional observer. There is none until then | A5 |
| `observer` | How many observations of each kind it has received | A5, control |
| `kill-observer` | The killed pid and the reason in its `:DOWN` | A5 |
| `kill-coordinator` | Kills the one live coordinator, a request's only evidence writer. If there is not exactly one, it kills nothing and says how many there are | Producer death |
| `pause-store`, `resume-store` | Stops and restarts the receipts store's work. Receipt reads fail while it is paused | Pending overflow |
| `store` | Pending events, the limit and the loss counters. It answers while the store is paused | Pending overflow |
| `receipt-ids` | Tenant and request ID of every receipt that the store has evidence for, oldest first, and nothing else of it. It answers while the store is paused | A1 |
| `connections` | How many client connections are open, idle ones included | Connection reuse |
| `holder` | How many upstream connections the holder has, by state (`idle`, `offered`, `lent`, `closing`), or `null` without a holder, and how many files the whole process has open | Upstream connection reuse |
| `kill-holder` | The killed pid and the reason in its `:DOWN`. Its supervisor starts another, at most three times in 60 seconds. Losing it costs no request | Upstream connection reuse |
| `break-connection` | Makes the next bytes on the one open client connection crash the process that holds it. If there is not exactly one, it breaks nothing and says how many there are | Crash output |
| `processes` | How many live processes each function started | One receipts store |
| `second-receipt` | Writes one complete receipt for tenant `second` and returns its request ID | Tenant isolation |
| `stop` | An orderly stop, then exit 0. Finish every client and resume the store first | |

End of input halts the node with status 5. A failed step prints `{"event":"failed"}` with a line number of `node.exs` and exits 2.

## Rows

- **A1, A2.** Hold the lane before its headers (A1) or after its first event (A2). Then `grants`, `kill-authority`, and `grants` again until `active` is 0. The dispatched grant must be `unresolved`, with its units still in `encumbered_units`.
- **A1, finding the receipt.** The client's 502 has the request's ID in `x-telelem-rid`. Check it against the node:
  1. With no other request running, note `receipt-ids`.
  2. Send the one A1 request. When the lane holds it, ask again. There must be exactly one new entry, with tenant `local`; any other number voids the row.
  3. Kill the authority and let the client's request end. `receipt-ids` must be the same as in 2, and the new entry must be the ID in the 502.
  4. Read that ID with the client's own key at `/v1/receipts/ID`. Expect `authority_down`, outcome `failed` and exposure `possible`. The node's answer is only the address, not evidence of the outcome.

  Control: after an ordinary request, the newest entry is the `x-telelem-rid` of its response.
- **A3.** `kill-authority` after the client's normal end, then read the receipt again.
- **A4.** One ordinary request, then `grants` and `old-grants`.
- **A5.** `attach-observer`, then one request. `observer` must show `owner_down`; without that control the row is void. Then `kill-observer` while a stream is held, and let the stream finish.
- **Producer death.** `kill-coordinator` while a stream is held. The receipt must have no terminal.
- **Pending overflow.** `pause-store`, then serial requests until `store` shows `pending` equal to `max_pending` and `overflow` above 0. A request leaves four events, so 257 are enough. Then `resume-store` and read the receipts.
- **Tenant isolation.** `second-receipt`. Each token must read its own receipt, or the row is void. The other tenant's receipt and a missing one must be the same 404 in both directions, apart from the `date` header.

Kill the authority at most three times in five seconds. One more ends the instance, as in the gateway; the answer is then `no_successor`.

## Start

Follow `docs/sandbox.md` through its step 3, stop the gateway, and keep that shell: the node uses the same store and boot inputs, and takes no store lock. Build the test environment in this checkout once with `MIX_ENV=test scripts/mix compile`.

```sh
SECOND=$WORK/second-token
head -c 32 /dev/urandom | base64 | tr '+/' '-_' | tr -d '=\n' >"$SECOND"
sha() { sha256sum <"$1" | cut -d' ' -f1; }

NAME=telelem-faults-$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')
LOG=$WORK/$NAME.log; mkfifo "$WORK/$NAME.in"
docker run --rm -i --pull never --log-driver none --name "$NAME" --network none --read-only \
  --cap-drop ALL --security-opt no-new-privileges --user "$(id -u):$(id -g)" --workdir / \
  --no-healthcheck --tmpfs /tmp:rw,nosuid,nodev,size=64m,mode=1777 --env HOME=/tmp \
  --env ERL_CRASH_DUMP_SECONDS=0 --env ERL_INETRC=/work/scripts/route-store/inetrc \
  --mount "type=bind,source=$PWD,target=/work,readonly" \
  --mount "type=bind,source=$RUN/boot,target=/sbx/boot,readonly" \
  --mount "type=bind,source=$DIR/store,target=/sbx/store" \
  --entrypoint /bin/bash "$IMG" -c '
    lib=$(dirname "$(elixir -e "IO.write(:code.lib_dir(:elixir))")")
    exec timeout -s KILL 1800 erl -noshell -boot no_dot_erlang -config /work/scripts/runtime/sys.config \
      -pa "$lib"/{elixir,logger,eex}/ebin /work/_build/test/lib/*/ebin \
      -eval "{ok,_}=application:ensure_all_started(elixir),
        [F,S,M,T]=[list_to_binary(A)||A<-init:get_plain_arguments()],
        '\''Elixir.Code'\'':require_file(F),
        '\''Elixir.Telelem.Integration.FaultNode'\'':main(S,M,T)." \
      -extra /work/integration/m2a/faults/node.exs /sbx "$@"
  ' node "$(sha "$RUN/boot/manifest.json")" "$(sha "$SECOND")" <"$WORK/$NAME.in" >"$LOG" &
exec 8>"$WORK/$NAME.in"
node() { echo "$1" >&8; }
```

Wait until `$LOG` has the `ready` line, then set the two values that the helpers of `docs/sandbox.md` use. `web "$SECOND" /v1/receipts/ID` reads as the second tenant.

```sh
ID=$(docker container inspect --format '{{.Id}}' "$NAME")
PORT=$(jq -r 'select(.event == "ready").port' "$LOG")
node grants; tail -n 1 "$LOG"
```

For the file and network audit, put the tracer that `integration/m2a/isolation/run` sets up in front of `erl`, with its positive control. The trace then also shows this process compiling `node.exs` and three files of `scripts/route-store`, which the gateway does not do.

That script runs a copy of the host's `strace` through its own loader, with this prefix before the traced command:

```sh
/opt/strace/LOADER --library-path /opt/strace /opt/strace/strace \
  -f -ff -qq -yy -s 256 -e trace=%file,%network -e signal=none -o TRACE
```

- `/opt/strace` is a read-only mount of the bundle that the script leaves in `integration/m2a/isolation/_run/STAMP/strace`. `LOADER` is the `ld-linux` file in it.
- `TRACE` is a path in a writable mount. Each traced process gets its own file, `TRACE.PID`.
- In the command above, the prefix goes between `timeout -s KILL 1800` and `erl`, and `docker run` needs those two mounts as well.
- The positive control is the script's `fs-control` step: known accesses, traced with the same options in the same container before the subject starts.

**What the node checks.** It checks the boot inputs as the gateway does, but not its own mounts or environment, which the gateway does check. So extra mounts outside `/sbx/boot` and extra environment values are not refused, and a missing `ERL_INETRC` is not noticed. The boot directory must hold exactly the files that its manifest names, and the manifest itself. An edited copy, made as in `docs/sandbox.md` §6, can take its place: mount the copy at `/sbx/boot` and pass the SHA-256 of its `manifest.json`.

## Limits

- Started as above, it runs this checkout's code, not the artifact's bytes. Pin the commit in the report. In `integration/sdk/run` only `node.exs` itself is from the checkout.
- `receipt-ids` reads the store's own state, which the gateway does not offer. A receipt whose events were all evicted is no longer listed.
- Its command loop replaces the foreground loop, so the gateway's own handling of a lost part is not shown here. Component tests cover that.
- It accepts one more key than the gateway: the second tenant's, which may only read receipts. The second tenant's receipt is written by this process, not by a served request.
- Its final check before the listener opens is `Diagnostics.check/0`, not the full runtime gate.
- `down` is the reason that this process's own monitor saw. That the instance saw the loss too is shown by the successor and its incarnation.
- A command acts when it arrives, not at a chosen instruction. The exact orders around a loss are component tests:

| Order | Test |
| --- | --- |
| A1 before headers, A2 after commit, A3 with the coordinator still alive | `test/telelem/serve/fallback_test.exs` |
| Generated event orders around authority loss, the terminal and the write | `test/telelem/handoff_schedule_test.exs` |
| A writer's death right before and right after publication, and a full pending table | `test/telelem/receipts/store_test.exs` |
| Store loss during a request | `test/telelem/handoff_receipts_test.exs` |
