# M2a day-zero contracts

These are boundary stubs, not a launch promise. Scope: one native `POST /v1/chat/completions` stream, one node, two same-protocol deployments. Use the M1 chunked HTTP/1.1 terminal rules and pinned Python SDK `openai==3.52.0`, `max_retries=0`. No new dependencies or network access needed for the first assignments. The orchestrator owns this contract and resolves changes at the day-two review.

## 1. Route revision

```text
RouteRevision {route_id: Id, rev: positive integer, deployments: [Id, Id],
               preferred: Id, fallback_on_refusal: boolean,
               deadline_ms: positive integer, max_attempts: 1 | 2,
               retry_failures: boolean, digest: hex SHA-256}
select(revision, eligible: set<Id>, monotonic_now_ms) -> Plan | NoEligibleDeployment
Plan {rev, digest, primary: Id, backup: Id | none, absolute_deadline_ms, max_attempts}
```

Example: `chat, rev 1, [a,b], preferred a, true, 5000ms, 2` with both lanes eligible selects `a`, with `b` available only after `a` refused: a positively proved pre-send refusal, or a complete 429 or 503 (§2, "One try at the backup after an upstream's refusal"), or, only with `retry_failures: true`, another failure before any output reaches the client (§2, "Retry after other failures"). Select once per ingress; no reselection after an ambiguous send or commit. While `a` keeps failing, the ordinary composition can narrow that one plan to `b` alone, when the body has been read and before anything is sent (§2, "Backup while the preferred deployment keeps failing"). The runtime rechecks deadline, remaining attempt budget and the pinned authority before dispatch. Authority loss fences an open committed stream as incomplete and never refunds dispatched exposure. An already recorded valid terminal stays terminal. Digest input is the ordered, version-prefixed list of the revision fields shown above (except the digest), encoded as compact UTF-8 JSON; restrict IDs to ASCII `[a-zA-Z0-9_-]{1,64}`. Keep selection independent of transport, store and global clock.

Use the literal prefix `telelem.route_revision.v1`. `retry_failures` is `false` unless given, and is `true` only with `max_attempts: 2` and `fallback_on_refusal: true`. With `false` it is not in the digest input, so digests and stores from before the field stay valid. With `true` the prefix is `telelem.route_revision.v2` and `true` is the last element. Like every field but `rev`, `preferred` and `digest`, it never changes once the route is created. Ignore eligibility IDs outside the revision. If the preferred lane is ineligible, the eligible alternate is the initial primary (not a fallback). A backup requires both lanes, refusal permission and a configured budget of two; `Plan.max_attempts` is the effective budget (one when there is no backup). `Revision.with_preferred/2` builds a validated revision successor without a store dependency. An explicit apply advances `rev` once even when the preferred lane is unchanged.

Keep the selector free of socket and worker PIDs. The coordinator binds the plan to grants and attempts locally; one attempt owns its socket for as long as its request runs, and nothing else reads, writes or closes that socket meanwhile. Between two requests a connection may be kept, under the rules in §2, "Upstream connections" (D-034). Deployment IDs identify destinations, not model identity. These seams preserve future placement and multi-model policy options without adding a hop, migration or fusion to M2a.

## 2. Receipt event

```text
Event {tenant_id: Id, request_id: Id, route_rev: positive integer,
       attempt: 0 | 1 | 2, deployment_id: Id | none, at_ms: monotonic integer,
       kind: ingress | dispatch | connect_refused | upstream_refused | attempt_failed |
             commit | terminal | authority_down,
       outcome: none | done | incomplete | failed, exposure: none | possible | unknown}
```

Example: `{tenant_id: local, request_id: r1, route_rev: 1, attempt: 1, deployment_id: a, at_ms: 12, kind: connect_refused, outcome: none, exposure: none}`. No free-form messages, bodies, headers, secrets, URLs, or external identifiers. Use bounded admission to the evidence queue **before** enqueueing; ceilings: 65,536 pending events, 524,288 retained events, 512 bytes canonical encoding per event. They are fixed in source, for synthetic loopback runs. The ordinary composition's store has two pending and 16 retained events for each slot, but at least 1,024 and 32,768 ("Limits from the machine" below). A store started without options keeps smaller defaults (256 pending, 1,024 retained), and serving refuses a store above any ceiling. These bound event storage, not VM allocation. Producers must not wait on a full evidence queue. Overflow drops evidence, not the inference request; record a fixed-size global loss indicator/counter, and when data may be missing mark receipts incomplete and absent usage `unknown`. Never infer success from an absent event. Receipt lookup requires the authenticated tenant; allow only matching tenant and request ID. The M1 `Recorder` stays in the reference harness, never on the M2a serving path. Observe through receipts, external fixture counters and, only if necessary, a bounded opt-in observer attached outside serving code and disabled by default.

**Canonical encoding.** The 512-byte ceiling applies to this encoding of an event: a compact UTF-8 JSON array of the literal prefix `telelem.receipt.event/1` and then the nine `Event` fields, in the order shown above. `route_rev`, `attempt` and `at_ms` are numbers and the other fields are strings, except that a `deployment_id` of `none` is `null`, since a deployment may itself be named `none`. The example above encodes as:

```json
["telelem.receipt.event/1","local","r1",1,1,"a",12,"connect_refused","none","none"]
```

**Producer death and read semantics.** Admission and publication must be one atomic operation: no reserve-then-send window or event-per-write mailbox. The serving coordinator is the sole ordered writer for each request and emits the decisions it owns, including dispatch, commit and terminal. No second process may complete a dead coordinator's evidence or reuse its request ID. If a live coordinator can't record an event, it must mark the gap before it can publish a later terminal; if it dies before doing so, no later terminal can imply completeness. Test these cases independently before integration. Retention evicts the events of finished requests first, each request's oldest event first. A request counts as finished once a sweep of the store has retained its terminal or found its coordinator dead, and as open until then. An open request loses events only if no request that counts as finished has any left, so a long stream keeps its first events however many requests pass meanwhile. Requests that count as finished by their terminal go in the order of the sweeps that first retained it, so their receipts age from their end. Best effort are the order within one sweep and the place of a request whose coordinator was found dead before its terminal was retained; that can also be one that ended normally, if the sweep missed the terminal because it was published meanwhile. A request that has lost all its retained events is forgotten. If that sweep missed an event of it, the next sweep takes that event in like one of a new request: the receipt may be found again if the event survives eviction, never complete, and requests that finished later can lose events first. A completed request normally leaves four events and one refused at admission two, so many refusals push out other finished receipts sooner; loss degrades evidence and fully evicted receipts are not found.

The coordinator assigns consecutive per-request sequence numbers starting at one (ingress), consuming a number even if publication fails. Sequence is internal publication metadata, not an extra public event field. Read evidence in sequence order, not storage scan order; a missing number, duplicate, or a record after the terminal makes evidence incomplete.

**Coordinator events (TEL-013, opt-in, one primary).** `Telelem.Handoff` publishes only with `coordinator_grant` and `terminal_ack: true`, through one writer it opens itself. Right before opening it, the coordinator checks once, by ETS reads only, that its handle is exactly the canonical one in the binding descriptor of the store pid pinned by trusted setup (never derived from the handle), and that the store's actual mode is the request's and its actual limits are within the ceilings above; otherwise it refuses to start. If that store later exits, records drop; the coordinator never rebinds. Request-level events (`ingress`, `authority_down`, `terminal`) carry `attempt: 0, deployment_id: none`; attempt events (`dispatch`, `commit`) carry `attempt: 1` and the primary. Order: `ingress` at start; `connect_refused` (exposure `none`) when an accepted refusal closes the attempt; `dispatch` right after the single send permission; one `commit`; `authority_down` only while no outcome is reached (also after terminal authorization, before the write acknowledgement); `terminal` once, before the requester is told the outcome. `done` means only a timely local marker-write acknowledgement. `dispatch` and `commit` have exposure `possible`; `ingress` has `none`; `authority_down` and `terminal` have `possible` exactly when the permission was released (not from the ledger or publication). `connect_refused` is never inferred: it needs the attempt's explicit `Handoff.refused/2` (a connect that ended in exactly `ECONNREFUSED`) **and** the coordinator's own proof that it never requested a send permission for that attempt. A publication fault stops this request's evidence without a terminal; nothing is published on abnormal exit. Publication never gates the request.

**Refusal backup (opt-in per route revision, accepted by the ordinary composition).** `coordinator_grant: {:refusal_backup, units}` with `attempts: [:primary, :backup]` lets the coordinator open one backup after such a proved refusal of the primary, before the shared deadline. (The next two paragraphs have the other ways to it.) It cancels the primary's never-authorized grant, then tells the requester `{:fallback, :backup}`. Only a new connection can be refused: a kept one that turns out to be dead never opens the backup by itself. The backup makes its own reservation and needs its own send permission. Its attempt events carry `attempt: 2` and the backup's deployment. A crash, cancel, admission refusal or authority loss ends the request without a backup. So does a timeout, a TLS failure or, but for a complete 429 or 503, anything after a permission request, unless the route has `retry_failures`; a refused backup ends it too. Ingress accepts a two-attempt fallback revision only when its trusted configuration says `max_attempts: 2`; it then pins both targets from the one selection, and the backup dials exactly the deployment the receipt metadata names as the backup. The ordinary composition says `max_attempts: 2`; a revision with one attempt and no fallback gets one attempt there, as before. That composition's limit is fixed in source, for synthetic loopback runs only: 128 slots, so at most 128 slot-holding attempts at once. The number of dispatches in the VM's life is counted, one unit per dispatched attempt, and not limited. So nothing here limits spending: a real provider needs its own spending decision before it is connected. A request that finds no free slot is refused at admission (503) at once, with nothing sent upstream; nothing is queued. A refused primary returns its unit and slot before the backup asks for its own. When every other slot is taken, another request can get that slot first: the backup is then refused, and the call ends with the same 503 and nothing sent, or, if the primary had not been refused its connection but failed in another way, with that failure's answer. A dispatched attempt keeps its unit whatever its outcome: nothing there settles, reconciles or refunds it. The count is volatile: a new VM starts from zero and knows nothing of an earlier one's exposure. The slot is free again only when the attempt's owner process has exited, which can be shortly after the client has its whole response; until then it counts against the 128. The requester launches the prepared backup once, in its own process, blocked for at most `min(activation_ms, time left to the deadline)`. No backup byte can exist before that launch ends, so it delays no downstream write; before the first write, a client disconnect is noticed at the latest at the deadline plus `stream_grace_ms`, as without a fallback. After a refused connect, a backup launch that reports that it ran out of time is answered 504; any other failed launch of the backup is 502.

**One try at the backup after an upstream's refusal (ordinary composition, D-074, D-075).** For a request with a backup, the coordinator also opens it when the primary's upstream refused the request itself. So one request can be sent twice, **at most once to each deployment and never a third time**.

- *What is a refusal.* A complete final answer, its body included, with status 429, or with status 503 unless it has the header `x-should-retry: false`. The body does not matter: JSON, HTML, a proxy's plain text and an empty one are the same. A body without a length that ends with the connection counts as complete, because nobody can tell. An answer that breaks off does not count, nor does any other status, a timeout, a broken connection or an error event. Those end the request, unless the route opted in (next paragraph).
- *It is the upstream's word, not proof.* A proxy can answer 503 after the model server behind it already had the request; Envoy's `upstream connect error or disconnect/reset before headers` is one such text. **Then both deployments may carry the request out, and both may charge for it.** This is accepted, because a narrower rule would leave many overloaded deployments without the second try. An upstream that knows better can send `x-should-retry: false` with its 503.
- *Never after output.* A refusal is an answer without a stream, so nothing of an answer has reached the client or been held back by then.
- *One deadline.* Both attempts share the request's deadline, and none is opened at or after it. The gateway waits for no `Retry-After`. The first connection is closed and its slot given back before the backup asks for a slot. The first unit stays spent, so such a request costs two.
- *If the backup never gets permission to send,* because no slot is left, its connection fails, it cannot be started, the time is over or the authority is lost, the client gets the first deployment's error, as if there had been no second try.
- *No backup* means one attempt, as before: on a route with `max_attempts: 1`, while only one deployment is bound, and while the rule below sends new requests to the backup. The gateway never sends a request to the same deployment again.
- *Receipts.* `upstream_refused` (attempt 1, exposure `possible`) is recorded only when a refusal opens the backup. Every `dispatch` of attempt 2 follows exactly one `connect_refused`, `upstream_refused` or `attempt_failed` of attempt 1. `attempt_failed` is recorded only on a route that opted in (next paragraph).

*Known limits.* A backup that stays silent makes a fast refusal slow: up to 30 seconds without a byte, and on a long route up to 10 minutes. A client that left is noticed only at the first write, so the second send can be for nobody. On a kept connection (sandbox targets only) a 429 or 503 that nobody asked for is taken for the answer, and so can cause a second send.

**Retry after other failures (`retry_failures`, opt-in per route, off by default, D-074).** On a route with this setting, the one try at the backup also follows other failures of the first attempt before any output reaches the client.

> **This can bill or execute a request twice.** After a timeout or a broken connection nobody knows whether the first deployment is still working on the request, or has finished it. It may already have generated and billed part of an answer, or all of it, that the gateway got only in part and threw away. The gateway sends it to the other one all the same. Both can then run it, with every effect that it has, and both can charge for it. The gateway cannot detect that, undo it or refund it. Use it only where a second run is acceptable.

*How to set it.* Only when the route is created, and never afterwards: no route operation changes it, and `read`, the MCP tools and the operator page show it.

- *Sandbox:* `scripts/telelem up --sandbox ... --retry-failures`, on the first run with a new `--dir`. Later runs keep it, and refuse the option.
- *Provisioning by hand:* `scripts/route-store/provision ... --retry-failures true`. Without the option it is `false`.

| The first attempt, before any output reaches the client | Without `retry_failures` | With it |
| --- | --- | --- |
| A refused connect; a complete 429; a complete 503 without `x-should-retry: false` | Backup | Backup |
| A complete 503 with `x-should-retry: false` | No | Backup |
| Any other complete 5xx, a 408 or a 401, whatever its headers | No | Backup |
| A broken connection, an answer that breaks off, a kept connection that turns out to be dead | No | Backup |
| A connection that breaks while a part of the request has not left the gateway yet, and no status was read | No | No. An answer such as a 413 can be lost with it |
| A timeout, a failed send or a broken connection, when a part of an answer is there that the gateway has not read, whatever its status, or whose head is incomplete without a 5xx, 429, 408 or 401, or that is no HTTP | No | No, as a precaution: it can be an answer about the request |
| An error event, or a stream that the gateway cannot use | No | Backup |
| A timeout | No | Backup, but not on a long route |
| A failed connect other than a refusal: the gateway's connect returned an error, for example a timeout, TLS, or a connection that was gone before its socket options were set. This error decides, not when the upstream closed or whether it had sent an answer by then | No | Backup, on a long route too. Nothing was sent to the first |
| Any other status, such as 400, 404, 413 or 422, or a 200 that is no event stream, **also if the rest of that answer breaks off or times out, or if it came before the whole request was sent** | No | No. The request is the problem |
| An event or a held start of a stream above the size limits | No | No, as a precaution (below) |
| The request's deadline, a client that is gone, a lost authority, no slot for the first attempt | No | No |

- *Never more than two sends,* at most one to each deployment, and none once output has reached the client.
- *Partial answers.* "No output reached the client" does not mean that the upstream wrote none. One whole output event ("What starts the response" below) rules out a second send, even if the client has not got it yet. **An event that breaks off, even one that lacks only its final blank line, or that the gateway cannot read, is thrown away, and the request can be sent again,** although a model may have written and billed that text. An event or a held start above the size limits could be treated in the same way. It is not retried as a precaution, because so much unread data is most likely output.
- *`x-should-retry: false` from the upstream* keeps a 503 out of the default rule only. On a route that opted in, its owner has accepted a second run, and the header is about asking that upstream again.
- *Time.* Both attempts share the one deadline. A silent upstream is given up after 30 seconds, so **on a route with a deadline of 30 seconds or less, as the sandbox's 5 seconds, a silent upstream leaves no time for a backup**, and the request ends with the timeout. On a route that is not a long one, a send that times out while the upstream says nothing can be followed by the backup too, even with bytes of the request still queued in the gateway.
- *Long routes.* A timeout there comes after 10 minutes or more. The client may have given up and sent the request again itself by then, so no backup follows.
- *What the client gets* follows the rules for a refusal: the backup's answer or error if the backup was sent the request, else the first attempt's error. *The cost* is the same too: a second unit, and one failure of the preferred deployment for the rule below, whatever the backup does.
- *Receipts.* `attempt_failed` (attempt 1) comes before the backup's `dispatch`. Its exposure is `possible`, or `none` if the first attempt never had permission to send. It does not say what failed.

**Backup while the preferred deployment keeps failing (ordinary composition, D-058).** For a revision that allows a backup, and only if both lanes are bound, the gateway chooses each new request's first deployment by how the earlier ones ended. It chooses once, when the request's body has been read and before anything is sent. **This rule never sends a request again:** one that fails still fails, but for the one try at the backup above.

- *Leaving.* A failure of the preferred deployment adds 6 points and a first output removes 1, between 0 and 25. At 25, so after five failures in a row, new requests go straight to the backup. Such a request has one attempt: if the backup refuses the connection too, the request ends with a 502 and nothing sent.
- *Coming back.* While away, one live request at a time is a trial of the preferred deployment: at the earliest 60 seconds after the move or after the last failed trial, and at most one request in ten. One complete answer brings all new requests back. A trial costs its client what any request to that deployment costs; if the connection or the request is refused, the backup can serve it, and the trial has failed.
- *A backup that does not deliver.* New requests also go back when the first ten chosen since its last complete answer have all ended without one. Ten chosen without any first output have the same effect after 30 seconds, and until then further requests go to the preferred deployment. After that, the next move needs one complete trial answer from the backup.
- *One verdict for each request.* When a refusal or another failure opens the backup, that is a failure of the preferred deployment, also if the backup then completes. What the backup does with that request counts for nothing.
- *What counts as a failure.* A refused connect; no usable stream with an upstream status of 5xx, 429, 408 or 401, with a timeout, or for another reason on the upstream side; and a stream that breaks off before the deadline. Every other ending says nothing about the deployment: other statuses, a client that went away, no free slot, a lost authority. A request whose body is too large, breaks off or never arrives ends before this choice, so it is neither a trial nor one of the ten.
- *Route changes.* Every `apply` starts again at the preferred deployment with everything cleared, also if `preferred` stays the same. A request that is pinned to an older revision is not counted.
- *Many requests at once, and loss.* The state is one fixed-size record in memory, with no list of requests. Each request reads and changes it by itself, in one atomic step that succeeds only if no other request changed it in between; else it reads again. So the limits above hold exactly, no request waits for a process, and nothing queues. After 100 lost races in a row, the request goes to the preferred deployment first and is not counted, or its report is dropped. If the record is lost, every request goes to the preferred deployment first until the gateway is restarted. No event says so.
- *Receipts* name the deployment that got the send permission, as always. So the first and only `dispatch` can name the deployment that is not preferred. The receipt does not say whether that was because of this rule or because the other lane was not bound. No operation shows yet where new requests go.

*Known limits.* The rule does not compare the two deployments: if the preferred one fails some requests and the backup fails more but still completes some, traffic stays on the worse one between trials. That a backup starts answers but never completes them is known only when they end; all requests chosen until then are lost. Slow but correct answers are not noticed. This is for synthetic loopback runs only. Before any real provider is connected, the first of these limits must be solved and the rule needs a route setting of its own.

*Not on long routes.* On a route with a deadline above 60 seconds this rule is off, and such a request changes nothing in its state (D-062). The rule was simulated only with answers of seconds. One complete answer ends a trial, and on a long route that can take most of an hour. A wait for a first output that is normal there would also count against the backup. The backup after a refused connect or a 429 or 503 stays. So while the preferred deployment refuses, every request on a long route makes two calls.

**Time limits (ordinary composition, D-062).** Every phase of a request has its own limit, and the whole request ends at the route's `deadline_ms`, counted from its arrival. A route with a `deadline_ms` above 60,000 is a **long route**. Only the deadline says so; there is no other setting, and no route operation can change it.

| Phase | Other routes | Long routes |
| --- | --- | --- |
| Reading the client's body, before a slot is taken | Until the deadline | 60 seconds |
| Sending the request upstream | 30 seconds | 30 seconds |
| Until the first output | 30 seconds without any byte | 10 minutes from the start of sending |
| After it | 30 seconds without any byte | 5 minutes without output |
| One write to the client, at most 16 KiB unless one event is larger | 30 seconds | 30 seconds |
| The whole request | `deadline_ms` | `deadline_ms`, at most 65 minutes |

- *Output* on a long route is what starts a response (below, "What starts the response"). Comment lines, events without output, a part of an event and `[DONE]` do not extend a limit. So an upstream that sends only heartbeats is ended like a silent one. Comments that come after the first output are still passed on.
- *A slow client.* The 5 minutes stand still while the gateway does not read from the upstream because the client has yet to take events that are there. They do not if an unfinished part of the upstream's own answer is what stops the reading.
- *What the client gets.* A body that takes too long: 408, with nothing sent upstream. A limit on the upstream before the response starts: 504, with `x-should-retry: false` if the request may have been sent. After the start: a cut stream, and the receipt says `incomplete`. Nothing is sent again after a limit, and no backup is opened, except on a route with `retry_failures` that is not a long one ("Retry after other failures" above).
- *Sending* is over when the kernel has taken the whole request, whether or not the upstream reads it. Nothing that the upstream sends meanwhile extends this limit. With a body above 1 MiB, a success needs more ("A completed answer" below).

*Known limits.* A dead upstream is noticed later on a long route. So is a client that leaves: the gateway notices it at its next write, so the slot and the upstream's work can go on for up to 10 minutes before the first output, and up to 5 minutes after it. A stop of the gateway cuts every open answer after about a second, however long it has been running. On other routes, the time to read the client's body counts toward the deadline, so a client that sends slowly can leave the upstream too little time, and that timeout can count as a failure of the deployment in the rule above (D-064). This must be decided before any real provider is connected.

**Limits from the machine (ordinary composition, D-080, D-081, D-082).** The gateway has no fixed number of streams. Once, before it opens the store, it reads what its container or machine has and works out every limit from that. `Telelem.Serve.Sizing` has the formulas and the measurements behind them.

| Read | From |
| --- | --- |
| Memory | The most that the gateway can have at that moment, with what it has already. That is the lowest of: for each cgroup limit that it can see, its own and those above, the limit less what others use there; and what the machine has available besides |
| Open files | The soft limit. The entry script first raises it to the hard one, at most 65,536 |
| CPUs | Reported only. Too little CPU makes streams slower; it refuses none |

| Limit | Value |
| --- | --- |
| Memory for all requests together | 85 % of the memory, less what the gateway itself needs: its private memory at the start plus 32 MiB, at least 200 MiB |
| Slots: attempts at once | As many as fit into that at 1,728 KiB each, or fewer if the open files allow fewer |
| Client connections | Two for each slot and 64 more, in four equal groups |
| Upstream connections kept between requests | One for every four slots, at least 16 |
| All bodies above 1 MiB together | Half of the memory for requests, at 4.5 times their size |
| The largest body on a long route | 16 MiB, or what that half allows if it is less |

For a container with nothing else in it, on a machine that has that much available:

| Memory of the container | Slots | Largest body |
| --- | --- | --- |
| 256 MiB | 10 | about 2 MiB |
| 512 MiB | 139 | 16 MiB |
| 1 GiB | 397 | 16 MiB |
| 2 GiB | 913 | 16 MiB |
| 4 GiB | 1,944 | 16 MiB |

- *These are the most.* One MiB less can cost a slot, so a start can have one or a few fewer. The number that counts is `slots` in the `ready` event.
- *What others use* is all that is charged to a cgroup, less the file cache that the kernel can drop at once, less what the gateway has itself. Files in a tmpfs, and cache that is not written yet, count as used. With 512 MiB of which others use 300, the gateway does not start, and with 1 GiB it has 246 slots.
- *`--memory` is the most that the container may have, not a promise.* The same rule applies to it: if the machine has less available, the gateway sizes itself by that and says `memory_from` `machine`.

- *1,728 KiB is for the costliest client that was measured*, not the ordinary one: a stream whose client reads 10 tokens a second takes about 0.33 MiB. The costliest measured is a client that reads slowly, at half the pace of an upstream that sends events of 60 KB. With only such clients, 113 in 512 MiB and 743 in 2 GiB, one more stream took 1,542 KiB, and up to 1,578 at the end of the 99 % interval. An idle client connection (76 KiB) and the receipt events that are kept (19 KiB) for each slot come on top: 1,673 KiB, rounded up to the next 64. Clients that stop reading altogether, with the same events, need less: 1,274 KiB by the same rule, measured with up to 1,583 in 4 GiB. For this figure, slow clients were not measured above 2 GiB. The table is calculated from the 1,728.
- *Full loads with these numbers passed for memory and refusals* (commit `7174166`, five starts for each size): 256, 258, 512, 1,024, 2,048 and 4,096 MiB, with 10, 11, 139, 397, 913 and 1,944 slots. The highest memory was about 83 % of the limit, and each request without room got its 503. There were nine loads, one after the other, among them clients that stop reading and clients that read slowly. Not all ran in every size: 258 MiB had only those two, and 4 GiB those two and requests of 19 KB. All this was on one machine, over loopback, with a scripted upstream, and says nothing about speed. Streams of hours are not measured. The 15 % that are left out are for that.
- *An operator can give another number of slots* with `--max-streams N`, 1 to 99,999, for one run. Nothing sets one by default. It replaces the number worked out above, lower or higher, and what follows from the slots follows from it. The memory for all requests together stays the same, so with a higher number each stream is only charged its part of that. **Then many clients that read slowly or stop reading at once can use more memory than there is, and the kernel ends the gateway.** What is above the number is refused like a request without memory (next section). It does not get around the least box: a container too small for 8 slots is still refused, and so is a number that needs more open files than there are.
- *The `ready` event has all of them* in `limits`, with `slots_set_by` `memory`, `open_files` or `max_streams`. With `memory_from` `cgroup`, `limit_kib` is the limit, `others_kib` what others use of it, and `memory_kib` the rest, which is what the gateway can have. With `machine`, `limit_kib` is `null`. They do not change while the gateway runs.
- *Too small.* With fewer than 8 slots the gateway does not start: exit 6, `memory_too_small` or `open_files_too_few`, with what would be enough in `needs_mib` or `needs_open_files`. A container needs at least 252 MiB for them, so 256 MiB are only just enough: not if others use more than about 4.8 MiB of it, nor if the gateway's private memory at the start is above about 172 MiB. If a limit is there but cannot be read, it does not start either (`memory_unknown`, `open_files_unknown`).
- *Known limits.* A limit on a cgroup around the container cannot be seen from inside it, nor what others use of it. What others use is read once, at the start: they can take more later, in a shared cgroup or on the machine, and then the kernel may end the gateway. In a cgroup that it shares, and always with version 1, the kernel's memory for the gateway, about 4 MiB, counts as used by others, so there it has a few slots fewer, and with 256 MiB it only just starts, or not at all.

**Memory for each request (ordinary composition, D-062, D-065, D-082).** Every inference request takes its share of the memory for requests before any of its body is read: 1,728 KiB, and 4.5 bytes for each byte of its body above 16 KiB. This is the *budget*. A body may have up to 1 MiB (1,048,576 bytes), and up to 16 MiB on a long route, if the machine allows that (above).

- *The length* is the one `Content-Length` that every request needs. The gateway reads exactly that many bytes. A chunked body is refused (400), with or without a length.
- *Before any of the body is read*, but after the key and the route were checked, the share for its whole announced length is taken from the budget. Without room the request gets a 503 at once, with nothing sent upstream. The gateway does not queue it. The answer is `{"error":"unavailable"}`, without a request ID, and there is no receipt; the `at_limit` event (below) counts it. It has no `x-should-retry`, so an SDK may try again by itself.
- *A slot is asked for later*, at admission. Since each request takes the memory of at least one slot, the budget normally refuses first, unless the open files set the number of slots. With `--max-streams` the budget also has no more shares than that number, so it refuses first there too.
- *A second attempt takes no second share.* The backup sends the same body from memory. The share goes back when the processes of both attempts are gone.
- *A connection that goes on* gives its share back when its request is over, so that it takes nothing while it is idle. After a body above 64 KiB the processes of both connections first free their copies. The share can come back a moment after the end of the answer, so if there is room for only one such request, a client that sends the next one at once can get the usual 503.
- *Bodies above 1 MiB*, the *large* ones, keep connections like any other, on both sides.
- *Not in the budget:* what a client sends ahead of its turn on a connection that is kept. The kernel holds it, up to the receive buffer of the connection, which grows with the bodies sent on it. The launcher sets `net.ipv4.tcp_rmem="4096 131072 6291456"` in the container's own network, Linux's usual numbers, so that it grows to at most 6 MiB also where the host allows more. **This is no full bound:** it limits one connection, not all of them together, and it covers neither what the kernel has still to send nor buffers whose size a program sets itself. All of it counts towards the container's memory limit. The price: over a long and fast network path, a body can arrive more slowly than a host with a higher number would allow.
- *While a stream goes on,* its processes free the copies that they no longer use half a second after the first output, and again while its client has stopped reading. The share stays as it is.
- *Otherwise the share goes back* only when every process that can hold a copy of the body is gone, and, for a large body, the upstream socket with what it still has queued. That is later than the end of the request: normally at once after the close, but about 5 seconds later if the client or the upstream ignores it. Until then the memory really is in use. An upstream that never reads a large body does not hold it longer: the gateway ends that connection with a TCP reset, which throws away what was not sent yet. It does so only while the upstream's TCP has not acknowledged the whole request, and such a request never ends as `done`. So a client that sends large bodies, gets errors or cut streams, and does not close its side can use up the budget with fewer requests.
- *If the process that keeps the budget is lost,* no request can be counted any more, so the gateway ends itself (exit 1, `internal`), like after the loss of its receipts store. A new one would not know what the requests in progress hold.

| Body | Answer |
| --- | --- |
| Above 16 MiB, or above this machine's own largest body | 413, before the key is checked |
| Above 1 MiB, and the route is not a long one | 413, after the key was checked and before a deployment is chosen |
| Any allowed size, and no room | 503 |
| Not there within its time | 408 |

**The `at_limit` event (ordinary composition).** The gateway says on its event channel, the stdout of `telelem up`, how many requests it refused because it is full:

```json
{"event":"at_limit","refused":{"memory":37,"large_bodies":0,"slots":0},"refused_total":{"memory":112,"large_bodies":0,"slots":0}}
```

| Limit | The request was refused because |
| --- | --- |
| `memory` | the memory for all requests together had no room for it |
| `large_bodies` | it had a body above 1 MiB, and their half of that memory had no room for it |
| `slots` | no slot was free: the open files set their number, or `--max-streams` |

- *`refused`* is what is new since the last such event, `refused_total` everything since the start. Each request counts once, for one limit. An SDK that tries again sends a new request, which counts again.
- *When.* About a second after the first refusal, then at most once a minute while there are more. No refusals, no event. A stop is no exception: what was refused since the last `at_limit` is then not reported.
- *Order.* `stopped` is the last lifecycle event, but not always the last line: an `at_limit` line that is already waiting for a slow reader may follow it. Go by the event itself, not by the order of the lines.
- *Only numbers.* It does not say which client or which key. A flood of refusals costs the gateway one addition each, no memory, and no receipt, except where the open files set the slots: a request that admission refuses has its ID and its receipt as before, and counts here too.
- *What it does not count:* a request that gets another answer, for example the first deployment's error when only the backup found no slot; one that is refused while the gateway stops or because the process that keeps the budget did not answer; and clients that wait for a connection.
- *A reader that stops reading.* These lines can then fill the pipe, after hours. The gateway goes on serving and still stops, in the same time as ever. Its last event needs room for its own line only; without that, an orderly stop is exit 1 without `stopped`.

*Memory.* A body takes a little more than four times its size while it is in the gateway. After a 429 or 503, or with `retry_failures` another failure, a second attempt sends it again. The first connection is closed before that, without waiting for the upstream, so its copy should be gone or going by then. The peak with many refused large bodies at once is not measured yet. The launcher gives the container a memory limit and no swap. Reaching it kills the gateway, and its own limits are there to keep it below.

*Known limits.* A client that is still sending when it is refused can lose the answer, because the gateway closes the connection without reading the rest: it then sees only a broken connection. The pinned OpenAI SDK got the 503 and the 413 each time in a test on loopback; a real network was not tested. The budget is shared by all clients of the gateway, without a part for each.

**Authority successor (ordinary composition).** The instance supervisor may restart a dead admission authority, at most 3 times within 5 seconds; beyond that the VM ends. A request pins the authority that is current when it enters, before its body is read, and never moves to another; there is no reselection or retry. So one loss reaches every request in progress, up to as many slot-holding attempts as there are slots among them, and each ends on its own as follows. The loss of its authority before its coordinator is active is a failed start: nothing sent upstream, no receipt. A later loss before terminal authorization ends the request as `failed` or, after commit, `incomplete`. After terminal authorization the loss does not decide the outcome: a timely write acknowledgement still gives `done`, otherwise it is `incomplete`. `authority_down` is recorded as above, only while no outcome is reached. The successor starts from the same in-memory ledger under a new incarnation. It releases holds that were never dispatched, keeps dispatched units encumbered (never refunded), and refuses every earlier grant. A dispatched attempt also keeps its slot until its owner process has exited, so the successor can be short of slots at first. Receipts from before the loss stay readable, because their store is a separate process; if that store is lost, the VM still ends. A successor goes on with the same count of dispatched units.

Receipts report `completeness` (`complete` or `incomplete`), fixed `gaps`, and `observed_outcome` (`done`, `incomplete`, `failed`, or `not_observed`). A retained terminal and completeness are separate facts; an observed `done` in incomplete evidence is not a verified success. Exposure is `unknown` when evidence is incomplete; usage is always `unknown` in M2a. Serving receipt identity must be authenticated and have `receipt_read`; an authorized reader in another tenant cannot distinguish a foreign receipt from a missing one. Return only a gateway-generated opaque request ID, never a caller-supplied correlation value as evidence identity.

**A completed answer.** `done` needs all of this from the upstream: a `finish_reason` that OpenAI documents for chat completions (`stop`, `length`, `tool_calls`, `content_filter` or the older `function_call`) and no other, then the exact `[DONE]`, then the end of the chunked body, with nothing but blank lines and whole comment lines between those two. `length` counts since D-028: the model stopped at a token limit, so the text or the tool arguments can be cut short, but the stream itself is whole. `content_filter` counts for the same reason: a filter left out some or all of the text, and the upstream says so in a whole stream. The gateway passes on the upstream's finish event unchanged, then `[DONE]` and a normal end; the client should check `finish_reason`. The receipt says `done` and does not give the reason. So `done` does not say that the text is whole. Nor does it prove that the client received anything: it says that the upstream's stream was whole and that the gateway's local write of `[DONE]` succeeded before the deadline. An unknown reason, a missing reason or `[DONE]`, or a body that breaks off is not a completed answer. Neither, for a request body above 1 MiB, is a whole stream that ended before the upstream's TCP had acknowledged the whole request: it cannot be the answer to all of it, and the rest is not sent. For a smaller body this is not checked, so `done` does not say that the upstream had the whole request. Only a TCP acknowledgement of its last byte counts, on a connection that was not reset; whatever the gateway cannot find out counts as not acknowledged. So for a body above 1 MiB, `done` also says that all of it reached the machine at the other end of the upstream connection, which can be a proxy, but not that a program there read it, even if that machine resets the connection afterwards. If that upstream closes the connection in one burst with its whole answer, within about 20 ms after the end of the request, the gateway can no longer find out, and the answer does not count although it may be whole. Once the response has started, the client then gets no `[DONE]` and a connection closed without the final chunk, and the receipt says `incomplete`.

**What starts the response.** The first output event does: text, reasoning, a tool call, a refusal, a finish reason or usage. Reasoning is a non-empty string or list in a delta's `reasoning`, `reasoning_content` or `reasoning_details`. The gateway then sends status 200 and passes on each event as it arrives, unchanged. Events that are already waiting at that moment go out together in one HTTP chunk, so a client must split the stream at the blank lines, not at the chunks. Events before that, for example one with only a role, are held, up to 128 KiB; then the gateway stops reading, and the request ends at its deadline with a 504 or 502 (on a long route after 10 minutes with a 504, if that is sooner). Comment lines between events are dropped until then.

- *An upstream that fails while the model still reasons* therefore gives a cut stream and `incomplete`, not a 502 and `failed`. An error event is passed on first, as after text. The gateway sends no second request in either case, and the pinned SDK does not retry a cut stream by itself.
- *The backup* is not affected. It needs an end of the first attempt before any output reaches the client, also with `retry_failures`.
- *The deadline* covers the whole answer, reasoning included ("Time limits" above has the other limits). A model that reasons past it gives a cut stream where it gave a 504.

**Comment lines.** A comment line (it starts with `:`) directly next to a `data:` line, with no blank line between them, is refused as a protocol violation; some proxies send their heartbeats this way.

**Client connections (D-032).** The gateway keeps the client's connection open only after a completed answer whose final chunk it could write. The client can then send its next request on it. After anything else it closes the connection: every error answer, a stream that was cut, and every receipt, operation, MCP and page answer. An early refusal can leave body bytes unread, and closing keeps them from being read as a request.

- Each request is checked, authenticated and routed on its own, and has its own ID, receipt and authority. Nothing of an earlier request on the connection counts for it.
- Requests sent ahead on one connection are answered in order, one at a time. If an earlier one does not end in a completed answer, those behind it are never started.
- One connection carries at most 1,000 requests. The last answer says `Connection: close`.
- The gateway closes a connection that waits 15 seconds for its next request. A client can send a request just as that happens; that request was not started. Clients should drop idle connections sooner.
- At most two client connections for each slot and 64 more are open, in four equal groups ("Limits from the machine" above). A new client whose group is full waits, before its TLS handshake, until that group has room, even if another group has some.
- The gateway holds back the final chunk of a completed answer until its attempt has ended and freed its slot, but never longer than 100 ms. The answer, `[DONE]` included, has been sent by then, and the outcome is already decided: a slow end changes neither. So a client that sends its next request at once normally finds a slot. This is not a guarantee, above all if the attempt took longer to end: with all other slots taken, that request gets the usual 503 and a close.

**Upstream connections (D-034).** After a complete exchange the gateway keeps the connection to the deployment, and a later attempt may use it instead of opening one. While a request runs, its attempt is the connection's only owner. In between, one process, the holder, owns it. That process sends nothing and parses nothing.

*For which targets.* Only for one that is marked for it, and only the sandbox bootstrap marks its synthetic targets. A target that says nothing gets a new connection for every request, which is closed at the end. That holds for a server on loopback too, and for each deployment of a route by itself: a backup without reuse can stand behind a preferred deployment with it. The bootstrap document has no setting for this. The rest of this section is about marked targets.

*What is kept.* Only a connection whose stream was a completed answer (below) and ended exactly where its framing says, with nothing after it. If the request body was above 1 MiB, the upstream's TCP must also have acknowledged all of it. The upstream did not say `Connection: close`, and no cancel, stop or deadline had arrived. After every other end the attempt closes the connection.

*Who can use it.* An attempt for the same tenant, deployment, address and port, with the same TLS and socket options, CA certificates included.

*Limits.* The holder has at most one connection for every four slots, but at least 16: those that are idle, changing hands or being closed. One is closed after 3 seconds without a request, 60 seconds after it was opened, or after 1,000 requests, whichever comes first. The newest is used first. Any byte or close from an idle connection ends it.

*After a pause.* Linux by default slows a connection down again when it has sent nothing for a moment, so a kept connection would send its next request as slowly as a new one. The launcher turns that off in the gateway container's own network (`net.ipv4.tcp_slow_start_after_idle=0`); the host's setting stays as it is. It applies to what the gateway sends. How fast a client's request reaches the gateway depends on the same setting on the client's machine.

*Failure.* A kept connection is never proof that nothing was sent.

| The kept connection fails | What was sent | What happens |
| --- | --- | --- |
| While idle, or when an attempt takes it: before the send permission | Nothing | The attempt opens a new connection to the same deployment. Only if that one is refused can the backup run, or, with `retry_failures`, if it fails in another way |
| After the send permission | Unknown, so exposure is `possible`, even if the gateway itself saw that it had sent nothing | No second connection, no retry, no backup, unless it still gave a complete 429 or 503 or the route has `retry_failures`. Without a backup, 502 before the first byte of the response, with `x-should-retry: false` (below), a cut stream after it |

So a request can now and then get a 502 because the upstream closed the connection at that moment, where a new connection would have worked or let the backup run. This is accepted; the alternative is a request that may be sent twice although no upstream refused it, which is what `retry_failures` allows.

*Receipts* do not say whether a connection was new or kept, and the events are the same. `connect_refused` is always about a new connection. `dispatch` records the permission to send, not that bytes left. For a kept connection that was already dead by then, the receipt has `dispatch` and exposure `possible` although nothing was sent.

*Loss of the holder.* Its idle connections close. A request in progress goes on, and its connection is closed at its end. The holder is started again, at most 3 times within 60 seconds. After one crash more, every attempt opens its own connection until the gateway is restarted. That is slower and changes nothing else; no event or receipt reports it. An orderly stop ends the attempts first, then the holder.

*Open files.* A connection is one open file. The gateway has only as many slots as fit. With docker's usual soft limit of 1,024, which the entry script raises, that would be 274:

| Open files | At most |
| --- | --- |
| Clients: 612 served and 4 waiting for their handshake | 616 |
| Upstream, in use: one for each slot | 274 |
| Upstream, with the holder | 68 |
| Set aside for the gateway's own files (about 20 in a test) and for the connections named next | 64 |
| **Together** | **1,022** |

If they run out all the same, a new upstream connection fails and the request gets a 502 without a backup, and new clients wait.

*Known limits:*

- **Bytes that nobody asked for** (sandbox targets only: without reuse, no connection has carried an earlier request). Directly before the request the attempt looks once more whether anything arrived on a kept connection. If the upstream sends something after that look and before it has the request, the gateway takes it for the answer; HTTP/1.1 has no way to tell. **So a client can get output that belongs to another request.** That request was for the same tenant and deployment, because only those share a connection. What the client sees depends on the bytes:

  | The upstream sent, unasked | The client gets | Receipt |
  | --- | --- | --- |
  | The start of an event stream with status 200, that breaks off after only a valid role-only event. That event does not start the response | Normally a 502 | `failed` |
  | The start of an event stream with status 200, that breaks off once the response has started, which reasoning alone does | Each valid event as it arrives, then a cut stream: no `[DONE]`, no final chunk. The text it already has is still wrong | `incomplete` |
  | A whole event stream that counts as a completed answer | That answer, as a success | `done` |
  | A whole error answer | The error for that status, for example a 502 with `upstream_status` 408. After a 429 or 503 the backup is tried first | `failed`, or the backup's |
  | Bytes that are no valid answer | Normally a 502 | `failed` |

  An interim (1xx) response is skipped, as always. A missing `[DONE]` marks the answer as unfinished. It does not take back what was delivered. After a whole event stream the real answer is still to come. If it arrives while the connection is idle, the connection is closed; if it falls into the same gap of a later request, that request gets it.
- **A connection that cannot be closed.** If an upstream stops reading and blocks the process that handles its TLS connection, the gateway does not end that process. The connection stays open until the upstream goes away. With the holder it counts toward the holder's limit, so there it can only use up the reuse.
- **What that limit leaves out.** Connections that an attempt closes itself, for example after an error, are not in it. Normally they are in the slot of that attempt. If closing takes longer than the attempt may live, they are in neither number. A new holder also does not know the connections that the one before it was still closing.
- **An upstream that no longer listens** but keeps its open connections can still get requests on them.

**Failed requests on the primary route.** An error answer to a request that can have a receipt carries the request ID in one `x-telelem-rid` header, as a stream does. Its body is the error object that OpenAI SDKs read, with fixed text:

```json
{"error":{"message":"The upstream gave no usable stream. Its HTTP status was 401.","type":"upstream_error","param":null,"code":"upstream_error","upstream_status":401}}
```

After two sends, the table is about the backup's attempt. If the backup was opened and was never sent the request, it is about the first one, unless that one's connection was refused.

| Before the first byte of a stream | HTTP | `code` | `type` |
| --- | --- | --- | --- |
| The upstream's complete response was a 429 | 429 | `upstream_rate_limited` | `upstream_error` |
| It was any other complete response that is not an event stream with status 200 | 502 | `upstream_error` | `upstream_error` |
| The gateway recorded a timeout | 504 | `gateway_timeout` | `gateway_error` |
| Admission refused it, or the start failed | 503 | `unavailable` | `gateway_error` |
| No more specific cause was recorded, for example after a refused connect, a TLS failure, a broken response or a lost authority | 502 | `bad_gateway` | `gateway_error` |

The answer states what the gateway recorded, not everything that happened. 429 and `upstream_status`: only if the gateway read the upstream's complete response, body included, and recorded it before answering. 504: only if the gateway recorded a timeout. 502 `bad_gateway`: no more specific cause was recorded; it does not rule out a timeout or an unfinished upstream error. Near the deadline a silent upstream can give either 504 or 502.

Only two integers come from the upstream: `upstream_status`, present exactly when `type` is `upstream_error`, and with it, at most, a `Retry-After` response header. No upstream body, other header or error text is passed on. An upstream 401 is a 502 here, because it is about the gateway's credential and not the client's. Only a 429 or 503 can open the backup, and with `retry_failures` any 5xx, 408 or 401; no other status leads to a second send, and a dispatched unit always stays encumbered. The status can also count toward where later requests go ("Backup while the preferred deployment keeps failing"). The ID says only where to look: the receipt still needs `receipt_read`, and it may be missing or evicted. A request refused before its coordinator can be active has no receipt. It gets the fixed `{"error":"..."}` body and no ID.

`Retry-After` (D-027) is passed on only as a whole number of seconds from 0 to 3600, whatever the upstream's status, and only on an answer that has `upstream_status`. The gateway writes the header from the number it read, not from the upstream's bytes. It leaves the header out if the upstream sent it more than once, or as an HTTP date, with a sign, with anything but one to four ASCII digits, or above 3600. A larger value is dropped rather than lowered, because a shorter wait is not what the upstream asked for; one hour covers per-minute and hourly limits and keeps an upstream from parking a client for longer. Only the head of the final response counts, also when 1xx responses came before it: a `Retry-After` in a 1xx response or a trailer is never used. The gateway itself does not wait or retry because of it, and it is always that of the answer the client gets, not of an earlier one.

**Automatic retries by the client (D-037).** By default the OpenAI SDKs can send a request again after a 408, 409, 429 or 5xx, up to twice. If the first one had reached the upstream, it can be paid for more than once. So an error answer has `x-should-retry: false` if the request may have been sent upstream. The pinned SDK (3.52.0) decides in this order: a `Retry-After` above 120 seconds means no retry, whatever else the answer says; then it obeys `x-should-retry`; only then does the status count. So the header stops its retry in every case.

"May have been sent" means that the send permission was released, as in `exposure`, and not that the gateway saw bytes leave. The header is missing only on the 429 below and where the gateway has proof that there was no permission. The coordinator tells the requester when it releases one, before any outcome. If it was lost before it reported an outcome, or if it is unknown whether an attempt was started, there is no proof and the header is there.

| The error answer | `x-should-retry: false` |
| --- | --- |
| An upstream's complete 429, if only one deployment was sent the request | No |
| The backup's error after the preferred deployment had been sent the request too, **also if it is a 429** | Yes |
| Any other complete upstream response, for example a 401, 500 or 503, also with a `Retry-After` | Yes |
| After the permission: no answer, a broken one (an unfinished 429 too), a timeout, or a lost authority | Yes |
| A kept connection that failed after the permission, also if the gateway saw that it had sent nothing | Yes |
| A kept connection that was dead before the permission | As the new connection ends: No if it is refused and the backup is too |
| Before the permission: refused or failed connect, TLS failure, a timeout, a lost authority | No |
| Admission refused it, or no attempt could be started (503) | No |
| Refused before that, for example for its key, path or length | No |
| The gateway cannot say how its own processing ended (500) | Yes |

*The 429.* The upstream says that it refused the request. **If only one deployment was sent it,** the gateway leaves it to the client whether and when to retry: it passes on the 429, and the `Retry-After` within the bounds above, and adds no `x-should-retry`. The pinned SDK, for example, retries by default, but not if `Retry-After` is above 120 seconds. That is so on a route without a backup, while new requests go to the backup, for the backup's 429 after a connect that was refused or failed, and if the backup was opened but never got permission to send.

**If both were sent it (D-075),** the 429 has `x-should-retry: false`. Each retry could send twice again, so the SDK's two retries could make six sends of one call. The price is that the SDK does not wait and try again by itself when both deployments answer 429. The application sees the error and its `Retry-After`, and can.

Each retry is a new request to the gateway, with its own ID, receipt and dispatched units.

*Without the header* the client follows its own rules. The gateway promises nothing about a retry, except that the failed request was not sent, or was sent to one deployment and got a 429.

*What the header cannot cover:*

- **No answer at all.** If the client's own timeout ends first, the connection breaks, or the gateway stops or cuts the connection before it has sent a status, there is no header. The SDK then retries by default, and the request may already have been sent. A client timeout longer than the route's deadline avoids the first case only.
- **A cut stream.** Its status 200 and headers are sent before anyone knows that it will break. The pinned SDK raises an error and does not retry. An application that asks again sends a second request.
- **Other clients.** The header is a convention of the OpenAI SDKs and not a standard. A proxy or another client may ignore it.
- **A 429 that nobody asked for** on a kept connection ("Bytes that nobody asked for" above) is taken for the answer and has no header, although the request may have been sent.

A client that must never send a request twice sets `max_retries=0` and does not repeat a failed call. The gateway itself can still send it to both deployments: after a 429 or 503, and with `retry_failures` after most failures.

The HTTP receipt read (opt-in, off by default) returns `request_id`, `completeness`, `gaps`, `observed_outcome`, `exposure`, `usage` and `events`. `events` lists the retained events in sequence order, each with exactly `route_rev`, `attempt`, `deployment_id` (`null` for `none`), `at_ms`, `kind`, `outcome` and `exposure`. The two remaining `Event` fields are not repeated: `request_id` is the receipt's, and `tenant_id` is the authenticated reader's own. With those two, a reader can rebuild each event's canonical encoding and check its size. `at_ms` is monotonic, so only differences within one gateway VM life mean anything.

## 3. Principal and sandbox binding

```text
Principal {tenant_id: Id, subject_id: Id, mode: sandbox | serving,
           permissions: set<dispatch | route_read | route_write | receipt_read>}
Bindings {mode, tenant_id: Id, fixture_targets: map<Id, VerifiedTarget>,
          sandbox_store_root, sandbox_signer_ref}
resolve(principal, bindings, deployment_id) -> VerifiedTarget | Denied
```

Example: authenticated `local/operator/sandbox` may apply a route revision, read only `local` receipts, and resolve `a` to its explicit fixture target and fixture CA. Never trust tenant from request data. For sandbox, missing or mismatched bindings fail closed; no path to production resolver, secret store or signer. Pass bindings to the same route, grant, transport and operation pipeline used for serving.

Sandbox bootstrap accepts only version-2 documents with an explicit tenant; resolve checks it against the authenticated principal. The launcher must supply trusted fixture and bootstrap roots that are not writable by the sandbox or other untrusted processes, with a separate writable mount for the store directory. Use a dedicated network namespace and set the hosts-only `ERL_INETRC` before BEAM boot. Path and inode checks are defense in depth, not a guarantee against filesystem races. The future store opener must also check its store path and avoid following links within it.

**Isolation acceptance, checked outside the gateway.** In a disposable network boundary, the gateway can reach only the two registered fixture targets. An independently observed canary sink beyond that boundary must receive zero gateway connections; an allowed fixture request and a verifier control request to the canary sink prove the observers are working. A missing binding or disallowed target must fail closed with no new lane or sink arrival. Plant distinct, non-secret sentinel production config/key/store files reachable to the verifier; independently audit opens and writes from the gateway and verify content hashes unchanged. Prove the audit sees a deliberate control access. A test environment without a functioning boundary or observers does not pass. Keep all controls on the disposable local runner; no host firewall edits, provider endpoints or actual production secrets.

**Receipt hygiene acceptance.** Put different synthetic markers in request/response bodies and authorization. Independently verify marker delivery at the intended test edge, then verify there are no marker matches in receipt responses, captured event data, logs or retained artifacts. Run a positive scanner control in a disposable file excluded from capture. Test tenant denial and overflow separately.

## 4. Route operation envelope

```text
plan_route(principal, route_id, expected_rev, preferred: Id) -> {expected_rev, plan_digest, proposed}
apply_route(principal, route_id, expected_rev, preferred: Id, plan_digest)
  -> {effective_revision, plan_digest} | Conflict | Denied
read_route(principal, route_id) -> {effective_revision, last_plan_digest}
```

Example: prefer `b` against revision `1`; plan the proposal, apply with the same inputs and digest, read back revision `2`. An old revision conflicts. All entry points call the same handlers. Authenticate the principal outside the handler; require `route_read` to read, and `route_write` to plan or apply. Never accept tenant or permissions from the operation body.

Hash the compact UTF-8 JSON array `["telelem.ops.route_plan/1",tenant_id,route_id,expected_rev,preferred,proposed_revision_digest]` using SHA-256, rendered in lowercase hex. Recompute it on apply and compare-and-write atomically against both the observed revision number and its digest. Apply is not an idempotency API: after a lost reply, read back and compare `last_plan_digest`. A match confirms the current applied plan; a mismatch cannot establish that the write never landed because a later write may have superseded it.

**HTTP adapter (opt-in, off by default).** `Telelem.Serve.HTTP` with `ops: "/v1/ops"` accepts `POST /v1/ops/plan`, `/apply` and `/read` on the existing listener, with the same bearer check and the same store context as serving. Only the foreground composition of a v3 boot manifest enables it, for a synthetic rehearsal: its separate operator token has `route_read` and `route_write` and nothing else, and its client token has neither. The path is compared as raw bytes; any other path is the usual 404. The request needs HTTP/1.1, no `expect` or `transfer-encoding`, one `content-length` of at most 4096 and one `authorization`. The principal is authenticated before any body byte is read. The body then goes unchanged to the JSON CLI adapter, once, and that adapter's JSON comes back unchanged. The handler makes every permission, mode and tenant check.

| CLI exit | Meaning | HTTP |
| --- | --- | --- |
| 0 | ok | 200 |
| 1 | conflict | 409 |
| 2 | invalid | 400 |
| 3 | denied | 403 |
| 4 | not found | 404 |
| 5 | apply outcome unknown | 504 |
| 69 | unavailable, nothing written | 503 |
| 70 | internal, nothing written | 500 |

A request refused before the handler gets the fixed `{"error":"..."}` body instead, including 401 for a missing or refused credential. If the handler fails in any undocumented way, or its answer cannot be sent, the connection is aborted without a status, because an apply may already have committed. The gateway never retries. After a 504, or any missing or incomplete response to an apply, read back and compare `last_plan_digest` as above.

**MCP endpoint (opt-in, off by default).** `Telelem.Serve.HTTP` with `mcp: "/v1/mcp"` accepts `POST /v1/mcp` on the same listener, with the same bearer check, store context, 4096-byte body bound (here the whole message) and abort rules. The v3 composition enables it together with `/v1/ops`. It offers three tools, `plan_route`, `apply_route` and `read_route`, whose arguments are the CLI request fields; each call runs the JSON CLI adapter once.

It speaks one protocol revision, [MCP `2026-07-28`](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http), and of that only this subset:

- One JSON-RPC request per `POST`, answered with one `application/json` object. Methods: `server/discover`, `tools/list`, `tools/call`. No handshake, session, SSE stream, notification or batch.
- Each request carries `MCP-Protocol-Version: 2026-07-28`, `Mcp-Method` and, for `tools/call`, `Mcp-Name`. They must equal the body's `params._meta["io.modelcontextprotocol/protocolVersion"]`, `method` and `params.name`. A body in which any object repeats a member name is refused before that comparison. `_meta` also needs an `io.modelcontextprotocol/clientCapabilities` object.
- Any `Origin` header is refused with 403, before authentication. Browser pages are not clients of this endpoint.

```http
POST /v1/mcp HTTP/1.1
Host: localhost
Authorization: Bearer <operator token>
Content-Type: application/json
Accept: application/json, text/event-stream
MCP-Protocol-Version: 2026-07-28
Mcp-Method: tools/call
Mcp-Name: read_route
Content-Length: <n>

{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"read_route","arguments":{"route_id":"chat"},"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}}}
```

Every tool call that reaches the handler is answered with 200, whatever its outcome. The result holds the CLI adapter's JSON unchanged as its one text item, the same object as `structuredContent`, and `isError: true` unless that JSON has `"ok":true`. So a denial is `"error":"denied"` in a tool result, not a 403, and an unknown apply outcome is `"error":"apply_outcome_unknown"`, not a 504. A malformed message, another protocol version or an unknown tool is a JSON-RPC error with 400, and an unknown method one with 404; none of them reached the handler. As with `/v1/ops`, read back after an unknown outcome or a missing or incomplete reply to an apply. Two parts of the MCP revision are deliberately absent: its OAuth framework, which is optional, and the rate limit it requires for tool calls.

**Operator page (opt-in, off by default).** `Telelem.Serve.HTTP` with `ui: "/v1/ui"` answers `GET /v1/ui` on the same listener with one static page. It needs `ops: "/v1/ops"`, and only the v3 composition enables both. The page itself needs no credential: its bytes are fixed and hold no route data, and nothing in the request is echoed. Other methods get 405, and an announced body is refused.

- The user types the route ID and a key. The page keeps the key only in its input field and sends it only as the bearer token of `POST /v1/ops/{read,plan,apply}` on its own origin. Use a throwaway key and a throwaway browser profile.
- The only setting is `preferred`, a choice of the route's own two deployments. The rest, both digests included, is text.
- **Open**, **Plan** and **Apply** each send one request per click. Nothing refreshes, plans again or retries by itself. Apply sends exactly the plan shown, once; without a success, the route must be opened again first.
- A refusal shows the server's own word (`conflict`, `denied`). A conflict also says so if the route's `last_plan_digest` is that of the plan just sent. After a 504, or any missing or unusable reply to an apply, the page says that the outcome is unknown and to open the route and compare digests.
- Its content security policy allows only its own inline script and style, by hash, and connections to its own origin. It loads no other asset and cannot be framed.

The one editable field is `preferred`; other controls remain fixed in this slice.

## First assignments and ownership

| Lane | Owns | Before day two |
| --- | --- | --- |
| A1 Runtime | `lib/telelem/route/`, `test/telelem/route/`; later, sole writer of `lib/telelem/wire/gateway.ex` and serving wiring | Pure selector and focused tests only. |
| A2 Sandbox | `lib/telelem/sandbox/`, `test/telelem/sandbox/`, `integration/m2a/isolation/` | Bootstrap/binding skeleton and disposable isolation harness with positive controls; no gateway edits. |
| A3 Evidence | `lib/telelem/receipts/`, `test/telelem/receipts/` | Standalone bounded evidence store and tests; no recorder or gateway replacement yet. |
| A4 Operations | `lib/telelem/ops/`, `test/telelem/ops/` | Shared operation handler and JSON CLI adapter; no dependencies, MCP or UI work. |
| A5 Independent verification | Acceptance card outside the implementation paths | Define cold replay, expected invariants and arrival counts; no implementation review or edits in this phase. |

For day two: review the four stubs, confirm their types and examples match the first implementations, require a usable isolation harness and acceptance card, then sequence serving integration. Repeat the M1 harness's SDK/TLS behavior and terminal probes **against the ordinary M2a serving path** for merge (`integration/sdk/run` does; the harness itself is in the tag `m1-experiment`). Keep pinned authority PID/`:DOWN`, requester outcome, no replacement dispatch and grant/exposure evidence for the authority-loss case. Count ingress separately from lane arrivals (any SDK re-send is another ingress).
