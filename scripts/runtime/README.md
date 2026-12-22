# Listener-free compiled runtime artifact (M2a staged runtime)

This builds and checks an offline, compiled OTP runtime artifact for `telelem`. It boots that artifact with plain `erl`, with no listener. After every dependency has started, a compiled step owned by the serving code contains OTP `ssl`'s own logger state, and the boot fails closed if that state is not the pinned one.

The artifact also carries a compiled, listener-free foreground store entry (`RouteStore.Foreground`, below) and its pinned pre-BEAM entry script. This directory is still **not** a launcher: nothing here starts that entry, takes the route-store lock, starts the gateway or authorizes startup. The host launcher that starts it is `scripts/route-store/launch boot-artifact` (its header documents argv, host pins and mounts). Nothing opens a socket, does a TLS handoff or calls a provider.

```sh
IMG=sha256:6ca63bb1d9663e289550cefe7861b4f28ee9d670a8164b4591a6729dd4db6dc5   # approved runner image ID
C=<40-hex reviewed commit>
scripts/runtime/build  --image-id "$IMG" --commit "$C" --out /abs/new/dir
#   prints: artifact identity (sha256 of MANIFEST.sha256) <ID>
scripts/runtime/verify --image-id "$IMG" --commit "$C" --manifest-sha256 <ID> --out /abs/new/dir
```

## Inputs, provenance and identity

`provenance COMMIT IMAGE` prints the expected `PROVENANCE`. It is derived only from:

- the commit's git objects (tree, and `mix.exs`, `mix.lock` and `lib`);
- the image ID;
- `entry_src` lines: the blobs at the commit of `scripts/route-store/{boot_check,store_lock,foreground}.ex`, which the build compiles into the `telelem` app as `lib/route_store/*.ex`. `lib/route_store/` must not exist in the commit.
- `prebeam` lines: the blobs at the commit of the files a launcher mounts and runs before the VM (`scripts/route-store/{artifact_entry.sh,boot_mounts.sh,inetrc}`, `scripts/with-route-store-lock`). A launcher must check its copies against these blobs.
- the SHA-256 of every tool file in this directory, and each tool file must be byte-identical to its blob at the commit. `README.md` is not part of the snapshot.
- the `hex-closure` tarball digests, each checked against the commit's `mix.lock`.

There is no working-tree source. The earlier `source-overlay` mechanism is removed. The tools therefore build and verify only artifacts of their own commit, and no build can depend on a source pin that is not committed yet.

`build` writes this as `OUT/PROVENANCE` and then builds. `MANIFEST.sha256` covers `PROVENANCE` and every file of `rt/`.

### Identity and reproducibility

**Identity** is the SHA-256 of `MANIFEST.sha256`. `verify` requires it as `--manifest-sha256`, supplied independently of the directory. Before any container runs, `verify` runs `identity`, the one implementation that a launcher will share. It checks these things:

- That digest. Then `rt/` must hold only regular files and directories with names of `[A-Za-z0-9._+-]`, with no write bit on anything in `rt/`, `PROVENANCE` or `MANIFEST.sha256`. Then the recomputed manifest must equal `MANIFEST.sha256`.
- `PROVENANCE` must be byte-identical to what `provenance` prints now for `--commit` and `--image-id`. That means the same commit objects, entry sources and pre-BEAM blobs, the same tool digests as the verifier's own files (which must be the commit's), and the same Hex digests.
- The image must be present locally under exactly that ID.

Every comparison is a `cmp` of files. None is a comparison of shell substitutions, which would drop trailing newlines. Every traversal or read failure is a refusal. After the boots, `verify` runs the whole `identity` again, as a second pin pass (see "Final identity pass" below). The VM output comparisons are byte for byte too (see "How outputs are compared" below).

**Keep the checkout and `OUT` stable while the scripts run.** `build` and `verify` bind-mount live host directories into their containers: the tools directory as `/tools`, and for `verify` also `OUT/rt` as `/rt`. Those mounts are read-only inside the container, but nothing stops a change on the host. `identity` checks at the moment it runs. It does not freeze anything, so a concurrent host change between or during the checks is not reliably detected. Run both scripts only from a trusted checkout, on a trusted `OUT` that nothing else writes to while they run.

Supplying a different identity or a different commit fails before any boot or scratch directory is created.

**Reproducibility is a separate property, and it does not hold byte for byte.** Two fresh builds from identical `PROVENANCE` have the same file set but different identities. The difference is in Elixir-compiled `.beam` files only, and there only in the `ExCk` chunk (Elixir type-checker data), in one earlier pair also in `Dbgi` (debug info). Every executable chunk is identical. The number of differing files varies between pairs (70, then 3). So the identity pins *one built artifact*. An independent rebuild does not reproduce that digest; it can only be compared chunk by chunk. A reviewer who wants to boot the reviewed bytes must use the reviewed `OUT` directory and its identity.

## Build (`build`, `build.sh`, `telelem_rt_build.erl`)

- **Container:** the image is used only by its full local ID, with `--pull never`. Every container step runs with `--network none`, a read-only rootfs, `--cap-drop ALL`, no-new-privileges, the caller's uid/gid and `env -i` with a fixed environment.
- **Source:** `git archive COMMIT mix.exs mix.lock lib`, plus the `entry_src` blobs (`git cat-file`, then re-hashed with `git hash-object`) as `lib/route_store/*.ex`. Nothing from the working tree, `_build/`, `deps/`, `.cache/` or `tmp/` is reused. The new modules join the `telelem` app, so the 21-app closure, `build.sh`, the static check and the probe are unchanged.
- **Dependencies, without `mix deps.get`:** Hex needs its registry cache for that even offline, and that cache cannot be verified. Hex's own unpacker (`mix_hex_tarball`) must report the pinned inner and outer checksums for each tarball. Mix then runs `deps.compile` and `compile --no-deps-check --warnings-as-errors` with `MIX_ENV=prod`.
- **Telemetry producer patch:** right after the unpack and before `mix deps.compile`, `telemetry-patch fresh` (below) patches the two emitters. After `deps.compile`, and again on the assembled `rt/`, `telemetry-patch check-ebin` must pass.
- **Boot hook app `telelem_runtime`:** built from `telelem_runtime.app` and `telelem_runtime_app.erl`. It depends on `kernel`, `stdlib`, `ssl` and `telelem`, so it can start only when every application in the closure is running, and it is started last.
- **Closure:** resolved from the `.app` files, starting at `telelem_runtime`. It must equal `app-closure`: 21 apps, plus `castore` recorded as absent. Each app's `ebin/` gets exactly `APP.app` plus its declared `.beam` files, which leaves out, for example, the undeclared ASN.1 compiler modules in OTP's asn1 `ebin/`. `priv/` is copied as is.
- **Release files:** `systools:make_script` with `no_dot_erlang` and `warnings_as_errors`, with every path under `$TELELEM`. `sys.config` is copied byte for byte (SHA-256 `b622309e…8dc3`, the Sol treatment file).

## Telemetry producer patch (`telemetry-patch`)

**What changes.** In the pinned Hex packages Bandit 1.14.1 and Thousand Island 1.6.0, the private `event/3` of `Bandit.Telemetry` and of `ThousandIsland.Telemetry` is the only caller of `:telemetry.execute/3`. Every span start, stop, exception and Thousand Island raw I/O event (`recv`, `send`, `sendfile`, `async_recv`) goes through it. The patch replaces its body with `:ok`, underscores its arguments and removes the then unused `@app_name`. Nothing else changes: span structs and contexts, the Thousand Island exception marker (`Process.put`/`Process.delete`), and every transport module stay as published. `Bandit.Trace` and `ThousandIsland.Logger` still import `telemetry:attach_many/4` and `detach/1`: they are opt-in handlers, not emitters, and `Diagnostics` refuses if a handler is attached.

| Package | `hex_metadata.config` sha256 | base `telemetry.ex` sha256 | result sha256 |
| --- | --- | --- | --- |
| bandit 1.14.1 | `e5038292…7d83f` | `029c40cb…efbc40` | `2c72fd18…ce4399` |
| thousand_island 1.6.0 | `d4a10856…57ef1` | `8e773645…b483` | `953f1d87…fd3653` |

Full digests are in the tool. The metadata file is the tarball's own `metadata.config`, which the inner checksum covers. Each edit is an exact substring that must occur exactly once. There is no fuzzy match, no fallback and no other version, and no Hex metadata (`.hex`, `hex_metadata.config`, `mix.lock`) is edited.

**Modes.** `telemetry-patch` is one escript, listed in `provenance` as a tool.

- `fresh ROOT`, used by `build.sh`: `ROOT/_build` must not exist, and both files must be the base.
- `gate ROOT`, used by `scripts/mix` in the runner that then starts Mix: each file must be the base or the exact result, or both packages must be absent. Every existing `ROOT/_build/ENV/lib/{bandit,thousand_island}/ebin` must pass `check-ebin`. Otherwise it refuses with `stale_build` and the `rm -rf` to run. Mix rebuilds the dep from the patched source after that.
- `check-ebin BANDIT_EBIN THOUSAND_ISLAND_EBIN`: each ebin is a real directory of regular `.beam` files, the emitter module is present, and the telemetry imports of all modules are exactly the pinned handler set above. A static check: dynamic calls and literal funs are not imports, which is what the probe covers.

**Writes.** Nothing is written unless both packages validate first: pinned metadata, real directories, a regular file, base or result, and for `gate` also the build check. Each base file is then replaced atomically: an exclusive dot temp file in the same directory, synced, given the old mode and renamed over the original. Both files are read again and must be the result. A file already at the result is not written, so an ordinary retry finishes an interrupted run.

**Callers.**

- `scripts/mix` gates every task except `deps.get`, `deps.update`, `deps.unlock` and `deps.clean`. Those only fetch or unlock: in the pinned Mix, they run only `archive.check` or `deps.unlock` and compile nothing. `mix clean` runs `loadpaths` and is gated. `mix do` is refused, so a fetch and a build never share one Mix VM.
- Calls in one checkout hold an exclusive `flock` on `.cache/scripts-mix.lock`. `scripts/dialyzer` holds it across its gated prod compile and the analysis (`TELELEM_MIX_LOCK_HELD=1`).
- `scripts/setup` fetches (ungated), then the gated `deps.compile` calls patch.
- CI uses only `scripts/setup` and `scripts/mix`, prod build included. `build.sh` works in its own private stage.
- The supported layout is `deps/` and `_build/{dev,test,prod}` of the checkout. The Mix variables that move them or add code paths are refused (docs/runner.md).

**Limits.**

- The lock serializes cooperating `scripts/mix` runs only. A bare `mix`, a manual edit or a run outside `scripts/mix` is not covered. A killed docker client can leave its container running without the lock.
- `ERL_AFLAGS`/`ELIXIR_ERL_OPTIONS` code-path or eval flags are outside the guarantee.
- The `local` runner uses the host's `escript` and was not exercised in this change (no host toolchain).
- Other telemetry producers are not patched: `telemetry` itself, Plug's opt-in `Plug.Telemetry`, and anything under prefixes other than `[:bandit]`/`[:thousand_island]`.
- This does not contain OTP or Bandit **logging**. That containment is separate, and the bind stays held.

## Static check (`telelem_rt_build:check/1`)

`build` runs it at the end of the build, and `verify` runs it again, in a container, on `rt/` mounted read-only. It is unchanged from the reviewed historical candidate. Beside it, the same container now runs `telemetry-patch check-ebin` on `rt/lib/bandit-1.14.1/ebin` and `rt/lib/thousand_island-1.6.0/ebin` (above). It makes **selected structural checks** of staged bytes that are already trusted. Its inputs are `rt/` and the tool files `app-closure` and `sys.config`. It checks:

- The `rt/`, `lib/` and `releases/0.1.0` listings against `app-closure`. Each app directory holds `ebin/`, and optionally `priv/`. Each `ebin/` listing is exactly `APP.app` plus one `.beam` per module that `.app` declares, and the `.app` `vsn` is the closure's.
- The hook's `.app` term is exact.
- The hook's decision functions, on synthetic inputs (see "The hook" below).
- The `.rel` term is exact, and `.boot` decodes to the `.script` term.
- Every script `path` entry begins with the literal string `$TELELEM/lib/`. This is a string-prefix test: the path is not normalized, and `..` segments are not rejected. Only two app-load instructions are recognized: the `application_controller` kernel process that loads kernel, and `{apply,{application,load,[{application,A,_}]}}` for every other app. The check requires exactly one kernel load of that form, and other loads that name exactly the closure minus kernel. Other instruction shapes are not interpreted as loads. The `start_boot` set is the closure, all permanent. The last two instructions are the `start_boot` of `telelem_runtime` and `{progress,started}`. Every apply calls module `application` (which function is not checked), there is no `c:erlangrc`, only known instruction kinds occur, and the kernel processes are exactly `application_controller`, `heart` and `logger`.
- The `sys.config` digest and term are exact.
- No entry is a symlink or anything other than a regular file or a directory, and no file has a denied source or script suffix.

It does **not** check:

- `.beam` contents or digests (the manifest pins those);
- any `.app` term other than the hook's, beyond `vsn` and `modules`;
- `priv/` contents;
- the order of the other instructions, `primLoad` lists or the ERTS in the image.

It is not a defence against an adversarial artifact. It loads the artifact's compiled hook beam into the checker VM and calls it, so a hostile `rt/` would run its own code there. Run it only on an artifact whose identity has already been checked as above.

## The containment step (`Telelem.Serve.LoggerContainment`, serving-owned)

**Why it is needed.** On the pinned OTP 28.5.0.8, `ssl` 11.6.0.7's `ssl_app:start/2` always runs `start_logger/0` (`src/ssl_app.erl:34-52` in the image). That adds the handler `ssl_handler` and the module level `{ssl_logger, debug}`, and with them in place `Telelem.Serve.Diagnostics` refuses.

**What `contain/0` does:**

1. It recognizes only the exact pinned pre-state:
   - `ssl` started at 11.6.0.7;
   - primary level `none`;
   - handler IDs exactly `[ssl_handler]`, with that handler's whole configuration map exactly as pinned;
   - module levels exactly `[{ssl_logger, debug}]`;
   - the unchanged `Diagnostics.check/0` refusing with exactly `[logger_handlers_present, logger_module_level_permissive]`.

   Anything else refuses before any change.
2. It runs `:logger.remove_handler(:ssl_handler)` and `:logger.unset_module_level([:ssl_logger])`. Each must return `:ok`.
3. It requires handler IDs `[]` and module levels `[]`, then a fresh, unchanged `Diagnostics.check/0 == :ok`.

It returns `:ok` or `{:refuse, codes}` with fixed codes, and never raises.

**What it does not do.** It does not touch telemetry, primary filters or any other handler or level. Nothing is allowlisted, and `Diagnostics` is not changed.

**The hook.** `telelem_runtime_app:start/2` takes any type and arguments and calls `contain/0` through `guarded/1`, which turns an exception of any class into `raised`. `outcome/1` lets only exactly `:ok` continue, and then only if the empty supervisor starts. Every other outcome runs `erlang:halt(5, [{flush, false}])`:

- `{:refuse, codes}`, a malformed or unknown value, or `raised`;
- a supervisor that fails to start.

The halt does not depend on reporting anything. Nothing is written (no stderr line, no logger call), and `{flush, false}` tells `halt` not to wait for port output to drain. Behaviour with blocked or broken stdio is not tested. A refusal is therefore visible only as exit status 5. If `contain/0` never returns, the boot never completes. Neither the hook nor `verify` has a deadline: `verify` runs each `docker run` with no timeout, so a hung boot hangs `verify` until someone stops it.

The hook does not return `{error, _}`, because that does not fail closed: OTP's `init` ignores the result of `application:start_boot/2`. A failed start is only logged at notice, and the boot continues to `{progress,started}`. This was observed with the config refusal control in an earlier candidate. The static check loads the artifact's compiled hook beam and checks `outcome/1` and `guarded/1` on synthetic inputs: only `ok` continues, and refusals, unknown values, `throw(ok)`, `error`, `exit(normal)` and `undef` all refuse. The halt itself is observed only in the config control.

## Runtime check (`verify`, `telelem_rt_probe.erl`)

All boots use plain `erl -mode embedded -boot_var TELELEM /rt … -noinput`. In embedded mode nothing is autoloaded, so the code path is the boot script's alone. Interactive mode would add `.` and every OTP lib of the image.

The probe is verification-only. It does no containment and is not in the artifact. It reaches the boot through two verification boots, each checked as an exact delta of `telelem.boot`:

- `telelem_verify` adds `{path,["/probe"]}` and `{primLoad,[telelem_rt_probe]}`.
- `telelem_untreated` is `telelem_verify` without the one `start_boot` of `telelem_runtime`.

| Run | Boot / config | Expected | Counts |
| --- | --- | --- | --- |
| treated | `telelem_verify` / `sys.config` | Exactly the target sequence from **this one VM**: argv exact with PID 1, embedded mode, started apps = the full `.rel` (`APPS_STARTED_EQUAL_REL`), `HOOK_RUNNING`, code path = artifact, every loaded module from the artifact or preloaded in ERTS, apart from the probe itself from `/probe` (`LOADED_FROM_ARTIFACT_OR_PRELOADED`), hook/containment/`Diagnostics` loaded code = the artifact beams (md5), both telemetry emitters loaded from their artifact beams (md5, `EMITTER_CODE_IS_ARTIFACT_BEAMS`), the socket-free emitter probe (`EMITTERS_SILENT_CONTROL_DELIVERED_DETACHED`, below), no Mix/IEx/ExUnit, kernel and Elixir logger env, `PRIMARY_NONE`, `HANDLERS_EMPTY`, `MODULE_LEVELS_EMPTY`, a fresh call of the unchanged `Diagnostics.check/0` = `DIAGNOSTICS_OK`, ets telemetry registry, no inet ports or sockets. | the only qualifying run |
| untreated (refusal control) | `telelem_untreated` / `sys.config` | Identical except `APPS_STARTED_EQUAL_REL_EXCEPT_HOOK`, `HOOK_NOT_RUNNING`, `HANDLERS_SSL_HANDLER_ONLY`, `MODULE_LEVELS_SSL_LOGGER_DEBUG_ONLY` and `DIAGNOSTICS_REFUSE logger_handlers_present logger_module_level_permissive`. | control |
| config_control (refusal control) | `telelem.boot` / Sol kernel-only control config | exit exactly 5, zero-byte stdout and stderr | control |
| smoke_non_qualifying | `telelem.boot` / `sys.config`, `-s init stop` | Only its exit status is printed, never in the verdict; its output is neither compared nor printed. Exit 0 with no output would also be seen if the hook had not started at all, so it shows nothing about containment. | no |

**How outputs are compared.** Like `identity`, byte for byte. `verify` captures each VM's stdout and stderr in files under `OUT/verify.XXXXXX` and compares each with `cmp` against an expected file, never through a shell substitution (which would drop trailing newlines and NUL bytes). The treated and untreated runs each require exit 0, stdout equal to their probe lines with every line, including the last, ending in one LF, and zero-byte stderr. The config refusal control requires exit 5 and zero-byte stdout and stderr. So an extra or missing trailing newline, a NUL byte or any other extra byte on either stream is a mismatch. Captured bytes are never printed, so nothing a VM writes is replayed to the terminal: each run prints only its exit status, the byte counts of its two streams and fixed mismatch names (`NAME_exit_RC_not_WANT`, `NAME_stdout_mismatch`, `NAME_stderr_mismatch`). The captures stay in the scratch directory for inspection. The smoke run prints only its exit status; its captures are kept but neither compared nor printed. The capture covers the whole container command, but has no timestamps or markers, so `verify` cannot say where in the boot timeline any output was written. `test/runtime/verify_output_test.exs` runs this script offline, with a stand-in `identity` and `docker`, on synthetic captures.

**Final identity pass.** After all runs, `verify` runs the same `identity` again with the same externally supplied pins: the manifest digest, the byte-exact manifest and `PROVENANCE` (which reruns `provenance` and so rehashes the tools), and the image ID. This is a second check at one later moment, not continuous monitoring. A host change that was reverted before it is not detected. Hence the stable-staging requirement above.

These are post-start observations, one VM per run. **No bootstrap-silence claim is made.** Nothing prevents logging or printing before the hook runs (between `ssl` start and containment, or earlier). Logger events that reach neither stdout nor stderr are not observed. The output comparisons show only what reached the captured stdout and stderr.

**Same-VM requirement for a future bind.** The treated run qualifies only the VM it ran in. Containment changes global, per-VM `:logger` state, so a result from one VM says nothing about another VM, even of the same artifact. A future serving launcher must bind its listener **in the same VM**. Immediately before the bind it must itself require that `telelem_runtime` is running, which implies every application in the closure started and `contain/0` returned `:ok`, and then a fresh `Diagnostics.check/0 == :ok`. A verification run elsewhere does not substitute for that. Nothing here binds, so that check is not implemented.

**Host stability and non-attestation.** The runs show how this image behaves on this host's Docker daemon and kernel at the time of the run. They do not attest the host, the daemon or the image (the image is identified only by its local ID). They are not evidence for another host or a later daemon or kernel. Rerun `verify` where the artifact will run.

## Compiled foreground store entry

These are the in-container and in-VM halves of the `boot-artifact` launcher mode (`scripts/route-store/launch`). They open, fetch and stop a provisioned store. They do not provision, write records, listen or serve.

- **Pre-BEAM (`scripts/route-store/artifact_entry.sh`, a `prebeam` file).** Arguments: `TENANT ROUTE BOOT_SHA256 ARTIFACT_SHA256 COMMIT`. The boot-input manifest digest and the artifact identity are separate arguments. Its steps, in order, all before `erl`:
  1. The mount boundary, using builtins only (`boot_mounts.sh` with `rs_profile artifact`). The read-only mounts are `/opt/artifact/{rt,PROVENANCE,MANIFEST.sha256}` (nothing else of OUT, so no `work/` or verifier scratch), `/opt/route-store/{artifact_entry.sh,boot_mounts.sh,inetrc}`, the lock wrapper and `/sbx/boot`. The only writable mount is `/sbx/store`. There is **no `/tmp`**.
  2. The exact environment, compared entry by entry: NUL-terminated `env -0` entries in C byte order, against a pinned digest. A newline inside a value never becomes an entry boundary.
  3. The pinned `inetrc` bytes.
  4. The mounted artifact (`boot_mounts.sh` `rs_artifact`). The listing must be exact, and `sha256(MANIFEST.sha256)` must equal `ARTIFACT_SHA256`. `rt/` may hold only files and directories, with plain names. The manifest recomputed from the mounted `PROVENANCE` and every `rt/` file must equal `MANIFEST.sha256` byte for byte, so the set and every hash are covered. The `PROVENANCE` commit line must equal `COMMIT`.

  5. The output sinks, last. First stdout (`rs_stdout_sink`): the container's stdout, which must be a pipe, moves to fd 3 and fd 1 becomes `/dev/null`, with the same checks and handling as below; a refusal is the one `entry_stdout_unexpected` line. Then stderr (`boot_mounts.sh` `rs_stderr_sink`). `/dev/null` must be a character device 1:3 that is not a symlink, by its stat, not its name. Then fd 2 is redirected to it. The check and the open run with the original fd 2 held on fd 9 and fd 2 closed, so a failed check or open, dash's own `cannot create` diagnostic included, writes nothing. fd 2 is then restored and fd 9 closed, and the refusal is the one `entry_stderr_unexpected` line. On success fd 9 is closed too, so nothing execed later holds a copy of the original stderr.

  Every traversal, hash, listing and comparison status is checked. Each pipeline stage reports its own exit status, so no stage failure is ignored. None of it needs a writable file system.

  Then it `exec`s the lock wrapper, which execs `erl -mode embedded … -s Elixir.RouteStore.Foreground main …`. Step 5 changes neither the exec line, argv, PID 1 chain, environment nor inherited lock; it adds one inherited descriptor, fd 3. A refusal is exit 5 with one `entry_*` line on the container's original stderr and nothing on stdout.

  **Output after the exec.** From step 5 on, fds 1 and 2 are `/dev/null`, and the container's stdout is reachable only as fd 3, the event channel. Whatever writes to standard output or error stays inside: IO, Logger, `erlang:display`, the emulator's messages, a NIF's `printf`. `RouteStore.Foreground` opens `/proc/self/fd/3` once, requires a pipe, and writes only its fixed JSON events to it, each as one synchronous raw `:file.write` of a complete line of at most 4096 bytes (`PIPE_BUF`) with its newline. Linux puts such a line into the pipe whole or not at all. There is no queued delivery, and no retry after a reported failure. So a successful write means that the whole line is in the pipe, not that anyone read it, and after a failed one neither that line nor any later event arrives: the channel is closed. A `ready` that cannot be written is the teardown and internal (exit 1), and a `stopped` that cannot be written is exit 1. **Limits:** a full pipe with a live reader that does not read blocks the runner in that write, without a deadline, and a stop waits with it; the entry writes at most two events and a pipe normally holds 64 KiB. Not covered: code in the VM that writes to fd 3 on purpose, a native fault that does, and anything a host observer or core dump sees. The lock wrapper's `with-route-store-lock:` lines and the VM's fixed `route-store:` lines are no longer forwarded. Every VM outcome that has a stdout event keeps it, and exit statuses are unchanged. A wrapper refusal (64/69/70/75/78) and the VM's usage, store-directory and lock refusals (exit 2, 2, 4), which have no stdout event, show only as their exit status. This authorizes no serving and changes nothing about core-dump or host policy, or the lifetime observer policy; each remains a separate decision.
- **Same-VM gate (`Telelem.Serve.RuntimeGate`, serving-owned, reusable by a future bind).** It is a pure `check(snapshot, expected)` and never raises. It requires:
  - started `{app, vsn}` set equal to the `.rel`, with the hook `telelem_runtime` 0.1.0 among them;
  - embedded mode, not distributed;
  - Logger level `none`, no handlers and no module levels;
  - a fresh, unchanged `Diagnostics.check/0 == :ok`, read last.
- **In-VM order (`RouteStore.Foreground`).** `main/1` returns to `init`, and the runner waits for `{started, started}`, then swaps the SIGTERM handler. The checks then run in this order:
  1. closed args (exit 2);
  2. exact `beam.smp` argv and PID 1 (exit 6);
  3. gate G1 (exit 6);
  4. corroboration after load: the manifest digest, every manifested byte, the `PROVENANCE` commit, and the code path and loaded code from the artifact (exit 6);
  5. trusted store directory (exit 2);
  6. lock L1 through the shared `RouteStore.StoreLock` (exit 4);
  7. env, resolver, mounts (`BootCheck` profile `:artifact`), then the stderr and stdout sinks, then at once the boot inputs (exit 5). The stderr sink (`RouteStore.Foreground.stderr_sink/2`) requires this VM's open fd 2 (`/proc/self/fd/2`, which stat follows to the open file) and `/dev/null` (lstat) to be the null device by stat (character device, `st_rdev` 1:3) and the same device and inode. Anything else, a stat failure included, is the fixed refusal `stderr_unexpected`, written as a stdout event only, with no stderr line, path or value; the boot inputs are then never read. The stdout sink (`stdout_sink/3`) follows: the same check on fd 1, and an open event channel, else `stdout_unexpected`, likewise as an event only (or, without a channel, as the exit status only). The order is fixed in `boot_checks/1`. The boot inputs go through `BootCheck.inputs_with_auth/1`, the first read of key material: the same checks as `inputs/1` (which stays summary-only), also returning the validated downstream material, the exact certificate DER and the key file's single PEM entry `{tag, der}` (a PKCS#8 key stays `{:PrivateKeyInfo, der}`), decoded from the hashed bytes and never re-read by path, and, as separate values, the `Telelem.Sandbox.Bindings` that the check accepted and the manifest's authentication choice (see **Rehearsal authentication**);
  8. a pending stop gives `stopped`/`not_opened`;
  9. lock L2, which must be the same descriptor, device and inode (exit 4);
  10. a fresh gate G2 (exit 6), then the pending-stop check again;
  11. `FileStore.start/1`, then `fetch` (exit 3);
  12. pre-bind, only after a successful fetch: first the **listener-disabled composition**, once (`RouteStore.Foreground.Composition.start/1`). It gets the exact store pid, the tenant and route, and the step-7 bindings and authentication choice, retained and not re-read. It starts a spool-free `Telelem.Instance` (`authority_spool: :none_sandbox_rehearsal`, `max_restarts: 0`) and pins its authority from one bounded child snapshot. It also starts a bounded sandbox `Telelem.Receipts.Store` (contract defaults) and a `Telelem.Serve.Tree`. It then builds the `Telelem.Ops.Context` over that exact store pid, `Ingress.config/1` with the retained bindings and the authentication callback for that choice, `Primary.config/1` over exactly those pids, and `Telelem.Serve.HTTP.init/1` plug options that no listener holds. Each component is unlinked and monitored right after its start (`trap_exit` only for the duration of the start, then restored), so the runner keeps exact monitors and no link. Nothing is restarted, re-resolved or reselected. A composition that does not start stops whatever it started itself (bounded); the store is then closed and the result is internal (exit 1). Then the same lifecycle check as the final decision below runs (a known store DOWN or dead store pid → the composition stopped, `store_down`, no close; a lost component → teardown, internal; a known stop → `stopped`/`closed` only after the teardown returned `:ok`; see **Close and deadline**), which skips the rest. Otherwise a fresh gate G3 (`RuntimeGate.run/1`, whose last read is a fresh `Diagnostics.check/0`), and on exactly `:ok`, with nothing in between, the bind step, given that material: in production a private constant that ignores it, returns `:ok` and binds nothing. It must return exactly `:ok` (a step that binds, which nothing here selects, returns `{:ok, %Telelem.Serve.Listener{}}`; the runner then stops that listener before the composition; such a step must pass the same full G3 gate as the listener's final check; `Listener.start/4` also arms the runner-loss fence before it listens, which halts the VM with status 1 and no output if the runner dies without halting it, and which exists only with a listener, so not in production). A G3 refusal with known codes (a proper, non-empty list) is exit 6; any other G3 result (an improper or empty code list included) or any other bind result is internal (exit 1). Each is reported only after the teardown returned `:ok`, else internal. The final decision below runs only when G3 and the bind step both returned exactly `:ok`.

  The final readiness decision (`ready_decision/2`) runs immediately before the `ready` write, with nothing in between. It is keyed to the exact monitored store (monitor ref and pid), and checks in this order:
  1. a pending DOWN of that monitor → `store_down`, exit 1 (after the composition's bounded stop);
  2. the pid not alive → the same;
  3. a component lost (a pending DOWN of one of the composition's exact monitors, or a pinned pid not alive) → teardown, internal (exit 1);
  4. a pending stop → no `ready`; the teardown runs, and `stopped`/`closed` is emitted only if it returned `:ok`;
  5. otherwise `ready`; if it cannot be written, teardown, internal (exit 1).

  Other messages, including other monitors' DOWNs, stay queued and change nothing. A stop, store exit or component exit that arrives during a G3 and bind step that both returned `:ok` is caught there. After `ready`, the loop (`await/2`) acts only on a stop (teardown), the store's own DOWN (composition stop, `store_down`) or a DOWN of one of the composition's exact monitors (teardown, internal). The `ready` event is unchanged by the composition. **No FileStore call and no route-record access happen before G1 and G2.** The lock wrapper itself opened the store directory earlier. G3 and the bind step run with the store open and the record read; neither touches the store, and a G3 pass binds and authorizes nothing.
- **Material scope.** The runner holds the step-7 material as a separate argument and passes it only to the bind step, only after an exact G3 `:ok`. It is not in the readiness context, the composition, the `ready` event, the foreground loop, any event or stderr line, or the store. The step-7 bindings (targets and pinned fixture CA certificates, no key material) are a separate value that only the composition receives. A refusal or skip before the bind step never passes it on, and a bind result other than `:ok` is discarded for the fixed internal output. This is scoping only: the bytes stay in VM memory until garbage collected; nothing zeroizes them or defeats VM introspection.
- **Rehearsal authentication.** The boot manifest's version selects the composition's authentication, and nothing else: no argument, flag or environment variable does. v1 refuses every credential. v2 (`integration/m2a/route-store/README.md`, "Manifest v2") carries the SHA-256 of one client token, never the token. A bearer token with that digest (compared in constant time) becomes the manifest tenant's `rehearsal-client` principal with exactly `:dispatch` and `:receipt_read`: it may send requests and read its own tenant's receipts (`GET /v1/receipts/<request id>` in the same plug options). Another tenant's receipt gets the same 404 as a missing one. The principal has no route permission. A missing, wrong or malformed credential, or a token of fewer than 22 characters before its padding, is `:unauthenticated` before any route, receipt or body read. 22 characters is the shortest token68 that can carry 128 bits; whoever creates the token must make it random. The digest goes only to the composition, not to the bind step, the `ready` event or any output. An unknown choice or a digest that is not 32 bytes is internal (exit 1) before the store opens. **v2 selects no listener:** the bind step is the same constant for both versions, and `ready` still says `listener:"none"` and `serving:"not_authorized"`.
- **Close and deadline.** Every decided exit after `FileStore.start/1` except `store_down` closes the store first (a raise in the runner is internal, without a close). Once the composition started, that close is the **teardown**. It first runs the composition's bounded stop (`Composition.stop/1`: the tree root, the receipts store, then the instance, each `GenServer.stop/3` with 1000 ms; `:ok` only if every stop returned `:ok` and every pinned pid is dead), and then the store close below. Each runs exactly once, and the decision survives only if both returned `:ok`. Teardown takes at most 3 × 1000 + 5000 ms. Every such close (after a failed fetch, at the pre-bind lifecycle check, after a G3 or bind-step refusal, at the final decision and in the foreground loop) is one call, `RouteStore.Foreground.store_stop/1`. It runs `FileStore.stop/2` on exactly the pid `FileStore.start/1` returned (the monitored store, not the registered name), with a fixed 5000 ms timeout. A close that returns `:ok` within the timeout keeps the decision it was made for. A timeout or any other result (a dead pid, an exit reason other than `:normal`) gives the fixed internal output and exit 1: no `stopped`, and no retry, kill or reopen. The VM halts right after that output. A timed-out close means only that the store did not terminate within the bound. The stop request may still be queued in the store when the VM halts. The timeout does not prove that the store's file I/O is quiescent or that anything was rolled back. Nothing in the VM bounds G3 or the bind step. The launcher has no startup deadline (`--startup-deadline-ms` was removed and is refused before any docker call) and cleans up nothing. A startup that hangs, or a launcher that dies, is **unconfirmed**: the container may still run and hold the store lock. Recovery is manual and acts only on a verified, pinned full container ID, never on a name (`scripts/route-store/launch` header, "boot-artifact manual recovery"). The operator must first affirm that every step reaches the same trusted daemon as the launch (a context, socket or endpoint string alone does not establish that) and that the launch's name reservation stayed exclusive throughout; if either, or the container's attribution, is uncertain, take no stop action and leave it unconfirmed. A stop that ends in SIGKILL may keep the close from running or finishing, and the container's absence afterwards shows neither a checked close nor that another writer may take over. `main.exs` (`start`, `boot-validated`) is a separate entry and keeps its unbounded `FileStore.stop/1`.
- **Readiness.** `ready` means only "store open under the lock", with `listener:"none"` and `serving:"not_authorized"`. Exit 0 proves none of that. The decision is not atomic. Each mailbox and liveness check (pre-bind and final) reads one moment, and G3 is a snapshot of separate reads; a SIGTERM (its stop message is sent asynchronously) or a store exit can arrive just after any of them. The loop then handles that event, so `ready` may be followed at once by `stopped` or `store_down`. No check here can make readiness atomic against future signals. A SIGTERM before the handler swap goes to OTP's `init:stop`, which may exit 0 with no event. A boot that never reaches `main/1` is not bounded inside the VM. The caller must key readiness on `ready` and apply its own startup deadline.
- **Shared lock check.** `RouteStore.StoreLock` is now also what `main.exs` uses, with the same argv, message and exit 4. `entry.sh` compiles it in every mode, together with `boot_check.ex` (the shared `main.exs` references both). `boot_check.ex` and `foreground.ex` are `entry_src` files, and the material handoff changed both blobs. Artifacts built before that keep their own pins and remain valid only for their own commits; a fresh artifact build from the commit that contains the handoff is needed and has not been done.

## Historical artifacts (cand4)

cand4 (identity `af78765b52174c9f87944a9af09b822378894f1a85d1283978364a3c94bdee3a`) is a two-pin historical build: the tools from a clean checkout of `cd0c014d8270c25824a55b12276d5dcccedf9d63`, and `--commit 135cc04e9121b76eb70098e10cc49f84da7dfe62` plus the `source-overlay` declaration of `lib/telelem/serve/logger_containment.ex` (`8b2c00cb…`), a file absent from `135cc04` and taken from the `cd0c014` checkout. Its evidence is valid for exactly that tuple. It can be re-verified only with `cd0c014`'s own tools, for example from a detached worktree of `cd0c014`: `scripts/runtime/verify --image-id IMG --commit 135cc04e9121b76eb70098e10cc49f84da7dfe62 --manifest-sha256 af78765b… --out CAND4_OUT`. These tools refuse that tuple: `135cc04` has no `scripts/runtime`, and `cd0c014`'s tool blobs differ from these. Provenance matching was not relaxed to accept it.

The reviewed historical README, with the full two-pin procedure and the caveats of those older tools (which compared identity on normalized shell substitutions, for example), is `git show 7a039b0:scripts/runtime/README.md`. It describes `cd0c014`'s tools, not these.

**Emitter probe.** Both the treated and the untreated run (fixed lines, so both transcripts keep every earlier line in place) run `emitter_probe/2` before `Diagnostics` is read. It attaches one handler, an external fun so telemetry logs nothing, to nine event names. Those are the names the exercised calls make the stock emitters execute: Bandit `request` start, exception and stop, and Thousand Island `connection` start, `recv`, `send`, `async_recv`, exception and stop. It calls the patched emitters directly, with no socket and a benign marker as metadata and data. It requires no delivery, the published return values, and the Thousand Island exception marker set by `exception_span/4` and cleared by `stop_span/3`. As the positive control, it then executes the same nine names itself and requires exactly those, in order. It detaches in an `after` block and requires no handler under `[bandit]` or `[thousand_island]`. `test/runtime/telemetry_patch_test.exs` runs the same function against stock-source copies of each emitter, which report `EMITTER_EVENT_DELIVERED`. Calls into Bandit or Thousand Island from other processes during the probe would also be caught (fail closed). Nothing listens, so none are expected.

## Remaining holds and limits

- **Telemetry producer patch:** the limits are listed under "Telemetry producer patch" above. The artifact probe shows the patched emitters are silent and the loaded code is the artifact's, in one VM. It does not contain logging, and it does not authorize a bind: OTP diagnostic containment, G3, the diagnostics policy, no-bind and A5 are unchanged. Any artifact built before this change carries the stock emitters, and its `PROVENANCE` names other tool digests, so this `verify` refuses it.

- **Partial boot:** `init` ignores `start_boot` errors for *every* application. If a dependency fails to start, `telelem_runtime` cannot start either, so containment does not run and nothing halts. The boot then completes in an untreated or partial state. This is why the bare boot is non-qualifying, and why the future bind must check in the same VM (above). The foreground entry's G3 runs at that point, before a bind step that binds nothing; no real bind exists yet, and G3 has not run in a real artifact VM (a new artifact from this commit is needed).
- **Refusal diagnosis:** the hook reports nothing, so a refusal shows only as status 5. Which code refused is not visible outside the VM.
- **Historical artifacts:** artifacts built by earlier candidates (for example the scratch `fin-X` and `fin-Y`, and cand4, above) are history. Their `PROVENANCE` names earlier tool digests, so `verify` from this candidate refuses them. A new artifact must be built from the commit that contains these tools.
- **Global logger:** `:logger` is global. Containment is a check-then-change on separate reads (a race window), and `ssl` restarting would add its handler again. `Diagnostics` remains a snapshot.
- **Pinned argv and environment:** the foreground entry's exact `beam.smp` argv and environment are derived from the pins observed for this image (the probe's argv, and `boot-validated`'s env without its `cd`). They have not been observed for this entry yet. A mismatch fails closed (exit 6 or 5). It is fixed only by a new commit and a new artifact.
- **No deadline:** `verify` has no outer timeout (see "The hook").
- **Output comparison exercised offline only:** the byte-exact comparison and the no-replay diagnostics are exercised by `test/runtime/verify_output_test.exs` with a stand-in `identity` and `docker` on synthetic captures. No real artifact VM has been run with this `verify` yet (a new artifact from this commit is needed).
- **Stable staging:** a read-only bind does not freeze host bytes. The tools checkout and `OUT` must be trusted and unchanging while `build` and `verify` run (their live `/tools` and `/rt` mounts), and OUT and BOOT_DIR must be trusted, stable staging until the VM exits. The two `identity` passes and the in-VM byte recheck are checks at single moments, the latter corroboration after load.
- **Not reproducible byte for byte:** see "Identity and reproducibility" above.
- **Protocols and ERTS:** protocols are not consolidated. ERTS comes from the image, not the artifact.
- **Trust:** the Docker daemon and the image are trusted.
- **Not covered:** any real run of `launch boot-artifact` (ordinary tests check only its argv and host-directory refusals with a fake docker and its mounts, pre-BEAM list and environment statically, `test/route_store/launch_test.exs`), any run of the foreground entry, startup authorization, TLS and listeners. `test/route_store/foreground_stop_test.exs` runs the entry's decision functions and its production close against a real `FileStore` in a separate, non-distributed test VM, once healthy and once held at the store's existing `:cas_synced` barrier. That test VM is not the artifact VM. The test does not exercise `main/1`, `real_io/3`, the signal handler or the halt. The stderr sink is tested only offline: `rs_stderr_sink` with the image's `/bin/sh` on real device nodes, ordinary files and paths (an open that fails after the check is reached through a test seam that replaces only the stat check, `rs_null_dev`), and `stderr_sink/2` on real stat results and in child VMs whose fd 2 is `/dev/null`, a file or `/dev/zero` (`test/route_store/artifact_entry_test.exs`, `stderr_sink_test.exs`). The stdout sink and the event channel are tested the same way (also `test/route_store/event_channel_test.exs`: real pipes, delivery, a reader that does not read, a reader that is gone). None of these has run in the artifact container or VM.
