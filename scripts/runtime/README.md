# Listener-free compiled runtime artifact (M2a staged runtime)

This builds and checks an offline, compiled OTP runtime artifact for `telelem`. It boots that artifact with plain `erl`, with no listener. Once every dependency has started, a compiled step owned by the serving code contains OTP `ssl`'s own logger state. If that step runs and finds a state other than the pinned one, the boot halts with status 5.

This is **not** a launcher. It does not take the route-store lock, start the gateway or authorize startup or serving. It opens no socket, does no TLS handoff and calls no provider. `VERIFY_PASS` is not a serving or startup authorization.

### The reviewed candidate (historical, not a forward build)

The commands below reproduce the reviewed candidate as it was built. They are **not** a build from committed source going forward. Two pins are needed:

- **Tools checkout:** a clean checkout at exactly `cd0c014d8270c25824a55b12276d5dcccedf9d63`, which supplies `scripts/runtime/*` and the overlay file `lib/telelem/serve/logger_containment.ex`. In that checkout the overlay file has the SHA-256 that `source-overlay` specifies, `8b2c00cb…0174bac`.
- **Source commit:** `--commit 135cc04e9121b76eb70098e10cc49f84da7dfe62`. Its `lib/` does not contain `logger_containment.ex`, so the overlay adds a new file to the archive input and does not replace one.

`--commit cd0c014…` is refused. That commit already contains the overlay path, and `provenance` accepts overlay files only if they are absent from `--commit`. A forward build from committed source would drop the `source-overlay` line and build from a commit that contains the file. That changes a tool digest, and with it `PROVENANCE`. It has not been done here, and nothing here claims anything about it.

`verify` does not check which commit the tools checkout is at. It checks only the digests of the tool files and the overlay file (see below), so the checkout pin is a procedure for the operator, not something the scripts check.

```sh
# run from the root of the clean tools checkout
test "$(git rev-parse HEAD)" = cd0c014d8270c25824a55b12276d5dcccedf9d63
test -z "$(git status --porcelain --untracked-files=no)"
IMG=sha256:6ca63bb1d9663e289550cefe7861b4f28ee9d670a8164b4591a6729dd4db6dc5   # approved runner image ID
C=135cc04e9121b76eb70098e10cc49f84da7dfe62                                    # source commit (no overlay file)
OUT=/abs/new/dir      # absolute, must not exist, outside the checkout, canonical existing parent
scripts/runtime/build  --image-id "$IMG" --commit "$C" --out "$OUT"
#   last line: rt-build: artifact identity (sha256 of MANIFEST.sha256) <ID>
#   record <ID> separately from OUT
scripts/runtime/verify --image-id "$IMG" --commit "$C" --manifest-sha256 <ID> --out "$OUT"
```

**Keep the checkout and the artifact stable while the scripts run.** Both scripts bind-mount live host directories into their containers: the tools directory as `/tools`, and for `verify` also `OUT/rt` as `/rt`. Those mounts are read-only inside the container, but nothing stops a change on the host. Identity is checked once, before the containers start. A concurrent change on the host to the tools, the overlay file, the git objects or `OUT` during the run is not reliably detected. `build` re-hashes each staged overlay copy against its `PROVENANCE` digest right after copying it, but it does not re-hash the tools mounted at `/tools`. `verify` ends with a manifest comparison, but only against the on-disk `MANIFEST.sha256` (see "Runtime check"). Run both scripts only from a trusted checkout, on a trusted `OUT` that nothing else writes to while they run.

## Inputs, provenance and identity

`provenance COMMIT IMAGE` prints the expected `PROVENANCE`. It is derived only from:

- the commit's git objects (tree, and `mix.exs`, `mix.lock` and `lib`);
- the image ID;
- `source-overlay`: new source files, each with its SHA-256. Each must be `lib/….ex`, must not exist in `--commit`, so no pinned file is replaced, and must be a regular file in the tools checkout with exactly that digest. The current overlay is `lib/telelem/serve/logger_containment.ex`. It is absent from `135cc04` and present in the `cd0c014` checkout, which is why the historical build pairs those two commits (above).
- the SHA-256 of every tool file in this directory. `README.md` is not part of the snapshot.
- the `hex-closure` tarball digests, each checked against the commit's `mix.lock`.

`build` writes this as `OUT/PROVENANCE` and then builds. `MANIFEST.sha256` covers `PROVENANCE` and every file of `rt/`.

### Identity and reproducibility

**Identity** is the SHA-256 of `MANIFEST.sha256`. `verify` requires it as `--manifest-sha256`, supplied independently of the directory. Before any container runs, `verify` checks three things:

- `sha256(MANIFEST.sha256)` must equal `--manifest-sha256`, and the manifest recomputed from `OUT` must equal `MANIFEST.sha256`.
- `PROVENANCE` must equal what `provenance` prints now for `--commit` and `--image-id`. That means the same commit objects, the same overlay digests (the overlay file is re-hashed in the tools checkout), the same tool digests as the verifier's own files, and the same Hex digests.
- The image must be present locally under exactly that ID.

These comparisons are made in bash on command-substitution output (`$(…)` and `$(cat …)`), which drops trailing newlines and discards NUL bytes. So "equal" means equal after that normalization, not byte for byte. The manifest digest itself is compared as a full SHA-256 of the file.

Supplying a different identity or a different commit fails before any boot or scratch directory is created.

**Reproducibility is a separate property, and it does not hold byte for byte.** Two fresh builds from identical `PROVENANCE` have the same file set but different identities. The difference is in Elixir-compiled `.beam` files only, and there only in the `ExCk` chunk (Elixir type-checker data), in one earlier pair also in `Dbgi` (debug info). Every executable chunk is identical. The number of differing files varies between pairs (70, then 3). So the identity pins *one built artifact*. An independent rebuild does not reproduce that digest; it can only be compared chunk by chunk. A reviewer who wants to boot the reviewed bytes must use the reviewed `OUT` directory and its identity.

## Build (`build`, `build.sh`, `telelem_rt_build.erl`)

- **Container:** the image is used only by its full local ID, with `--pull never`. Every container step runs with `--network none`, a read-only rootfs, `--cap-drop ALL`, no-new-privileges, the caller's uid/gid and `env -i` with a fixed environment.
- **Source:** `git archive COMMIT mix.exs mix.lock lib`, plus the overlay files, each copied and then re-hashed. Nothing from `_build/`, `deps/`, `.cache/` or `tmp/` is reused.
- **Dependencies, without `mix deps.get`:** Hex needs its registry cache for that even offline, and that cache cannot be verified. Hex's own unpacker (`mix_hex_tarball`) must report the pinned inner and outer checksums for each tarball. Mix then runs `deps.compile` and `compile --no-deps-check --warnings-as-errors` with `MIX_ENV=prod`.
- **Boot hook app `telelem_runtime`:** built from `telelem_runtime.app` and `telelem_runtime_app.erl`. It depends on `kernel`, `stdlib`, `ssl` and `telelem`, so it can start only when every application in the closure is running, and it is started last.
- **Closure:** resolved from the `.app` files, starting at `telelem_runtime`. It must equal `app-closure`: 21 apps, plus `castore` recorded as absent. Each app's `ebin/` gets exactly `APP.app` plus its declared `.beam` files, which leaves out, for example, the undeclared ASN.1 compiler modules in OTP's asn1 `ebin/`. `priv/` is copied as is.
- **Release files:** `systools:make_script` with `no_dot_erlang` and `warnings_as_errors`, with every path under `$TELELEM`. `sys.config` is copied byte for byte (SHA-256 `b622309e…8dc3`, the Sol treatment file).

## Static check (`telelem_rt_build:check/1`)

`build` runs it at the end of the build, and `verify` runs it again, in a container, on `rt/` mounted read-only. It makes **selected structural checks** of staged bytes that are already trusted. Its inputs are `rt/` and the tool files `app-closure` and `sys.config`. It checks:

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
| treated | `telelem_verify` / `sys.config` | Exactly the target sequence from **this one VM**: argv exact with PID 1, embedded mode, started apps = the full `.rel` (`APPS_STARTED_EQUAL_REL`), `HOOK_RUNNING`, code path = artifact, every loaded module from the artifact or preloaded in ERTS, apart from the probe itself from `/probe` (`LOADED_FROM_ARTIFACT_OR_PRELOADED`), hook/containment/`Diagnostics` loaded code = the artifact beams (md5), no Mix/IEx/ExUnit, kernel and Elixir logger env, `PRIMARY_NONE`, `HANDLERS_EMPTY`, `MODULE_LEVELS_EMPTY`, a fresh call of the unchanged `Diagnostics.check/0` = `DIAGNOSTICS_OK`, ets telemetry registry, no inet ports or sockets. | the only qualifying run |
| untreated (refusal control) | `telelem_untreated` / `sys.config` | Identical except `APPS_STARTED_EQUAL_REL_EXCEPT_HOOK`, `HOOK_NOT_RUNNING`, `HANDLERS_SSL_HANDLER_ONLY`, `MODULE_LEVELS_SSL_LOGGER_DEBUG_ONLY` and `DIAGNOSTICS_REFUSE logger_handlers_present logger_module_level_permissive`. | control |
| config_control (refusal control) | `telelem.boot` / Sol kernel-only control config | exit exactly 5, empty stdout and stderr | control |
| smoke_non_qualifying | `telelem.boot` / `sys.config`, `-s init stop` | Printed only, never in the verdict. Exit 0 with no output would also be seen if the hook had not started at all, so it shows nothing about containment. | no |

**How outputs are compared.** `verify` captures each VM's stdout and stderr in files and compares them in bash as `$(cat FILE)` against the expected text. Command substitution drops trailing newlines and discards NUL bytes. So "exactly" in the table means exact after that normalization, and "empty" means empty after normalization, not zero bytes. The capture runs from the start of the container command. It covers the whole VM run, but has no timestamps or markers, so `verify` cannot say where in the boot timeline any output was written. The smoke run is printed and not compared.

**Final manifest comparison.** After all runs, `verify` recomputes the manifest from `OUT` and compares it with the `OUT/MANIFEST.sha256` file on disk. This is a comparison with that file only. It does not check `--manifest-sha256` again, rerun `provenance` or hash the tools again, so it is not a second independent pin check. It does not reliably detect concurrent host changes: a change that was reverted before the comparison, a change to both `rt/` and `MANIFEST.sha256`, or a change to the tools would not be caught. Hence the stable-checkout requirement at the top.

These are post-start observations, one VM per run. **No bootstrap-silence claim is made.** Nothing prevents logging or printing before the hook runs (between `ssl` start and containment, or earlier). Logger events that reach neither stdout nor stderr are not observed. The treated and untreated runs each require their exact, nonempty probe stdout after normalization, and stderr that is empty after normalization. Only the config refusal control requires both stdout and stderr to be empty after normalization. The smoke run is separate and non-qualifying. These comparisons show only what reached the captured stdout and stderr, after normalization. They do not place any output in the boot timeline, and it is not a claim about logger output elsewhere or during boot.

**Same-VM requirement for a future bind.** The treated run qualifies only the VM it ran in. Containment changes global, per-VM `:logger` state, so a result from one VM says nothing about another VM, even of the same artifact. A future serving launcher must bind its listener **in the same VM**. Immediately before the bind it must itself require that `telelem_runtime` is running, which implies every application in the closure started and `contain/0` returned `:ok`, and then a fresh `Diagnostics.check/0 == :ok`. A verification run elsewhere does not substitute for that. Nothing here binds, so that check is not implemented.

**Host stability and non-attestation.** The runs show how this image behaves on this host's Docker daemon and kernel at the time of the run. They do not attest the host, the daemon or the image (the image is identified only by its local ID). They are not evidence for another host or a later daemon or kernel. Rerun `verify` where the artifact will run.

## Remaining holds and limits

- **Partial boot:** `init` ignores `start_boot` errors for *every* application. If a dependency fails to start, `telelem_runtime` cannot start either, so containment does not run and nothing halts. The boot then completes in an untreated or partial state. This is why the bare boot is non-qualifying, and why the future bind must check in the same VM (above). Nothing here does that yet.
- **Refusal diagnosis:** the hook reports nothing, so a refusal shows only as status 5. Which code refused is not visible outside the VM.
- **Historical artifacts:** artifacts built by earlier candidates are history. Their `PROVENANCE` names earlier tool digests, so `verify` from this candidate refuses them. They are not the approved artifact. The reviewed candidate itself is historical too: it pairs the `cd0c014` tools checkout with source `135cc04` (top).
- **No deadline:** `verify` has no outer timeout (see "The hook").
- **Stable inputs required:** the live tools and `rt/` mounts, and the one-time identity check, require a trusted, unchanging checkout and `OUT` for the whole run (top).
- **Global logger:** `:logger` is global. Containment is a check-then-change on separate reads (a race window), and `ssl` restarting would add its handler again. `Diagnostics` remains a snapshot.
- **Source overlay:** the overlay file is identified by digest. It is committed in `cd0c014`, but the build still takes it from the working tree on top of `135cc04`. Before any release, drop the `source-overlay` line and build from a commit that contains the file. That is a new `PROVENANCE` and a new artifact, and it has not been done. Tool files are identified by digest only.
- **Not reproducible byte for byte:** see "Identity and reproducibility" above.
- **Protocols and ERTS:** protocols are not consolidated. ERTS comes from the image, not the artifact.
- **Trust:** the Docker daemon and the image are trusted.
- **Not covered:** store lock, foreground launcher, signals, startup authorization, TLS and listeners.
