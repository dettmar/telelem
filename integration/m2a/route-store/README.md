# Route store: provisioning, boot inputs and lock (M2a, TEL-015 local slice)

```sh
scripts/route-store/provision --store HOST_DIR --tenant local --route chat \
    --deployments a,b --preferred a --fallback-on-refusal true --deadline-ms 5000 --max-attempts 2
```

This creates revision 1 of one route in an empty store. `--retry-failures true` is optional and cannot be changed later: **it lets the gateway send one request to both deployments after most failures, so that it can be billed or executed twice** (`docs/m2a-contracts.md` §2, "Retry after other failures"). The built gateway (`scripts/route-store/boot-artifact`) opens the store; it never creates a route. `scripts/telelem up --sandbox` runs both, and makes new boot inputs with `boot_fixture.exs` from this directory for each start ([sandbox run guide](../../../docs/sandbox.md)). The header of `scripts/route-store/launch` has every option and check of both commands, and manual recovery.

`integration/sdk/run` checks all of it on the built gateway: `integration/sdk/lifecycle.py` provisions, starts, changes, stops, restarts and kills it, and tries every kind of refused start.

## Supported execution platform

- A Linux host with a local docker daemon on the **same kernel** (not Docker Desktop's VM, a remote daemon or rootless/userns-remapped docker; the lock and the FileStore uid checks need the host's inode and uid).
- The pinned runner image from `scripts/setup`. Nothing is fetched; containers run `--network none`.
- `HOST_DIR` on a local filesystem that the lock wrapper allows: ext2/3/4, xfs, btrfs, zfs or tmpfs.

## Provisioning

`provision` → `launch` (host) → one foreground `docker run --rm` → `entry.sh` (container) → `with-route-store-lock /sbx/store` → `elixir` → `erl` → `beam.smp` → `main.exs` → `Telelem.Ops.FileStore`.

| Step | Where | What |
| --- | --- | --- |
| Host checks | host, before docker | `HOST_DIR` absolute, canonical, a real directory owned by the caller, not group/other-writable; no world-writable non-sticky ancestor; does not overlap `/etc/telelem`, `/var/lib/telelem`, `/run/telelem`, `/run/secrets` or the checkout. These are defense in depth only. |
| Writer environment | container | Runner image, `--network none`, `--read-only` rootfs, `--cap-drop ALL`, no-new-privileges, the caller's uid/gid, private `/tmp` tmpfs, `ERL_INETRC` hosts-only. Read-only mounts: the five store sources, `scripts/route-store`, the wrapper. The only writable host path is `HOST_DIR`, at `/sbx/store`. |
| Compile | container, before the lock | `elixirc --warnings-as-errors` of `ops/boundary.ex`, `ops/plan_digest.ex`, `ops/file_store.ex`, `route/revision.ex`, `sandbox/path_policy.ex` and `scripts/route-store/store_lock.ex` into `/tmp`. So it runs the checkout's current code. |
| Lock | container | `exec` of the wrapper on `/sbx/store`, which locks the directory and execs into the BEAM. The BEAM is the container's PID 1 and holds the locked descriptor. |
| Trusted directory | BEAM | Before any FileStore call: `/sbx/store` must be normalized, strictly below the sandbox root `/sbx` (the read-only rootfs), outside the denied roots, and reached without symlinks or world-writable directories (`PathPolicy`). This is the m2a-contracts §3 / `Sandbox.Bootstrap` contract. |
| Lock check | BEAM | Before any FileStore call: `TELELEM_ROUTE_STORE_LOCK_FD/DIR` are present, `/proc/self/fd/FD` is the store's inode, and `/proc/self/fdinfo/FD` shows an exclusive `FLOCK` on that inode. Otherwise the BEAM exits 4 and touches nothing. |
| Provision | BEAM | `Revision.new/1` (rev 1), then `FileStore.provision/3`: create-only. `already_provisioned` and `interrupted_provision` are refusals (exit 3). |

stdout carries one compact JSON object per line: `provisioned`, or `error` with a `reason`. Diagnostics go to stderr with a `route-store:` prefix, or `with-route-store-lock:` for wrapper refusals.

## Boot inputs

BOOT_DIR holds exactly `manifest.json`, `bootstrap.json`, `fixture-ca.pem`, `downstream-cert.pem`, `downstream-key.pem` and the files of the manifest's version. Anything else is refused, `route.rec` included, and the manifest has no role for it.

**Manifest.** It has the closed shape `{"version":"telelem.route_store.boot_manifest.v1","tenant_id":T,"store_root":"/sbx/store","files":{ROLE:{"bytes":N,"sha256":H}}}`, with exactly the four roles `bootstrap`, `fixture_ca`, `downstream_cert` and `downstream_key`. A key repeated in any of its objects is refused, in every version. File names are fixed per role and never taken from the manifest. Its own SHA-256 is given independently on argv.

**Files.** `boot_check.ex` checks each file without following symlinks: it must be singly linked, and the check opens it once (the handle's inode must equal the walked inode). Its length and digest must match the manifest, and the check decodes only the bytes it hashed. The one file read more than once is the fixture CA: `Sandbox.Bootstrap` rereads it by its `ca_file` path, once per fixture target, and those rereads are not hashed (see below). The key file must not be group- or other-readable. The manifest tenant, the bootstrap tenant and `--tenant` must all be equal. `sandbox_store_root` must be `/sbx/store`. Every fixture target must use `ca_file: /sbx/boot/fixture-ca.pem`, never an inline `ca_pem`. `Sandbox.Bootstrap.from_map/2` then builds the bindings, rereading the CA file itself for each target. Boot compares each returned target’s ordered DER certificate list with the list decoded from the originally hashed PEM. The reread PEM bytes are neither hashed nor compared for equality.

**Certificate and key.** The downstream certificate must be one canonical non-CA certificate, and the key one unencrypted EC P-256/P-384 key or an RSA key whose modulus is at least 2048 bits long (its actual bit length, not its byte width). The match is in memory: sign a fixed message with the key and verify it with the certificate's public key. No TLS, no socket.

**Manifest v2.** `"version":"telelem.route_store.boot_manifest.v2"` has the same top-level keys and four roles, plus `client_token_sha256` in the fixed file `client-token.sha256`. That file is the SHA-256 of a client bearer token as exactly 64 lowercase hex characters, no newline, never the token itself. v2 alone makes the VM authenticate this one token and listen on container loopback, for a synthetic rehearsal (`scripts/runtime/README.md`, "Synthetic rehearsal"). With v1 it never listens.

**Manifest v3.** `"version":"telelem.route_store.boot_manifest.v3"` is v2 plus the role `operator_token_sha256` in the fixed file `operator-token.sha256`, in the same form. The two digests must differ. That VM does everything a v2 one does, and also lets the operator's token, and no other, read and change the route (`scripts/runtime/README.md`, "Route operations"). `boot_fixture.exs` writes such a directory with `--client-token-sha256` and `--operator-token-sha256`. Such a run may change `route.rec`, so a check that the record is unchanged does not fit it.

**Trust assumptions (not established here).** The local docker daemon and the approved image are trusted; the launcher does not establish the image's provenance. BOOT_DIR is a trusted local staging directory. The read-only bind only stops the container from writing it, and nothing makes the host copy immutable. Hashing each file once and decoding only those bytes narrows the window between check and use; it does not protect against a host writer. The fixture CA's unhashed per-target rereads by `Sandbox.Bootstrap` are compared by their certificates only, so a host-side swap to a file with the same certificates would not be seen. The certificate's validity period, its chain to any CA and its suitability for a real TLS handshake are not checked.

## Exit status

| Status | Meaning |
| --- | --- |
| 0 | provisioned, or an orderly stop |
| 2 | usage, trusted-directory contract failure, host-side precondition or missing prerequisite |
| 3 | the store refused (`not_provisioned`, `interrupted_provision`, `already_provisioned`, a validation error, ...) |
| 4 | the writer does not hold the lock |
| 5 | `boot-artifact`: a boot check refused; no FileStore call was made |
| 75 | busy: another wrapped writer holds the store; nothing ran |
| 64, 69, 70, 78 | other wrapper refusals |
| 125–127 | docker or exec failure |
| 128+N | killed by signal N, e.g. 137 |

## Lock lifetime

The lock is taken inside the container before the writer's VM starts. It is held by the container's PID 1 (the BEAM) until that process exits, and the kernel releases it on exit, including SIGKILL.

**The docker client is not the lock holder.** If the client is SIGKILLed, the container keeps running and keeps the store locked. Every other writer then gets 75 (fail safe) until the container has ended. Follow "manual recovery" in the header of `scripts/route-store/launch`: act only on the verified full container ID.

## Not established (unverified limits)

- **In-flight file calls.** The SIGKILL in `lifecycle.py` lands at quiescence, after an acknowledged change. A kill during the temp write, `fsync` or `rename` is not injected (that needs FileStore's barrier hooks inside the real command). FileStore's documented behavior applies: the outcome is whatever reached the disk, the next start opens main or refuses `interrupted_provision`, and an un-acked write may or may not have landed.
- **Power loss or kernel crash.** Not tested. There is no directory `fsync`, so a completed rename can be lost. No durability, rollback-resistance or freshness claim is made (FileStore moduledoc).
- **Interrupted provision** is reproduced by planting the staged file, not by killing a real `provision` between `fsync` and `rename`.
- **Two concurrent real provisions.** Provisioning is too short to hold open without a hook. Contention against it is shown with a wrapped holder on the host and against a running gateway.
- **Docker itself.** Not tested: daemon restart, `live-restore`, or `docker kill` of a container whose client is attached elsewhere.
- **Immutable path.** The wrapper's assumption holds: whoever controls `HOST_DIR`'s ancestors can swap the directory (store-lock README, test 9). The host-side ancestor check is a snapshot, not a guarantee.
- **Wrapper exit-code collisions.** The writer's own codes (2/3/4) do not collide with the wrapper's, but a signal status (128+N) can come from either the BEAM or the client. Use stdout events and stderr prefixes when the difference matters.
- **Boot checks.** The refused starts in `lifecycle.py` are representative, not exhaustive. `test/route_store/boot_check_test.exs` covers every refusal code except `file_changed` and `bootstrap_ca_not_pinned`, which need a file swapped during the check; that is not injected. The mount policy exists twice, in `boot_mounts.sh` (before any BEAM) and `BootCheck.mounts/1` (the VM's recheck); that test keeps them equal on every case it holds, and agreement outside those cases is not proven. Since the shell refuses first, the VM's own env and mount refusals are shown only in ExUnit.
- **Mounts.** That a host submount is not carried in, and that no propagation tag appears, is shown by `docker inspect` and by the entry's check on the real mountinfo. A host submount below a source, or a shared or slave bind, is not set up. The expected env and mount sets are tied to this image, docker 29.10.0 and runc; another runtime may add mounts or variables and is then refused.
