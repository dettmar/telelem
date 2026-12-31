#!/bin/sh
# Container entry point of the compiled-artifact foreground store mode (M2a, TEL-015).
# Runs INSIDE the approved runner image (by ID, --network none, read-only rootfs, env -i
# with a fixed list). Do not run it on the host. The host launcher that starts it is a
# separate change; this file only defines what must hold inside the container.
#
#   /bin/sh /opt/route-store/artifact_entry.sh TENANT ROUTE BOOT_SHA256 ARTIFACT_SHA256 COMMIT [MAX_STREAMS]
#
#   TENANT ROUTE     ids [a-zA-Z0-9_-]{1,64} not starting with "-" (they become -s
#                    arguments of erl)
#   BOOT_SHA256      SHA-256 of /sbx/boot/manifest.json (boot inputs; BootCheck.inputs_with_auth/1)
#   ARTIFACT_SHA256  the artifact identity: SHA-256 of MANIFEST.sha256, supplied
#                    independently of the artifact directory
#   COMMIT           the 40-hex source commit the artifact's PROVENANCE must name
#   MAX_STREAMS      optional: an operator's number of streams at once, 1 to 99999, in place
#                    of the one that the VM works out (Telelem.Serve.Sizing)
#
# Fixed mounts (each a non-recursive, private bind; BootCheck and boot_mounts.sh hold
# the same closed set):
#   read-only  /opt/artifact/rt, /opt/artifact/PROVENANCE, /opt/artifact/MANIFEST.sha256
#              (the build's OUT/rt, OUT/PROVENANCE, OUT/MANIFEST.sha256; nothing else of
#              OUT), /opt/route-store/{artifact_entry.sh,boot_mounts.sh,inetrc},
#              /opt/lock/with-route-store-lock, /sbx/boot
#   writable   /sbx/store only. No /tmp.
#
# Before the first and only VM, in this order (refusal: exit 5 and one fixed
# "route-store: boot refused: entry_CODE" line on stderr, nothing on stdout):
#   1. the mount boundary (/proc/self/mountinfo), shell builtins only, so no program
#      runs from an unchecked mount;
#   2. the exact environment, entry by entry (NUL boundaries, not lines);
#   3. the pinned resolver bytes;
#   4. the mounted artifact (boot_mounts.sh rs_artifact): exactly MANIFEST.sha256,
#      PROVENANCE and rt/ under /opt/artifact; sha256(MANIFEST.sha256) =
#      ARTIFACT_SHA256; rt/ holds only regular files and directories with names of
#      [A-Za-z0-9._+-]; the manifest recomputed from the mounted PROVENANCE and every
#      mounted rt/ file hashes to ARTIFACT_SHA256 (so the set and every byte hash are
#      the manifested ones); the PROVENANCE commit line is COMMIT.
#   Every traversal, hash, listing and comparison status is checked (no pipeline
#   stage's failure is ignored); none of it needs a writable file system.
#   5. the output sinks, last. First stdout (boot_mounts.sh rs_stdout_sink): the
#      container's stdout, which must be a pipe, moves to fd 3 and fd 1 becomes
#      /dev/null; refusal entry_stdout_unexpected. Then stderr (rs_stderr_sink), with the
#      same checks and handling of the null device: /dev/null must be a
#      character device 1:3 and no symlink, then fd 2 is redirected to it. The check
#      and the open run with the original fd 2 held aside and fd 2 closed, so a failed
#      check or open (dash's own diagnostic included) writes nothing; fd 2 is then
#      restored, and the refusal is the one entry_stderr_unexpected line.
# Every refusal above, and a usage error, is written to the container's original
# stderr. From step 5 on, fds 1 and 2 are /dev/null: nothing the lock wrapper, erl or the
# VM writes to stdout or stderr leaves the container (the wrapper's
# "with-route-store-lock:" lines and RouteStore.Foreground's fixed "route-store:" lines
# included). Exit statuses are unchanged. fd 3 is the only way to the container's stdout.
# RouteStore.Foreground writes only its fixed JSON events to it, one whole line at a time,
# so a caller sees the same events there as before. It re-checks its own open fds 1 and 2
# by device and inode, and that fd 3 is a pipe, before it reads any key material
# (stdout_unexpected, stderr_unexpected, exit 5). This authorizes no serving and changes
# nothing about core-dump or host policy, or the lifetime observer policy; each remains a
# separate decision.
# Before step 5 it sets the soft limit of open files to the hard one, but to no more than
# 65536: docker's usual soft limit, 1024, would allow only 274 streams at once. This refuses
# nothing: the VM reads the limit that it really has and sizes itself by it
# (Telelem.Serve.Sizing).
# It also works out how large the VM's own tables have to be (boot_mounts.sh rs_vm_sizes):
# +S, the scheduler threads that the VM has, from the CPUs and their quota, and +P, the most
# processes, from the memory and MAX_STREAMS. Erlang's own are one thread for each CPU of the
# host, whatever the container may use, and 1048576; in a small container that is about
# 33 MiB for nothing. Neither limits the gateway, and Erlang still chooses how many of the
# threads it uses. Refusal, if the CPUs or the memory cannot be read: entry_vm_sizes.
# Then exec the lock wrapper on /sbx/store, which execs erl, which execs beam.smp: one
# PID (the container's PID 1), holding the locked descriptor. erl boots the artifact in
# embedded mode, so only the artifact's code runs; RouteStore.Foreground (in the
# artifact) does the in-VM gates before any FileStore call. There is no compiler,
# elixir or Mix here. The +sbwt flags stop idle scheduler threads (normal, dirty CPU and
# dirty I/O) from spinning before they sleep; they are part of the argv that the VM checks.
#
# Trust: a read-only bind does not freeze the host's bytes. The host directory that
# holds the artifact (and BOOT_DIR) must be trusted, stable staging that nothing
# untrusted writes from the host checks until the VM exits. The in-VM recheck of the
# artifact is corroboration after load, not the pre-load boundary.
set -eu

[ $# = 5 ] || [ $# = 6 ] || { echo "route-store: artifact_entry.sh: usage: TENANT ROUTE BOOT_SHA256 ARTIFACT_SHA256 COMMIT [MAX_STREAMS]" >&2; exit 2; }
tenant=$1 route=$2 boot_sha=$3 artifact_sha=$4 commit=$5 max_streams=${6-}
usage_bad() { echo "route-store: artifact_entry.sh: bad $1" >&2; exit 2; }
for _id in "$tenant" "$route"; do
  case $_id in '' | -* | *[!a-zA-Z0-9_-]*) usage_bad id ;; esac
  [ ${#_id} -le 64 ] || usage_bad id
done
case $boot_sha$artifact_sha$commit in *[!0-9a-f]*) usage_bad digest ;; esac
[ ${#boot_sha} = 64 ] && [ ${#artifact_sha} = 64 ] && [ ${#commit} = 40 ] || usage_bad digest
if [ $# = 6 ]; then
  case $max_streams in '' | 0* | *[!0-9]*) usage_bad max_streams ;; esac
  [ ${#max_streams} -le 5 ] || usage_bad max_streams
fi

boot_refuse() { echo "route-store: boot refused: $1" >&2; exit 5; }

# 1. Mounts first: everything below runs from the filesystem this has shown to be the
# closed, static set.
[ -f /opt/route-store/boot_mounts.sh ] || boot_refuse entry_mount_check_missing
. /opt/route-store/boot_mounts.sh
rs_mounts /proc/self/mountinfo || boot_refuse "entry_$RS_MOUNTS_CODE"

# 2. Exact environment, entry by entry (rs_env_exact: NUL-terminated `env -0` entries in
# C byte order, every pipeline status checked). The expected entries are exactly:
#   ERL_CRASH_DUMP_SECONDS=0
#   ERL_INETRC=/opt/route-store/inetrc
#   HOME=/nonexistent
#   LANG=C.UTF-8
#   PATH=/usr/local/bin:/usr/bin:/bin
#   PWD=/
# and env_sha256 is the SHA-256 of those six entries, each followed by one NUL, in that
# order (test/route_store/artifact_entry_test.exs recomputes it from this list).
env_sha256=1a9ece432e4132ad89b4beb7bd5220b8f2153e563561fa36d5caf49e0062e6b7
rs_env_exact "$env_sha256" || boot_refuse entry_env_unexpected

# 3. Pinned resolver bytes: hosts-file lookup only (scripts/route-store/inetrc). Every
# command's status is checked.
inetrc_size=181
inetrc_sha256=37ff36d2a9872d2d3c535e46ee638f98796f8da6281893826537b32f9f8704a8
[ "$ERL_INETRC" = /opt/route-store/inetrc ] || boot_refuse entry_resolver_unpinned
[ -f "$ERL_INETRC" ] && [ ! -L "$ERL_INETRC" ] || boot_refuse entry_resolver_unpinned
got=$(LC_ALL=C /usr/bin/stat -c %s -- "$ERL_INETRC" 2>/dev/null) || boot_refuse entry_resolver_unpinned
[ "$got" = "$inetrc_size" ] || boot_refuse entry_resolver_unpinned
got=$(/usr/bin/sha256sum 2>/dev/null <"$ERL_INETRC") || boot_refuse entry_resolver_unpinned
[ "$got" = "$inetrc_sha256  -" ] || boot_refuse entry_resolver_unpinned

# 4. The mounted artifact, before erl loads anything from it (rs_artifact: exact
# listing, identity, entry kinds and names, every manifested byte, PROVENANCE commit;
# every traversal, hash and comparison status checked). Its subshells cd, so the VM
# still starts with PWD=/ and no OLDPWD.
A=/opt/artifact
rs_artifact "$A" "$artifact_sha" "$commit" || boot_refuse "entry_$RS_ARTIFACT_CODE"
R=$A/rt/releases/0.1.0

# The open files (see the header): `ulimit` is a builtin of this shell.
files=$(ulimit -H -n) || files=
case $files in
  unlimited) files=65536 ;;
  '' | *[!0-9]*) files= ;;
  *) [ "$files" -le 65536 ] || files=65536 ;;
esac
[ -z "$files" ] || ulimit -S -n "$files" 2>/dev/null || :

# The VM's own sizes (see the header).
cpus=$(/usr/bin/nproc 2>/dev/null) || cpus=
rs_vm_sizes "$cpus" /proc/meminfo /sys/fs/cgroup "$max_streams" || boot_refuse entry_vm_sizes

# 5. The output sinks, immediately before the final exec (see the header): after them,
# fds 1 and 2 are /dev/null for the shell and everything it execs, and fd 3 is the
# container's stdout.
rs_stdout_sink /dev/null || boot_refuse entry_stdout_unexpected
rs_stderr_sink /dev/null || boot_refuse entry_stderr_unexpected
exec /opt/lock/with-route-store-lock /sbx/store -- \
  /usr/local/lib/erlang/bin/erl +sbwt none +sbwtdcpu none +sbwtdio none \
  +S "$RS_VM_SCHEDULERS" +P "$RS_VM_PROCESSES" \
  -mode embedded -boot_var TELELEM "$A/rt" -noinput \
  -boot "$R/telelem" -config "$R/sys.config" \
  -s Elixir.RouteStore.Foreground main "$tenant" "$route" "$boot_sha" "$artifact_sha" "$commit" ${max_streams:+"$max_streams"}
