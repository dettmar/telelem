#!/bin/sh
# Container entry point for scripts/route-store/launch. Runs INSIDE the writer
# environment (runner image, --network none, read-only rootfs, store bind-mounted at
# /sbx/store). Do not run it on the host.
#
#   entry.sh provision|start|boot-validated [main.exs options...]
#
# 1. Compile the store and sandbox modules, the shared lock check (store_lock.ex) and
#    boot_check.ex (main.exs references RouteStore.StoreLock and RouteStore.BootCheck
#    in every mode) from the read-only checkout sources into the container's private
#    /tmp (before the lock, so no compiler child inherits it).
# 2. exec the lock wrapper on /sbx/store, which execs `elixir`, which execs `erl`,
#    which execs beam.smp: one PID (the container's PID 1) from the wrapper onwards,
#    and that process holds the locked descriptor until it exits.
#
# boot-validated adds, before step 1 (that is, before any BEAM, the compiler included):
#   - the actual mount boundary (/proc/self/mountinfo) must be the closed set, checked
#     first and with shell builtins only (boot_mounts.sh, the same policy and codes as
#     RouteStore.BootCheck.mounts/1), so no program runs from an unchecked mount;
#   - the environment must be exactly the fixed `env -i` set the launcher passes;
#   - the resolver file must be exactly the pinned bytes (size and SHA-256 below), at
#     the path ERL_INETRC names.
# Refusals are exit 5 with one fixed "route-store: boot refused: entry_CODE" line.
# It discards compiler output and prints only fixed "route-store:" lines. Everything
# after the exec is the same path as `start`; main.exs then re-checks env, resolver
# and mounts in the VM.
set -eu

case ${1-} in
  provision | start | boot-validated) mode=$1 ;;
  *) echo "route-store: entry.sh: bad mode" >&2; exit 2 ;;
esac
shift

if [ "$mode" = boot-validated ]; then
  boot_refuse() { echo "route-store: boot refused: $1" >&2; exit 5; }
  # Mounts first: everything below (env, sort, stat, sha256sum, the compiler) runs
  # from the filesystem this check has just shown to be the closed, static set.
  [ -f /opt/route-store/boot_mounts.sh ] || boot_refuse entry_mount_check_missing
  . /opt/route-store/boot_mounts.sh
  rs_mounts /proc/self/mountinfo || boot_refuse "entry_$RS_MOUNTS_CODE"
  # Exact environment (names and values) before anything else runs. A value with a
  # newline adds a line and so also fails.
  want_env='ERL_CRASH_DUMP_SECONDS=0
ERL_INETRC=/opt/route-store/inetrc
HOME=/tmp
LANG=C.UTF-8
PATH=/usr/local/bin:/usr/bin:/bin
PWD=/'
  [ "$(/usr/bin/env | LC_ALL=C /usr/bin/sort)" = "$want_env" ] || boot_refuse entry_env_unexpected
  # Pinned resolver bytes: hosts-file lookup only (scripts/route-store/inetrc).
  inetrc_size=181
  inetrc_sha256=37ff36d2a9872d2d3c535e46ee638f98796f8da6281893826537b32f9f8704a8
  [ -f "$ERL_INETRC" ] && [ ! -L "$ERL_INETRC" ] || boot_refuse entry_resolver_unpinned
  [ "$(LC_ALL=C /usr/bin/stat -c %s -- "$ERL_INETRC")" = "$inetrc_size" ] || boot_refuse entry_resolver_unpinned
  got=$(/usr/bin/sha256sum <"$ERL_INETRC") || boot_refuse entry_resolver_unpinned
  [ "${got%% *}" = "$inetrc_sha256" ] || boot_refuse entry_resolver_unpinned
fi

mkdir /tmp/ebin
cd /tmp/ebin
# One module set for every mode: main.exs is shared and references RouteStore.StoreLock
# and RouteStore.BootCheck (and through it the sandbox modules), so each mode compiles
# all of them. Fixed paths without spaces or glob characters, so the unquoted
# expansion is exact.
srcs='/opt/telelem/src/boundary.ex /opt/telelem/src/plan_digest.ex
/opt/telelem/src/file_store.ex /opt/telelem/src/revision.ex
/opt/telelem/src/path_policy.ex /opt/telelem/src/id.ex /opt/telelem/src/bindings.ex
/opt/telelem/src/verified_target.ex /opt/telelem/src/bootstrap.ex
/opt/route-store/store_lock.ex /opt/route-store/boot_check.ex'
if [ "$mode" = boot-validated ]; then
  # shellcheck disable=SC2086
  elixirc --warnings-as-errors $srcs >/dev/null 2>&1 || boot_refuse compile_failed
else
  # shellcheck disable=SC2086
  elixirc --warnings-as-errors $srcs >&2
fi
cd /

exec /opt/lock/with-route-store-lock /sbx/store -- \
  elixir -pa /tmp/ebin /opt/route-store/main.exs "$mode" --dir /sbx/store "$@"
