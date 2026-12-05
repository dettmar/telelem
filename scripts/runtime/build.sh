#!/bin/sh
# In-container step of scripts/runtime/build. Runs INSIDE the approved runner image
# (by ID, --network none, read-only rootfs, env -i). Do not run it on the host.
#
#   /bin/sh /tools/build.sh
#
# Fixed container paths (mounted by scripts/runtime/build):
#   /tools          read-only: scripts/runtime of the checkout (build tooling)
#   /build/src      writable: `git archive` of the pinned commit (mix.exs, mix.lock, lib)
#                   plus the commit's entry_src blobs as lib/route_store/*.ex
#   /build/tarballs writable bind, read here only: the digest-checked prod Hex tarballs
#   /build/home     writable: HOME (and an empty HEX_HOME) for mix and rebar3
#   /build/rtapp    must not exist yet: the boot hook app telelem_runtime is built here
#   /build/rt       must not exist yet: the artifact is assembled here
#
# No `mix deps.get`: Hex needs its registry cache for that even offline, and that
# cache cannot be verified here. Instead Hex's own unpacker (mix_hex_tarball from the
# image's Hex archive) unpacks each staged tarball and its checksums are compared with
# hex-closure (which the host checked against the pinned mix.lock). Mix then compiles
# the deps and the project with --no-deps-check (deps/ carries no Hex .hex manifest).
# Between the unpack and deps.compile, /tools/telemetry-patch replaces the pinned
# Bandit and Thousand Island telemetry emitters (README "Telemetry producer patch");
# its check-ebin then runs on the compiled deps and on the assembled artifact.
# Mix and the Elixir compiler run here, at build time only. The artifact under
# /build/rt is started later with plain `erl -boot` (see scripts/runtime/verify).
set -eu

fail() { echo "rt-build: REFUSED $1" >&2; exit 3; }

cd /build/src
# Fresh build only: the archive has no build output, deps or per-checkout state.
[ "$(ls -A | LC_ALL=C sort | tr '\n' ' ')" = "lib mix.exs mix.lock " ] || fail src_listing
[ ! -e /build/rt ] && [ ! -e /build/rtapp ] || fail rt_exists
[ "${MIX_ENV-}" = prod ] && [ "${HEX_OFFLINE-}" = 1 ] || fail env

mkdir /tmp/rtb
erlc -Werror -o /tmp/rtb /tools/telelem_rt_build.erl
erl -noshell -noinput -boot start_clean -pa /tmp/rtb -pa /opt/mix/archives/hex-2.7.0/hex-2.7.0/ebin \
  -run telelem_rt_build unpack /tools/hex-closure /build/tarballs /build/src/deps
# Telemetry producer patch, on the fresh unpack and before anything compiles it: both
# telemetry.ex files must be the pinned base; each becomes the pinned result.
escript /tools/telemetry-patch fresh /build/src || fail telemetry_patch

echo "rt-build: mix deps.compile"
mix deps.compile
escript /tools/telemetry-patch check-ebin /build/src/_build/prod/lib/bandit/ebin \
  /build/src/_build/prod/lib/thousand_island/ebin || fail telemetry_patch_build
echo "rt-build: mix compile --no-deps-check --warnings-as-errors"
mix compile --no-deps-check --warnings-as-errors
[ "$(ls _build/prod/lib | LC_ALL=C sort | tr '\n' ' ')" = \
  "$( (grep -v '^#' /tools/hex-closure | cut -d' ' -f1; echo telelem) | LC_ALL=C sort | tr '\n' ' ')" ] ||
  fail build_lib_set_mismatch

# Boot hook app: telelem_runtime.app as is, plus telelem_runtime_app.beam.
mkdir -p /build/rtapp/telelem_runtime/ebin
erlc -Werror -o /build/rtapp/telelem_runtime/ebin /tools/telelem_runtime_app.erl
cp /tools/telelem_runtime.app /build/rtapp/telelem_runtime/ebin/

erl -noshell -noinput -boot start_clean -pa /tmp/rtb -run telelem_rt_build assemble \
  /build/src/_build/prod/lib /build/rtapp /build/rt /tools/app-closure /tools/sys.config
# The same static emitter check on the assembled artifact (verify repeats it on rt/).
exec escript /tools/telemetry-patch check-ebin /build/rt/lib/bandit-1.14.1/ebin \
  /build/rt/lib/thousand_island-1.6.0/ebin
