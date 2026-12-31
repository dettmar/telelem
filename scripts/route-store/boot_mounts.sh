# shellcheck shell=sh
# Pre-BEAM checks, sourced by `artifact_entry.sh`.
#
# rs_mounts: the mount boundary check, run BEFORE any BEAM and before any other check.
# test/route_store/boot_check_test.exs sources it too and runs it on the same mountinfo
# inputs as RouteStore.BootCheck.mounts/1.
#
# It is the same policy, with the same codes, as BootCheck.mounts/1 (boot_check.ex),
# which foreground.ex runs inside the VM as the writer's runtime recheck. The test
# checks that the two agree: the tables below must equal BootCheck's (rs_mounts_table),
# and both must give the same verdict on every mountinfo case in the test.
#
# rs_mounts runs only shell builtins (read, case, set, [, printf), so no program from
# the container's filesystem runs before the mount boundary is known. rs_env_exact,
# rs_artifact, rs_null_dev, rs_stdout_sink and rs_stderr_sink (end of file)
# run fixed /usr/bin programs and may be called only after rs_mounts passed. rs_vm_sizes
# decides nothing; it works out two numbers for the VM. Mounts
# cannot change
# after the check: the container has no capabilities, and every mount must show no
# propagation tag (no shared:/master:/propagate_from:/unbindable optional field), so
# no later host mount event reaches it.
#
#   rs_mounts FILE   0 if FILE (a /proc/PID/mountinfo) passes; otherwise 1 with
#                    RS_MOUNTS_CODE set to one code from BootCheck's closed set.
#
# Policy (in this order; the first failure decides):
#   1. each non-empty line: no empty field (single spaces only), at least 6 fields,
#      field 7 is the "-" separator (else mount_propagation if " - " comes later,
#      mount_unexpected if there is none), and no backslash escape in the mount point;
#      any other shape is mountinfo_unreadable. No lines at all: mountinfo_unreadable.
#   2. mount points are unique                                       (mount_unexpected)
#   3. "/" is mounted read-only                                  (mount_rootfs_writable)
#   4. every mount is known: "/", an application mount (RS_APP_RO/RS_APP_RW), a standard
#      mount (RS_STD_ANY any mode, RS_STD_RO read-only), /sys or below read-only, or
#      below /proc read-only or bound from "/null"                   (mount_unexpected)
#   5. every application mount is present                      (mount_app_set_mismatch)
#   6. RS_APP_RO mounts are read-only, RS_APP_RW mounts writable         (mount_app_mode)

RS_APP_RO='/opt/artifact/rt /opt/artifact/PROVENANCE /opt/artifact/MANIFEST.sha256
/opt/route-store/artifact_entry.sh /opt/route-store/boot_mounts.sh /opt/route-store/inetrc
/opt/lock/with-route-store-lock /sbx/boot'
RS_APP_RW='/sbx/store'
RS_STD_ANY='/proc /dev /dev/pts /dev/mqueue /dev/shm'
RS_STD_RO='/etc/hostname /etc/hosts /etc/resolv.conf'
# The default field separators (space, tab, newline), restored after each split.
RS_IFS=$(printf ' \t\nx')
RS_IFS=${RS_IFS%x}

# rs_mounts_table: the tables, one "KIND POINT" line each (for the parity test).
rs_mounts_table() {
  for _p in $RS_APP_RO; do printf 'app_ro %s\n' "$_p"; done
  for _p in $RS_APP_RW; do printf 'app_rw %s\n' "$_p"; done
  for _p in $RS_STD_ANY; do printf 'std_any %s\n' "$_p"; done
  for _p in $RS_STD_RO; do printf 'std_ro %s\n' "$_p"; done
}

# rs_in WORD LIST: WORD is one of the whitespace-separated words of LIST (literal match).
rs_in() {
  for _w in $2; do [ "$_w" = "$1" ] && return 0; done
  return 1
}

# rs_known POINT RW(0|1) ROOT
rs_known() {
  [ "$1" = / ] && return 0
  rs_in "$1" "$RS_APP_RO $RS_APP_RW" && return 0
  rs_in "$1" "$RS_STD_ANY" && return 0
  rs_in "$1" "$RS_STD_RO" && { [ "$2" = 0 ]; return; }
  case $1 in
    /sys | /sys/*) [ "$2" = 0 ]; return ;;
    /proc/*) [ "$2" = 0 ] || [ "$3" = /null ]; return ;;
  esac
  return 1
}

rs_mounts() {
  RS_MOUNTS_CODE=
  IFS=$RS_IFS
  _parse= _n=0 _seen=' ' _dup=0 _root=missing _unknown=0 _app=' '
  if ! { [ -f "$1" ] && [ -r "$1" ]; }; then
    RS_MOUNTS_CODE=mountinfo_unreadable
    return 1
  fi
  set -f
  while IFS= read -r _l || [ -n "$_l" ]; do
    [ -n "$_l" ] || continue
    case $_l in
      ' '* | *' ' | *'  '*) _parse=mountinfo_unreadable; break ;;
    esac
    IFS=' '
    # shellcheck disable=SC2086 # split on single spaces, globbing is off (set -f)
    set -- $_l
    IFS=$RS_IFS
    if [ $# -lt 6 ]; then _parse=mountinfo_unreadable; break; fi
    if [ "${7-}" != - ]; then
      case $_l in *' - '*) _parse=mount_propagation ;; *) _parse=mount_unexpected ;; esac
      break
    fi
    case $5 in *\\*) _parse=mount_unexpected; break ;; esac
    _pt=$5
    case ",$6," in *,rw,*) _rw=1 ;; *) _rw=0 ;; esac
    _n=$((_n + 1))
    case $_seen in *" $_pt "*) _dup=1 ;; esac
    _seen="$_seen$_pt "
    [ "$_pt" = / ] && _root=$_rw
    rs_known "$_pt" "$_rw" "$4" || _unknown=1
    case $_pt in /opt | /opt/* | /sbx | /sbx/*) _app="$_app$_pt:$_rw " ;; esac
  done 2>/dev/null <"$1"
  IFS=$RS_IFS
  set +f

  if [ -n "$_parse" ]; then RS_MOUNTS_CODE=$_parse
  elif [ "$_n" = 0 ]; then RS_MOUNTS_CODE=mountinfo_unreadable
  elif [ "$_dup" = 1 ]; then RS_MOUNTS_CODE=mount_unexpected
  elif [ "$_root" != 0 ]; then RS_MOUNTS_CODE=mount_rootfs_writable
  elif [ "$_unknown" = 1 ]; then RS_MOUNTS_CODE=mount_unexpected
  else
    for _p in $RS_APP_RO $RS_APP_RW; do
      case $_app in *" $_p:"[01]" "*) ;; *) RS_MOUNTS_CODE=mount_app_set_mismatch; return 1 ;; esac
    done
    for _p in $RS_APP_RO; do
      case $_app in *" $_p:0 "*) ;; *) RS_MOUNTS_CODE=mount_app_mode; return 1 ;; esac
    done
    for _p in $RS_APP_RW; do
      case $_app in *" $_p:1 "*) ;; *) RS_MOUNTS_CODE=mount_app_mode; return 1 ;; esac
    done
    return 0
  fi
  return 1
}

# --- artifact_entry.sh checks, after rs_mounts passed -----------------------------------
#
# Both functions need no writable file system. A pipeline's stages each report their own
# exit status on fd 3, into the same command substitution as the final stage's output.
# A stage reports only after it exited, and the next stage sees end of input only after
# that report, so the captured text is in a fixed order and is compared as a whole: a
# failed stage, a missing report or any output other than the expected one refuses.

# rs_env_exact HEX: 0 if this shell's exported environment, as NUL-terminated entries
# (`env -0`, so an entry boundary is a NUL, never a newline) in C byte order, has
# SHA-256 HEX; otherwise 1.
rs_env_exact() {
  _rs_r=$( { { /usr/bin/env -0; echo "e$?" >&3; } |
    { LC_ALL=C /usr/bin/sort -z; echo "s$?" >&3; } |
    { /usr/bin/sha256sum; echo "h$?"; }; } 3>&1 2>/dev/null) || return 1
  [ "$_rs_r" = "e0
s0
$1  -
h0" ]
}

# rs_artifact DIR SHA256 COMMIT: the mounted artifact at DIR, before erl loads anything
# from it. 0 if it passes; otherwise 1 with RS_ARTIFACT_CODE set (in this order, the
# first failure decides):
#   artifact_missing     DIR is not a directory (or is a symlink)
#   artifact_listing     DIR holds anything but exactly MANIFEST.sha256 and PROVENANCE
#                        (regular files) and rt (a directory), none a symlink
#                        (builtins only: globs, not ls)
#   artifact_unreadable  a hash or traversal command failed
#   artifact_identity    sha256(MANIFEST.sha256) is not SHA256
#   artifact_entry_kind  rt/ holds something other than regular files and directories
#   artifact_entry_name  a name below rt/ has a byte outside [A-Za-z0-9._+-]
#   artifact_bytes       the manifest recomputed from DIR (sha256sum of PROVENANCE, then
#                        of every rt/ file in C byte order) does not hash to SHA256, or
#                        any stage of that recomputation failed
#   artifact_provenance  the first line of PROVENANCE is not "commit COMMIT"
rs_artifact() {
  RS_ARTIFACT_CODE=
  set +f
  if ! { [ -d "$1" ] && [ ! -L "$1" ]; }; then RS_ARTIFACT_CODE=artifact_missing; return 1; fi
  _rs_n=0
  for _rs_e in "$1"/* "$1"/.*; do
    case ${_rs_e##*/} in . | ..) continue ;; esac
    # An unmatched pattern stays as the literal pattern, which does not exist.
    if [ ! -e "$_rs_e" ] && [ ! -L "$_rs_e" ]; then continue; fi
    _rs_n=$((_rs_n + 1))
    case ${_rs_e##*/} in
      MANIFEST.sha256 | PROVENANCE | rt) ;;
      *) RS_ARTIFACT_CODE=artifact_listing; return 1 ;;
    esac
  done
  if ! { [ "$_rs_n" = 3 ] && [ -f "$1/MANIFEST.sha256" ] && [ ! -L "$1/MANIFEST.sha256" ] &&
    [ -f "$1/PROVENANCE" ] && [ ! -L "$1/PROVENANCE" ] && [ -d "$1/rt" ] && [ ! -L "$1/rt" ]; }; then
    RS_ARTIFACT_CODE=artifact_listing; return 1
  fi
  if ! _rs_r=$(/usr/bin/sha256sum 2>/dev/null <"$1/MANIFEST.sha256"); then
    RS_ARTIFACT_CODE=artifact_unreadable; return 1
  fi
  if [ "$_rs_r" != "$2  -" ]; then RS_ARTIFACT_CODE=artifact_identity; return 1; fi
  if ! _rs_r=$( { cd "$1" && LC_ALL=C /usr/bin/find rt ! -type f ! -type d -print; } 2>/dev/null); then
    RS_ARTIFACT_CODE=artifact_unreadable; return 1
  fi
  if [ -n "$_rs_r" ]; then RS_ARTIFACT_CODE=artifact_entry_kind; return 1; fi
  if ! _rs_r=$( { cd "$1" && LC_ALL=C /usr/bin/find rt -name '*[!A-Za-z0-9._+-]*' -print; } 2>/dev/null); then
    RS_ARTIFACT_CODE=artifact_unreadable; return 1
  fi
  if [ -n "$_rs_r" ]; then RS_ARTIFACT_CODE=artifact_entry_name; return 1; fi
  # The recomputed manifest is hashed, not stored: it must hash to SHA256, the digest
  # MANIFEST.sha256 was just shown to have. Every stage reports its status.
  _rs_r=$( { cd "$1" && {
    {
      /usr/bin/sha256sum PROVENANCE; echo "p$?" >&3
      { LC_ALL=C /usr/bin/find rt -type f -print0; echo "f$?" >&3; } |
        { LC_ALL=C /usr/bin/sort -z; echo "s$?" >&3; } |
        { /usr/bin/xargs -0 -r /usr/bin/sha256sum; echo "x$?" >&3; }
    } | { /usr/bin/sha256sum; echo "h$?"; }
  }; } 3>&1 2>/dev/null) || _rs_r=
  if [ "$_rs_r" != "p0
f0
s0
x0
$2  -
h0" ]; then
    RS_ARTIFACT_CODE=artifact_bytes; return 1
  fi
  if ! IFS= read -r _rs_first 2>/dev/null <"$1/PROVENANCE"; then
    RS_ARTIFACT_CODE=artifact_provenance; return 1
  fi
  if [ "$_rs_first" != "commit $3" ]; then RS_ARTIFACT_CODE=artifact_provenance; return 1; fi
  return 0
}

# rs_number N: 0 if N is a number above 0 as the kernel writes it, small enough to count with.
rs_number() {
  case $1 in '' | 0* | *[!0-9]*) return 1 ;; esac
  [ ${#1} -le 18 ]
}

# rs_vm_sizes CPUS MEMINFO CGROUP [STREAMS]: how large the VM's own tables have to be on this
# box. CPUS is what `nproc` says, MEMINFO a /proc/meminfo, CGROUP the directory of this
# container's cgroup (version 2), STREAMS an operator's number of streams. 0 with
#   RS_VM_SCHEDULERS  the most scheduler threads: one for each CPU, or for each whole CPU of a
#                     lower quota, at least 1 and at most Erlang's own 1024. Erlang still
#                     decides how many of them it uses (`schedulers_online`), as without this.
#   RS_VM_PROCESSES   the most processes: 64 for each MiB that the box can have, or for each
#                     of STREAMS if that is more, as a power of two of at least 16384 and at
#                     most 1048576, which is Erlang's own number.
# Both are upper bounds of what the gateway can use, never a limit of their own
# (Telelem.Serve.Sizing). So a limit that is not there or cannot be read, as with cgroups of
# version 1, only gives larger tables. 1 if CPUS or the memory of the machine is not known.
rs_vm_sizes() {
  rs_number "$1" && [ -r "$2" ] || return 1
  RS_VM_SCHEDULERS=$1 _rs_mib=
  while read -r _rs_a _rs_b _rs_c; do
    if [ "$_rs_a" = MemTotal: ] && rs_number "$_rs_b"; then _rs_mib=$((_rs_b / 1024)); fi
  done <"$2"
  [ -n "$_rs_mib" ] || return 1
  if [ -r "$3/memory.max" ] && read -r _rs_a <"$3/memory.max" && rs_number "$_rs_a"; then
    _rs_a=$((_rs_a / 1048576))
    [ "$_rs_a" -ge "$_rs_mib" ] || _rs_mib=$_rs_a
  fi
  if [ -r "$3/cpu.max" ] && read -r _rs_a _rs_b <"$3/cpu.max" &&
    rs_number "$_rs_a" && rs_number "$_rs_b"; then
    _rs_a=$((_rs_a / _rs_b))
    [ "$_rs_a" -ge 1 ] || _rs_a=1
    [ "$_rs_a" -ge "$RS_VM_SCHEDULERS" ] || RS_VM_SCHEDULERS=$_rs_a
  fi
  [ "$RS_VM_SCHEDULERS" -le 1024 ] || RS_VM_SCHEDULERS=1024
  [ "$_rs_mib" -ge "${4:-0}" ] || _rs_mib=$4
  RS_VM_PROCESSES=16384
  while [ "$RS_VM_PROCESSES" -lt $((64 * _rs_mib)) ] && [ "$RS_VM_PROCESSES" -lt 1048576 ]; do
    RS_VM_PROCESSES=$((2 * RS_VM_PROCESSES))
  done
}

# rs_null_dev PATH: 0 if PATH is, by its own lstat and stat, a character device 1:3
# that is not a symlink (`[ -c ]`, `[ -L ]` and `stat %t:%T`, not its name); else 1.
# stat runs with fd 2 closed (no diagnostic, and no dependence on opening /dev/null)
# and without fd 9.
rs_null_dev() {
  { [ -c "$1" ] && [ ! -L "$1" ]; } || return 1
  _rs_r=$(LC_ALL=C /usr/bin/stat -c '%t:%T' -- "$1" 2>&- 9>&-) || return 1
  [ "$_rs_r" = "1:3" ]
}

# rs_stdout_sink NULL: move this shell's fd 1, which must be a pipe, to fd 3 and point fd 1
# at NULL (artifact_entry.sh: /dev/null, just before rs_stderr_sink), so that only what
# writes to fd 3 on purpose reaches the original stdout. 0 once both hold; 1 if fd 1 is
# not a pipe, NULL fails rs_null_dev or a redirection fails. As in rs_stderr_sink, fd 2 is
# held on fd 9 and closed meanwhile, so no diagnostic of a failed step is written, and is
# restored in both cases. On 1, fd 3 is closed and the caller's one fixed refusal line, on
# fd 2, is the only output.
rs_stdout_sink() {
  command exec 9>&2 2>&- || return 1
  if [ -p /proc/self/fd/1 ] && rs_null_dev "$1" && command exec 3>&1 &&
    command exec 1>"$1"; then
    command exec 2>&9 9>&-
    return 0
  fi
  command exec 2>&9 9>&- 3>&-
  return 1
}

# rs_stderr_sink NULL: point this shell's fd 2 at NULL (artifact_entry.sh: /dev/null,
# as its last step before the final exec). 0 once fd 2 is open on NULL; 1 if NULL
# fails rs_null_dev or the redirection itself fails. While it runs, the original fd 2
# is held on fd 9 and fd 2 is closed, so nothing it runs (stat, or dash's own "cannot
# create" message for a failed open) can write to the original stderr; `command exec`
# makes a failed redirection return 1 instead of ending the shell. On 0, fd 9 is
# closed (nothing execed later inherits a copy of the original stderr). On 1, fd 2 is
# the original again and fd 9 is closed, so the caller's one fixed refusal line is the
# only output. If the original fd 2 was not open, 1 at once (nothing changed). This
# checks the path before the open, not the descriptor after it:
# RouteStore.Foreground.stderr_sink/2 checks the VM's own open fd 2 by device and inode
# before any key material is read.
rs_stderr_sink() {
  command exec 9>&2 2>&- || return 1
  if rs_null_dev "$1" && command exec 2>"$1"; then
    command exec 9>&-
    return 0
  fi
  command exec 2>&9 9>&-
  return 1
}
