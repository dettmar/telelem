Code.require_file("../../scripts/route-store/store_lock.ex", __DIR__)

defmodule RouteStore.StoreLockTest do
  # Pure parts of the shared BEAM-side lock check (scripts/route-store/store_lock.ex).
  # The positive kernel path (a descriptor the lock wrapper locked and exec'd into the
  # BEAM) is covered by integration/m2a/route-store/run, not here: this test takes no
  # lock.
  use ExUnit.Case, async: true

  alias RouteStore.StoreLock

  @moduletag :tmp_dir

  test "lock_key prints the kernel's MAJOR:MINOR:INODE of a raw st_dev" do
    assert StoreLock.lock_key(0x0801, 42) == "08:01:42"
    assert StoreLock.lock_key(0, 7) == "00:00:7"
    # Large minor: low 8 bits plus bits 20.. of the raw value.
    assert StoreLock.lock_key(0x00100003, 9) == "00:103:9"
    assert StoreLock.lock_key(0xFE00, 1) == "fe:00:1"
  end

  test "flock_attached? requires an exclusive advisory FLOCK on that key" do
    info = fn line -> "pos:\t0\nflags:\t0200000\nmnt_id:\t3\n" <> line <> "\n" end
    ok = "lock:\t1: FLOCK  ADVISORY  WRITE 1 08:01:42 0 EOF"

    assert StoreLock.flock_attached?(info.(ok), 0x0801, 42)
    refute StoreLock.flock_attached?(info.(ok), 0x0801, 43)
    refute StoreLock.flock_attached?(info.(ok), 0x0802, 42)
    refute StoreLock.flock_attached?(info.(String.replace(ok, "WRITE", "READ ")), 0x0801, 42)
    refute StoreLock.flock_attached?(info.(String.replace(ok, "FLOCK", "POSIX")), 0x0801, 42)

    refute StoreLock.flock_attached?(
             info.(String.replace(ok, "ADVISORY", "MANDATORY")),
             0x0801,
             42
           )

    refute StoreLock.flock_attached?(info.(""), 0x0801, 42)
    refute StoreLock.flock_attached?(:nope, 0x0801, 42)
  end

  test "held/2 refuses without the wrapper's descriptor and environment", %{tmp_dir: d} do
    assert StoreLock.held(d, %{}) == :error
    assert StoreLock.held(d, %{"TELELEM_ROUTE_STORE_LOCK_DIR" => d}) == :error

    for fd <- ["x", "-1", "", "3x"] do
      env = %{"TELELEM_ROUTE_STORE_LOCK_FD" => fd, "TELELEM_ROUTE_STORE_LOCK_DIR" => d}
      assert StoreLock.held(d, env) == :error
    end

    # A real open descriptor of this VM that is not a locked directory.
    env = %{"TELELEM_ROUTE_STORE_LOCK_FD" => "0", "TELELEM_ROUTE_STORE_LOCK_DIR" => d}
    assert StoreLock.held(d, env) == :error
    # The environment names another directory.
    env = %{"TELELEM_ROUTE_STORE_LOCK_FD" => "0", "TELELEM_ROUTE_STORE_LOCK_DIR" => d <> "/x"}
    assert StoreLock.held(d, env) == :error
    assert StoreLock.held(:not_a_path, %{}) == :error
    assert StoreLock.held(d, :not_a_map) == :error
  end

  test "same?/2 compares descriptor, device and inode" do
    l = %{fd: 9, dev: 2049, ino: 42}
    assert StoreLock.same?(l, l)
    refute StoreLock.same?(l, %{l | fd: 10})
    refute StoreLock.same?(l, %{l | dev: 2050})
    refute StoreLock.same?(l, %{l | ino: 43})
    refute StoreLock.same?(l, :error)
  end
end
