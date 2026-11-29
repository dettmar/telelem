for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.SuperviseTest do
  # The supervisor's own checks run on the host (Python stdlib, no daemon):
  # integration/m2a/route-store-supervise/selftest. Its accepted "ready" example,
  # ready.json there, must be exactly what RouteStore.Foreground writes for the same
  # pins and store record. This checks that against the real code (sequence/1 over
  # fake io, then JSON.encode!/1 as the VM writes it); it is not real-VM evidence.
  use ExUnit.Case, async: true

  alias RouteStore.Foreground, as: F
  alias RouteStore.Foreground.Composition
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Bindings

  @fixture Path.expand("../../integration/m2a/route-store-supervise/ready.json", __DIR__)

  test "the selftest's ready example is RouteStore.Foreground's ready event" do
    want = JSON.decode!(File.read!(@fixture))

    opts = %{
      tenant: want["tenant_id"],
      route: want["record"]["route_id"],
      boot_sha256: want["boot"]["manifest_sha256"],
      artifact_sha256: want["artifact_sha256"],
      commit: want["commit"]
    }

    r = want["record"]

    rev =
      Revision.new!(%{
        route_id: r["route_id"],
        rev: r["rev"],
        deployments: r["deployments"],
        preferred: r["preferred"],
        fallback_on_refusal: r["fallback_on_refusal"],
        deadline_ms: r["deadline_ms"],
        max_attempts: r["max_attempts"]
      })

    # The keys of BootCheck.inputs/1's summary (inputs_with_material/1 returns the same).
    b = want["boot"]

    summary = %{
      manifest_sha256: b["manifest_sha256"],
      tenant_id: b["tenant_id"],
      deployments: b["deployments"],
      fixture_ca_sha256: b["fixture_ca_sha256"],
      downstream_cert_sha256: b["downstream_cert_sha256"]
    }

    lock = {:ok, %{fd: 9, dev: 1, ino: 2}}

    # Stand-ins: the composition is faked here (it does not change the ready event;
    # test/route_store/composition_test.exs runs the real one).
    bindings = %Bindings{
      tenant_id: want["tenant_id"],
      mode: :sandbox,
      fixture_targets: %{},
      sandbox_store_root: "/sbx/store",
      sandbox_signer_ref: "sandbox:synthetic"
    }

    comp = %Composition{
      instance: self(),
      authority: self(),
      receipts: self(),
      tree: :fake_pins,
      http: :fake_http,
      monitors: %{}
    }

    io = %{
      args: fn -> {:ok, opts} end,
      argv_ok: fn -> true end,
      gate: fn -> :ok end,
      bind: fn _material -> :ok end,
      artifact_ok: fn -> :ok end,
      trusted_dir: fn -> :ok end,
      lock: fn -> lock end,
      boot: fn ->
        {:ok, summary, %{cert: "synthetic", key: {:ECPrivateKey, "synthetic"}}, bindings}
      end,
      pending_stop: &F.pending_stop/0,
      pending_down: &F.pending_down?/2,
      alive: &Process.alive?/1,
      store_start: fn -> {:ok, self()} end,
      monitor: fn pid -> Process.monitor(pid) end,
      store_fetch: fn -> {:ok, %{revision: rev, last_plan_digest: r["last_plan_digest"]}} end,
      store_stop: fn _pid -> :ok end,
      compose: fn _spec -> {:ok, comp} end,
      comp_stop: fn _comp -> :ok end,
      comp_lost: fn _comp -> false end,
      os_pid: fn -> "1" end
    }

    # Through the pre-bind step (G3, the bind step) and the final decision, as the VM.
    assert {:opened, %{ready: ready, ref: ref} = ctx} = F.sequence(io)
    assert F.ready_decision(ctx, io) == {:publish, ready}
    Process.demonitor(ref)
    line = JSON.encode!(ready)

    # The supervisor's frame rule: one compact printable-ASCII line within PIPE_BUF.
    assert line =~ ~r/\A[\x21-\x7e]+\z/
    assert byte_size(line) < 4096
    assert JSON.decode!(line) == want
  end
end
