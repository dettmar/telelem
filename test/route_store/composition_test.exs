for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.CompositionTest do
  @moduledoc """
  `RouteStore.Foreground.Composition` against real processes: a real
  `Telelem.Ops.FileStore` (provisioned under the test's tmp dir), a spool-free
  `Telelem.Instance`, a `Telelem.Receipts.Store`, a `Telelem.Serve.Tree` and the
  real `Primary`/`Ingress`/`HTTP` configuration. Listener-free: no socket, no
  listener, no dial; only C7 and C9 run requests through `Telelem.Serve.HTTP`, on
  Plug's test adapter.

    * C1 positive: the exact pins, the retained bindings (the same term), the
      exact store in the ops context, deny-all authentication, no link to the
      caller, trap_exit restored, an empty mailbox, no new inet port or socket,
      no file written.
    * C2 stop: bounded, every pinned pid dead, mailbox empty, the FileStore left
      open (the foreground closes it separately).
    * C3 loss, no restart: killing a tree branch, the tree root, the receipts store
      or the instance, or the authority once more than its instance restarts it, is
      seen by `lost?/1`; nothing replaces it; `stop/1` is `:error` and still stops
      the rest.
    * C3c, C3d the holder of upstream connections and the switch are no such pins. The
      holder is restarted, and even its supervisor's end is no loss and no failed stop;
      nor is the switch's end. One that does not stop is.
    * C4 partial start: a failure at every step stops exactly what was started,
      restores trap_exit and leaves no message or link.
    * C5 invalid spec: nothing is started.
    * C6 a bearer digest: its token alone is accepted, as one principal with
      exactly `:dispatch` and `:receipt_read`; anything else is refused before any
      store or body read.
    * C7 the receipt route: on, over the composition's own receipts store. Deny-all
      refuses it (401). The digest's token reads its own tenant's receipt, and
      another tenant's is the same 404 as a missing one. Two principals that only
      the test makes are the controls: the other tenant's reader does read that
      receipt, and a dispatch-only one is refused (403).
    * C7b an operator digest: a second principal with exactly `:route_read` and
      `:route_write`, and the operations route, MCP endpoint and operator page on.
      Without one all three are a 404.
    * C8 attempts: a two-attempt fallback revision is prepared with its backup, a
      one-attempt revision with none, and the mixed forms are refused.
    * C9 authority successor: an authority's exit is no loss. The successor released
      the hold that was never dispatched, kept the dispatched one's unit, and refuses
      both old grants. A million more units are dispatched, and a request is still
      admitted. The earlier receipt is still read, and the stop is `:ok`.
      (`dispatch_budget_test.exs` serves requests after that many units;
      `request_limits_test.exs` has the tests with many requests at once.)

  Runs `async: false` so the before/after inet port and socket counts see no
  other test's sockets.

      scripts/mix test test/route_store/composition_test.exs
  """
  use ExUnit.Case, async: false

  alias RouteStore.Foreground.Composition, as: C
  alias Telelem.Admission.Authority
  alias Telelem.Instance
  alias Telelem.Ops.{Context, FileStore, UI}
  alias Telelem.Receipts.{Event, Producer, Store, Writer}
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.{Bootstrap, Principal}
  alias Telelem.Serve.{Bearer, HTTP, Ingress, Primary, Switch, Tree}
  alias Telelem.Serve.Tree.Pins
  alias Telelem.Test.Serve.Box
  alias Telelem.Wire.Holder

  @moduletag :tmp_dir
  # A killed tree root's branches report their own exit to the test VM's logger.
  @moduletag :capture_log
  @t 2_000
  @tenant "local"
  @route "chat"
  @token "synthetic-rehearsal-token-0001"
  # The slots of the made-up box that the tests' limits are for.
  @slots 128
  # The dispatches after which the gateway used to stop. It has no such limit.
  @many 1_000_000

  setup %{tmp_dir: dir} do
    sb = Path.join(dir, "sbx")
    store_dir = Path.join(sb, "store")
    File.mkdir_p!(store_dir)
    File.chmod!(store_dir, 0o700)

    rev1 =
      Revision.new!(
        route_id: @route,
        rev: 1,
        deployments: ["a", "b"],
        preferred: "a",
        fallback_on_refusal: true,
        deadline_ms: 5000,
        max_attempts: 2
      )

    :ok = FileStore.provision(store_dir, @tenant, rev1)

    {:ok, fs} =
      FileStore.start(
        name: :telelem_composition_test_store,
        dir: store_dir,
        tenant_id: @tenant,
        route_id: @route
      )

    on_exit(fn -> if Process.alive?(fs), do: FileStore.stop(fs) end)

    %{
      store: fs,
      store_dir: store_dir,
      bindings: bindings!(dir, sb, store_dir),
      files: listing(dir)
    }
  end

  defp spec(ctx, over \\ %{}),
    do:
      Map.merge(
        %{
          store: ctx.store,
          tenant: @tenant,
          route: @route,
          bindings: ctx.bindings,
          auth: :deny_all,
          limits: Box.limits(@slots)
        },
        over
      )

  @operator_token "synthetic-operator-token-0001"
  defp digest(token), do: :crypto.hash(:sha256, token)
  defp bearer(token), do: {:bearer_sha256, digest(token)}

  test "C1: exact pins, retained bindings, exact store, deny-all, no link, nothing left", ctx do
    before = io_counts()
    refute Process.info(self(), :trap_exit) == {:trap_exit, true}

    assert {:ok, %C{} = c} = C.start(spec(ctx))

    # Exact pins, each alive and local. The authority is the instance's own child, found
    # through the handle, and is not one of them.
    pins = [c.instance, c.receipts, c.bodies, c.tree.root, c.tree.coordinators, c.tree.guards]
    assert Enum.all?(pins, &(is_pid(&1) and node(&1) == node() and Process.alive?(&1)))
    assert length(Enum.uniq(pins)) == 6

    # The holder's supervisor runs, has room for a quarter of the slots, and is no pin.
    assert is_pid(Holder.current(c.holder)) and c.holder not in pins
    limits = %{max_idle: 32, idle_ms: 3_000, max_age_ms: 60_000, max_uses: 1_000}
    assert %{limits: ^limits} = :sys.get_state(Holder.current(c.holder))

    # So does the switch. Ingress has its table.
    assert c.switch not in pins
    assert c.http.primary.ingress.switch == Switch.table(c.switch)

    # And the budget for the requests' memory, with what is left of the box's: 85 % of
    # 6 GiB, less 200 MiB.
    requests = div(6 * 1_024 ** 3 * 85, 100) - 200 * 1_024 ** 2
    large = 16_384 + div(requests, 9)
    assert %{limit: ^requests, large: ^large, used: 0} = state = :sys.get_state(c.bodies)
    assert state.stream == 2_112 * 1_024
    assert c.http.bodies == c.bodies and c.http.primary.bodies == c.bodies
    assert c.http.primary.ingress.max_body_bytes == 1_048_576
    assert c.http.primary.ingress.long_body_bytes == 16_777_216
    assert c.http.primary.limits.max_request_body == 16_777_216
    authority = authority(c)
    assert :proc_lib.translate_initial_call(authority) == {Authority, :init, 1}

    assert [{:authority, ^authority, :worker, _}] = Supervisor.which_children(c.instance)

    assert {:ok, %Pins{} = p} = Tree.resolve(c.tree.root)
    assert p == c.tree
    assert Enum.sort(Map.values(c.monitors)) == Enum.sort(pins)

    # Spool-free authority.
    snap = Authority.snapshot(authority)
    assert %{spool: :none_sandbox_rehearsal, prior_exposure: :unknown} = snap.coverage
    assert snap.incarnation == 1

    # Slots are limited, units are not. Each attempt counts one unit (below).
    assert %{limits: %{slots: @slots, units: :infinity}, available_units: :infinity} = snap
    assert snap.available_slots == @slots

    # Bounded sandbox receipts store, with the least sizes for so few slots, canonical producer.
    cfg = c.http.primary
    assert %Primary.Config{authority: inst, store: rcpt, tree: tree, units: 1} = cfg
    assert inst == Instance.handle(c.instance)
    assert rcpt == c.receipts and tree == c.tree and cfg.holder == c.holder

    assert {:ok, %{mode: :sandbox, limits: %{max_pending: 1_024, max_retained: 32_768}}} =
             Producer.binding(cfg.producer, c.receipts)

    # Ops context over exactly this FileStore pid; the bindings are the same term.
    assert %Ingress.Config{context: ctx_ops, bindings: b, route_id: @route} = cfg.ingress
    assert ctx_ops == %Context{mode: :sandbox, store: {FileStore, ctx.store}, revisions: Revision}
    assert b === ctx.bindings
    assert cfg.ingress.authenticate == (&C.deny_all/1)
    assert cfg.ingress.max_attempts == 2

    # Inert plug options: the configured path, no requester options, the receipt route
    # over exactly this composition's receipts store.
    assert %HTTP.Opts{path: "/v1/chat/completions", requester: [], primary: ^cfg} = c.http
    assert c.http.receipts == %{prefix: "/v1/receipts", store: c.receipts}

    # PID ownership: no link to any component, trap_exit restored, nothing queued.
    {:links, links} = Process.info(self(), :links)
    assert Enum.all?([c.holder, c.switch | pins], &(&1 not in links))
    assert Process.info(self(), :trap_exit) == {:trap_exit, false}
    assert mailbox() == []

    # No socket, no inet port, no file.
    assert io_counts() == before
    assert listing(Path.dirname(Path.dirname(ctx.store_dir))) == ctx.files

    assert C.lost?(c) == false
    assert C.stop(c) == :ok
  end

  test "C1b: deny-all: every credential is unauthenticated before any route or body read",
       ctx do
    {:ok, c} = C.start(spec(ctx))
    me = self()
    reader = fn _, _ -> send(me, :body_read) end

    for input <- ["Bearer sk-local-synthetic", "", nil, {:any, :term}] do
      assert C.deny_all(input) == :denied
      assert Ingress.prepare(c.http.primary.ingress, input, reader) == {:error, :unauthenticated}
    end

    refute_received :body_read
    assert C.stop(c) == :ok
  end

  test "C2: stop is bounded, stops every pin, leaves the FileStore open and the mailbox empty",
       ctx do
    {:ok, c} = C.start(spec(ctx))
    spare = [c.holder, Holder.current(c.holder), c.switch]
    pins = spare ++ Map.values(c.monitors)

    {us, r} = :timer.tc(fn -> C.stop(c) end)
    assert r == :ok
    assert us < 3 * C.stop_timeout_ms() * 1000 + 2 * 250_000
    refute Enum.any?(pins, &Process.alive?/1)
    assert Process.alive?(ctx.store)
    assert mailbox() == []
    assert {:ok, %{revision: %Revision{rev: 1}}} = FileStore.fetch(ctx.store, @tenant, @route)
  end

  test "C3: loss of any pin is seen, nothing is restarted, stop is :error and stops the rest",
       ctx do
    # victim => the top-level component it belongs to.
    for {victim, top} <- [
          guards: :root,
          coordinators: :root,
          root: :root,
          receipts: :receipts,
          instance: :instance
        ] do
      {:ok, c} = C.start(spec(ctx))
      kill!(victim_pid(c, victim))
      assert C.lost?(c), inspect(victim)

      # The tree allows zero restarts, so a lost branch takes the root down; nothing
      # replaces it.
      await_dead!(victim_pid(c, top))

      assert C.stop(c) == :error, inspect(victim)

      # The other top-level components were stopped by stop/1 itself (synchronously).
      for other <- [:instance, :root, :receipts] -- [top],
          do: refute(Process.alive?(victim_pid(c, other)), inspect({victim, other}))

      # Every pinned pid ends (a killed parent's children exit asynchronously).
      Enum.each(Map.values(c.monitors), &await_dead!/1)
      assert Process.info(self(), :trap_exit) == {:trap_exit, false}
      assert mailbox() == [], inspect(victim)
      assert Process.alive?(ctx.store)
    end

    # One authority exit more than the limit, in quick succession: the instance ends,
    # with no further successor.
    {:ok, c} = C.start(spec(ctx))
    :ok = Instance.subscribe(c.http.primary.authority)

    last =
      Enum.reduce(1..C.authority_restarts(), authority(c), fn n, auth ->
        kill!(auth)
        successor!(n + 1)
      end)

    refute C.lost?(c)
    kill!(last)
    await_dead!(c.instance)
    refute_received {:telelem_admission, _, _}
    assert C.lost?(c)
    assert C.stop(c) == :error
    Enum.each(Map.values(c.monitors), &await_dead!/1)
    assert mailbox() == []
  end

  test "C3b: lost?/1 never waits and touches no other message", ctx do
    {:ok, c} = C.start(spec(ctx))
    other = make_ref()
    send(self(), {:DOWN, other, :process, c.instance, :normal})
    send(self(), :noise)
    refute C.lost?(c)
    assert_received {:DOWN, ^other, :process, _, :normal}
    assert_received :noise
    assert C.stop(c) == :ok
  end

  test "C3c: a lost holder is no loss: restarted within its limit, then gone; a stop that hangs is an error",
       ctx do
    {:ok, c} = C.start(spec(ctx))
    ref = Process.monitor(c.holder)

    for _ <- 1..3 do
      old = Holder.current(c.holder)
      kill!(old)
      until!(fn -> Holder.current(c.holder) not in [nil, old] end)
      refute C.lost?(c)
    end

    kill!(Holder.current(c.holder))
    holder = c.holder
    assert_receive {:DOWN, ^ref, :process, ^holder, _}, @t
    assert Holder.current(holder) == nil
    refute C.lost?(c)
    assert C.stop(c) == :ok
    assert mailbox() == []
    stop_hangs!(ctx, :holder)
  end

  test "C3d: a lost switch is no loss either, and nothing restarts it; a stop that hangs is an error",
       ctx do
    {:ok, c} = C.start(spec(ctx))
    kill!(c.switch)
    refute C.lost?(c)
    assert C.stop(c) == :ok
    assert mailbox() == []
    stop_hangs!(ctx, :switch)
  end

  test "C3e: a lost body budget is a loss, since no request can be counted; one that hangs is still stopped",
       ctx do
    {:ok, c} = C.start(spec(ctx))
    kill!(c.bodies)
    assert C.lost?(c)
    assert C.stop(c) == :ok
    assert mailbox() == []

    {:ok, c} = C.start(spec(ctx))
    true = :erlang.suspend_process(c.bodies)
    assert C.stop(c) == :ok
    refute Process.alive?(c.bodies)
    assert mailbox() == []
  end

  defp stop_hangs!(ctx, key) do
    {:ok, c} = C.start(spec(ctx))
    pins = Map.values(c.monitors)
    pid = Map.fetch!(c, key)
    true = :erlang.suspend_process(pid)
    {us, r} = :timer.tc(fn -> C.stop(c) end)
    assert r == :error
    # Its own bound, not the others' 1000 ms.
    assert us in 250_000..999_000
    refute Enum.any?(pins, &Process.alive?/1)
    kill!(pid)
    _ = mailbox!()
  end

  # Starters that record what they started, so the test can check each is dead after.
  defp recording(over) do
    me = self()

    base =
      Map.new(C.starters(), fn {k, f} ->
        {k,
         fn opts ->
           r = f.(opts)
           with {:ok, pid} <- r, do: send(me, {:started, k, pid})
           r
         end}
      end)

    Map.merge(base, over)
  end

  defp started do
    receive do
      {:started, k, pid} -> [{k, pid} | started()]
    after
      0 -> []
    end
  end

  test "C4: a failure at every step stops exactly what was started, leaves nothing", ctx do
    me = self()

    bare_sup = fn _opts ->
      {:ok, pid} = Supervisor.start_link([], strategy: :one_for_one)
      send(me, {:started, :bare, pid})
      {:ok, pid}
    end

    serving_store = fn _opts ->
      {:ok, pid} = Store.start_link(mode: :serving)
      send(me, {:started, :serving_store, pid})
      {:ok, pid}
    end

    linked_then_error = fn _opts ->
      {:ok, pid} = Tree.start_link([])
      send(me, {:started, :tree_dropped, pid})
      {:error, :made_up}
    end

    cases = [
      {%{instance: fn _ -> {:error, :nope} end}, []},
      {%{instance: fn _ -> raise "boom" end}, []},
      {%{instance: fn _ -> :ignore end}, []},
      {%{instance: bare_sup}, [:bare]},
      {%{receipts: fn _ -> {:error, :nope} end}, [:instance]},
      {%{receipts: fn _ -> exit(:boom) end}, [:instance]},
      {%{receipts: serving_store}, [:bodies, :holder, :instance, :serving_store, :switch, :tree]},
      {%{holder: fn _ -> {:error, :nope} end}, [:instance, :receipts]},
      {%{holder: bare_sup}, [:bare, :bodies, :instance, :receipts, :switch, :tree]},
      {%{switch: fn _ -> {:error, :nope} end}, [:holder, :instance, :receipts]},
      {%{switch: bare_sup}, [:bare, :bodies, :holder, :instance, :receipts, :tree]},
      {%{bodies: fn _ -> {:error, :nope} end}, [:holder, :instance, :receipts, :switch]},
      {%{bodies: bare_sup}, [:bare, :holder, :instance, :receipts, :switch, :tree]},
      {%{tree: fn _ -> throw(:boom) end}, [:bodies, :holder, :instance, :receipts, :switch]},
      {%{tree: fn _ -> {:ok, :not_a_pid} end}, [:bodies, :holder, :instance, :receipts, :switch]}
    ]

    for {over, want} <- cases do
      assert C.start(spec(ctx), recording(over)) == :error, inspect(over)
      seen = started()
      assert Enum.map(seen, &elem(&1, 0)) |> Enum.sort() == Enum.sort(want), inspect(over)
      refute Enum.any?(seen, fn {_, p} -> Process.alive?(p) end), inspect(over)
      assert Process.info(self(), :trap_exit) == {:trap_exit, false}
      {:links, links} = Process.info(self(), :links)
      refute Enum.any?(seen, fn {_, p} -> p in links end)
      assert mailbox() == [], inspect(over)
    end

    # A starter that starts a linked process but reports an error: that pid was never
    # returned, so it is not stopped here; it stays linked to the caller (in the
    # foreground the VM halts right after the internal exit). trap_exit is restored.
    assert C.start(spec(ctx), recording(%{tree: linked_then_error})) == :error
    seen = started()
    assert {:tree_dropped, dropped} = List.keyfind(seen, :tree_dropped, 0)
    assert Process.alive?(dropped)
    assert Enum.all?(seen -- [{:tree_dropped, dropped}], fn {_, p} -> not Process.alive?(p) end)
    assert Process.info(self(), :trap_exit) == {:trap_exit, false}
    Process.unlink(dropped)
    :ok = Supervisor.stop(dropped)
    assert mailbox() == []
  end

  test "C5: an invalid spec starts nothing", ctx do
    me = self()
    spy = Map.new(C.starters(), fn {k, _} -> {k, fn _ -> send(me, {:called, k}) end} end)
    other = %{ctx.bindings | tenant_id: "other"}

    for s <- [
          spec(ctx, %{bindings: other}),
          spec(ctx, %{bindings: :not_bindings}),
          spec(ctx, %{bindings: %{ctx.bindings | mode: :serving}}),
          spec(ctx, %{store: :telelem_route_store}),
          spec(ctx, %{route: "bad route"}),
          spec(ctx, %{tenant: :local}),
          Map.delete(spec(ctx), :bindings),
          Map.delete(spec(ctx), :auth),
          Map.delete(spec(ctx), :limits),
          spec(ctx, %{limits: Map.from_struct(Box.limits())}),
          spec(ctx, %{auth: :allow_all}),
          spec(ctx, %{auth: {:bearer_sha256, String.duplicate("a", 64)}}),
          spec(ctx, %{auth: {:bearer_sha256, binary_part(elem(bearer(@token), 1), 0, 31)}}),
          spec(ctx, %{auth: {:bearer_sha256, nil}}),
          spec(ctx, %{auth: {:bearer_sha256, digest(@token), nil}}),
          spec(ctx, %{auth: {:bearer_sha256, digest(@token), digest(@token)}}),
          :nope
        ] do
      assert C.start(s, spy) == :error
    end

    refute_received {:called, _}
    assert C.stop(:nope) == :error
    assert C.lost?(:nope) == true
  end

  # A stand-in for the store: reports its first message (a fetch), then exits, so that
  # the fetch fails at once.
  defp store_spy do
    me = self()

    pid =
      spawn(fn ->
        receive do
          _ -> send(me, :store_called)
        end
      end)

    on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end

  test "C6: the digest's token is one principal, dispatch and receipt read only; no other is",
       ctx do
    {:ok, c} = C.start(spec(ctx, %{auth: bearer(@token)}))
    ingress = c.http.primary.ingress

    perms = [:dispatch, :receipt_read]
    {:ok, want} = Principal.new(@tenant, "rehearsal-client", :sandbox, perms)
    assert Ingress.authenticate(ingress, "Bearer " <> @token) == {:ok, want}

    # The digest is not a credential, and neither it nor the token is shown.
    {:bearer_sha256, digest} = bearer(@token)
    hex = Base.encode16(digest, case: :lower)
    assert Ingress.authenticate(ingress, "Bearer " <> hex) == {:error, :unauthenticated}
    shown = inspect(c, limit: :infinity, printable_limit: :infinity)
    for x <- [hex, inspect(digest), @token], do: refute(shown =~ x)

    assert C.stop(c) == :ok
  end

  test "C6b: a refused credential reads no store and no body; the right one gets that far",
       ctx do
    {:ok, c} = C.start(spec(ctx, %{store: store_spy(), auth: bearer(@token)}))
    ingress = c.http.primary.ingress
    me = self()
    reader = fn _, _ -> send(me, :body_read) end

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        for input <- [
              nil,
              "",
              "Bearer",
              "Bearer ",
              @token,
              "Basic " <> @token,
              "Bearer " <> @token <> "x",
              "Bearer " <> String.upcase(@token),
              "Bearer " <> @token <> " "
            ] do
          assert Ingress.prepare(ingress, input, reader) == {:error, :unauthenticated}
        end
      end)

    assert log == ""
    refute_received :store_called

    # Positive control: past authentication, up to the stand-in store.
    assert Ingress.prepare(ingress, "Bearer " <> @token, reader) == {:error, :store_unavailable}
    assert_received :store_called
    refute_received :body_read
    assert C.stop(c) == :ok
  end

  test "C6c: an empty or short token is refused although its digest is the configured one",
       ctx do
    long = String.duplicate("a", 22)
    short = String.duplicate("a", 21)

    for {token, want} <- [{long, :ok}, {short, :error}, {short <> "==", :error}, {"", :error}] do
      {:ok, c} = C.start(spec(ctx, %{auth: bearer(token)}))
      got = Ingress.authenticate(c.http.primary.ingress, "Bearer " <> token)
      assert elem(got, 0) == want, inspect(token)
      assert C.stop(c) == :ok
    end
  end

  test "C7: the receipt route is on, deny-all is refused, the token reads only its own tenant",
       ctx do
    id = "rq-composition"
    foreign = "rq-foreign"

    {:ok, denied} = C.start(spec(ctx))
    seed!(denied, @tenant, id)
    assert {401, _} = get_receipt(denied.http, id, @token)
    assert C.stop(denied) == :ok

    {:ok, c} = C.start(spec(ctx, %{auth: bearer(@token)}))
    seed!(c, @tenant, id)
    seed!(c, "other", foreign)
    assert {401, _} = get_receipt(c.http, id, @token <> "x")

    assert {200, body} = get_receipt(c.http, id, @token)
    assert %{"request_id" => ^id, "events" => [%{"kind" => "ingress"}]} = JSON.decode!(body)

    assert {404, missing} = get_receipt(c.http, "rq-missing", @token)
    assert get_receipt(c.http, foreign, @token) == {404, missing}

    # Controls: the same options with the test's own principals. No composition makes these.
    {:ok, others} =
      Bearer.new([
        {:crypto.hash(:sha256, "other"), "other", "reader", [:receipt_read]},
        {:crypto.hash(:sha256, "dispatch"), @tenant, "dispatcher", [:dispatch]}
      ])

    %{http: http} = put_in(c.http.primary.ingress.authenticate, others)

    # The foreign receipt exists: its own tenant reads it.
    assert {200, body} = get_receipt(http, foreign, "other")
    assert %{"request_id" => ^foreign} = JSON.decode!(body)
    assert get_receipt(http, id, "other") == {404, missing}
    assert {403, _} = get_receipt(http, id, "dispatch")

    assert C.stop(c) == :ok
  end

  test "C7b: an operator digest adds one principal, route read and write only, and the route",
       ctx do
    # v1's and v2's choices: no operations route, whoever asks.
    for auth <- [:deny_all, bearer(@token)] do
      {:ok, c} = C.start(spec(ctx, %{auth: auth}))
      assert c.http.ops == nil
      assert c.http.mcp == nil
      assert c.http.ui == nil
      assert get_ui(c.http) == {404, ~s({"error":"not_found"})}

      for token <- [@token, @operator_token] do
        for verb <- ~w(plan apply read),
            do: assert({404, ~s({"error":"not_found"})} = post_ops(c.http, verb, token))

        assert {404, ~s({"error":"not_found"})} = post_mcp(c.http, token)
      end

      assert C.stop(c) == :ok
    end

    auth = {:bearer_sha256, digest(@token), digest(@operator_token)}
    {:ok, c} = C.start(spec(ctx, %{auth: auth}))
    assert c.http.ops == "/v1/ops"
    assert c.http.mcp == "/v1/mcp"
    assert c.http.ui == "/v1/ui"
    assert get_ui(c.http) == {200, UI.page()}

    for {token, subject, perms} <- [
          {@token, "rehearsal-client", [:dispatch, :receipt_read]},
          {@operator_token, "rehearsal-operator", [:route_read, :route_write]}
        ] do
      {:ok, want} = Principal.new(@tenant, subject, :sandbox, perms)
      assert Ingress.authenticate(c.http.primary.ingress, "Bearer " <> token) == {:ok, want}
    end

    shown = inspect(c, limit: :infinity, printable_limit: :infinity)

    for t <- [@token, @operator_token],
        x <- [t, inspect(digest(t)), Base.encode16(digest(t), case: :lower)],
        do: refute(shown =~ x)

    # The operations read the composition's own store.
    assert {200, body} = post_ops(c.http, "read", @operator_token)
    assert %{"ok" => true, "effective_revision" => %{"rev" => 1}} = JSON.decode!(body)
    assert {403, _} = post_ops(c.http, "read", @token)
    assert {401, _} = post_ops(c.http, "read", @token <> "x")

    # So does the MCP tool, with the same answer and the same denial.
    assert {200, message} = post_mcp(c.http, @operator_token)
    assert %{"result" => %{"isError" => false, "content" => [text]}} = JSON.decode!(message)
    assert text == %{"type" => "text", "text" => body}
    assert {200, message} = post_mcp(c.http, @token)
    assert %{"result" => %{"isError" => true} = denied} = JSON.decode!(message)
    assert %{"error" => "denied"} = denied["structuredContent"]
    assert {401, _} = post_mcp(c.http, @token <> "x")
    assert C.stop(c) == :ok
  end

  test "C8: a fallback revision gets its backup, a one-attempt revision none; mixed forms are refused",
       %{tmp_dir: dir} = ctx do
    # {max_attempts, fallback_on_refusal} => {backup, attempts}, or the refusal.
    for {{attempts, fallback}, want} <- [
          {{2, true}, {"b", 2}},
          {{1, false}, {:none, 1}},
          {{2, false}, :unsupported_attempt_policy},
          {{1, true}, :unsupported_attempt_policy}
        ] do
      store = route_store!(Path.join(dir, "route-#{attempts}-#{fallback}"), attempts, fallback)
      {:ok, c} = C.start(spec(ctx, %{store: store, auth: bearer(@token)}))
      reader = fn _max, _remaining -> {:ok, "{}"} end

      got =
        case Ingress.prepare(c.http.primary.ingress, "Bearer " <> @token, reader) do
          {:ok, p} ->
            assert p.plan.primary == "a"
            assert is_nil(p.backup_target) == (p.plan.backup == :none)
            {p.plan.backup, p.max_attempts}

          {:error, reason} ->
            reason
        end

      assert got == want, inspect({attempts, fallback})
      assert C.stop(c) == :ok
      :ok = FileStore.stop(store)
    end
  end

  test "C9: a successor authority frees the undispatched hold, keeps the dispatched unit and refuses old grants",
       ctx do
    {:ok, c} = C.start(spec(ctx, %{auth: bearer(@token)}))
    :ok = Instance.subscribe(c.http.primary.authority)
    seed!(c, @tenant, "rq-before")
    owner = spawn(fn -> receive do: (:never -> :ok) end)
    on_exit(fn -> Process.exit(owner, :kill) end)

    # Reserved, never dispatched: released, so its slot and unit are free again.
    first = authority(c)
    {:ok, held} = Authority.reserve(first, "held", owner, 1)
    kill!(first)
    second = successor!(2)
    assert authority(c) == second and second != first
    assert Authority.snapshot(second).grants[held].state == :released
    assert Authority.authorize(second, held) == {:error, :stale_incarnation}

    # Dispatched: slot and unit stay held while its owner lives, then the unit alone.
    {:ok, sent} = Authority.reserve(second, "sent", owner, 1)
    {:ok, ^sent} = Authority.authorize(second, sent)
    kill!(second)
    third = successor!(3)
    assert %{active: 1, encumbered_units: 1} = Authority.snapshot(third)
    kill!(owner)
    assert_receive {:telelem_admission, _, {:owner_down, ^owner, [{^sent, {:ok, ^sent}}]}}, @t

    for f <- [&Authority.authorize/2, &Authority.cancel/2],
        do: assert(f.(third, sent) == {:error, :stale_incarnation})

    # Units are counted, and limit nothing.
    last = spawn(fn -> receive do: (:never -> :ok) end)
    on_exit(fn -> Process.exit(last, :kill) end)
    {:ok, rest} = Authority.reserve(third, "rest", last, @many)
    {:ok, ^rest} = Authority.authorize(third, rest)
    kill!(last)
    assert_receive {:telelem_admission, _, {:owner_down, ^last, [{^rest, {:ok, ^rest}}]}}, @t

    # An ordinary request is admitted: it dials, and both upstreams refuse the connection.
    # Its two grants were never dispatched, so they are released.
    assert {502, _} = post_chat(c.http)
    assert %{receipts: 2} = Store.stats(c.receipts)
    snap = Authority.snapshot(third)
    assert %{active: 0, spent_units: 0} = snap
    assert snap.encumbered_units == @many + 1
    tried = Map.values(Map.drop(snap.grants, [held, sent, rest]))
    assert [%{state: :released}, %{state: :released}] = tried
    assert snap.grants[sent].state == :unresolved and snap.grants[rest].state == :unresolved

    # The receipts store outlived both; the composition lost nothing.
    assert {200, _} = get_receipt(c.http, "rq-before", @token)
    refute C.lost?(c)
    assert C.stop(c) == :ok
    refute Process.alive?(third)
  end

  ## helpers

  # {status, body} of one operation with a body that is valid for `read`.
  defp post_ops(http, verb, token) do
    body = JSON.encode!(%{route_id: @route})

    conn =
      Plug.Test.conn(:post, "/v1/ops/" <> verb, body)
      |> Plug.Conn.put_req_header("authorization", "Bearer " <> token)
      |> Plug.Conn.put_req_header("content-length", Integer.to_string(byte_size(body)))
      |> HTTP.call(http)

    {conn.status, conn.resp_body}
  end

  # The operator page, asked for without a credential.
  defp get_ui(http) do
    conn = :get |> Plug.Test.conn("/v1/ui") |> HTTP.call(http)
    {conn.status, conn.resp_body}
  end

  # One `read_route` call over MCP.
  defp post_mcp(http, token) do
    version = "2026-07-28"

    meta = %{
      "io.modelcontextprotocol/protocolVersion" => version,
      "io.modelcontextprotocol/clientCapabilities" => %{}
    }

    params = %{name: "read_route", arguments: %{route_id: @route}, _meta: meta}
    body = JSON.encode!(%{jsonrpc: "2.0", id: 1, method: "tools/call", params: params})

    headers = [
      {"authorization", "Bearer " <> token},
      {"content-length", Integer.to_string(byte_size(body))},
      {"mcp-protocol-version", version},
      {"mcp-method", "tools/call"},
      {"mcp-name", "read_route"}
    ]

    conn = Plug.Test.conn(:post, "/v1/mcp", body)
    put = fn {name, value}, conn -> Plug.Conn.put_req_header(conn, name, value) end
    conn = headers |> Enum.reduce(conn, put) |> HTTP.call(http)
    {conn.status, conn.resp_body}
  end

  defp authority(c), do: Instance.authority(c.http.primary.authority)

  # Waits for the successor of this incarnation (the test is subscribed); consumes both
  # of its announcements.
  defp successor!(incarnation) do
    assert_receive {:telelem_admission, _, {:fenced, ^incarnation, _}}, @t
    assert_receive {:telelem_admission, _, {:authority_up, pid, ^incarnation}}, @t
    pid
  end

  # {status, body} of one chat request with the right token, on Plug's test adapter.
  defp post_chat(http) do
    conn =
      Plug.Test.conn(:post, "/v1/chat/completions", "{}")
      |> Plug.Conn.put_req_header("authorization", "Bearer " <> @token)
      |> Plug.Conn.put_req_header("content-length", "2")
      |> HTTP.call(http)

    {conn.status, conn.resp_body}
  end

  # A second route store, provisioned with this attempt policy.
  defp route_store!(dir, attempts, fallback) do
    File.mkdir_p!(dir)
    File.chmod!(dir, 0o700)

    rev =
      Revision.new!(
        route_id: @route,
        rev: 1,
        deployments: ["a", "b"],
        preferred: "a",
        fallback_on_refusal: fallback,
        deadline_ms: 5000,
        max_attempts: attempts
      )

    :ok = FileStore.provision(dir, @tenant, rev)

    {:ok, fs} =
      FileStore.start(
        name: :telelem_composition_attempts_store,
        dir: dir,
        tenant_id: @tenant,
        route_id: @route
      )

    on_exit(fn -> if Process.alive?(fs), do: FileStore.stop(fs) end)
    fs
  end

  # One ingress event of the tenant, through the composition's canonical producer.
  defp seed!(c, tenant, id) do
    {:ok, w} = Writer.open(c.http.primary.producer, tenant, id)

    event = %Event{
      tenant_id: tenant,
      request_id: id,
      route_rev: 1,
      attempt: 0,
      deployment_id: :none,
      at_ms: 0,
      kind: :ingress,
      outcome: :none,
      exposure: :none
    }

    {:ok, _} = Writer.record(w, event)
    :ok
  end

  # {status, body} of one GET on Plug's test adapter: no socket.
  defp get_receipt(http, id, token) do
    conn =
      Plug.Test.conn(:get, "/v1/receipts/" <> id)
      |> Plug.Conn.put_req_header("authorization", "Bearer " <> token)
      |> HTTP.call(http)

    {conn.status, conn.resp_body}
  end

  defp victim_pid(c, :root), do: c.tree.root
  defp victim_pid(c, :guards), do: c.tree.guards
  defp victim_pid(c, :coordinators), do: c.tree.coordinators
  defp victim_pid(c, k), do: Map.fetch!(c, k)

  defp kill!(pid) do
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}, @t
  end

  defp await_dead!(pid) do
    ref = Process.monitor(pid)
    assert_receive {:DOWN, ^ref, :process, ^pid, _}, @t
  end

  defp mailbox do
    {:messages, ms} = Process.info(self(), :messages)
    ms
  end

  # Bounded re-reads; no sleep.
  defp until!(done?, until \\ System.monotonic_time(:millisecond) + @t) do
    cond do
      done?.() -> :ok
      System.monotonic_time(:millisecond) >= until -> flunk("not reached in time")
      true -> until!(done?, until)
    end
  end

  # Empties it: a stop that was given up can leave a late reply.
  defp mailbox! do
    receive do
      _ -> mailbox!()
    after
      0 -> :ok
    end
  end

  defp io_counts do
    inet =
      for p <- Port.list(),
          {:name, n} <- [Port.info(p, :name)],
          n in [~c"tcp_inet", ~c"udp_inet", ~c"sctp_inet"],
          do: p

    {length(inet), length(:socket.which_sockets())}
  end

  defp listing(dir) do
    dir
    |> Path.join("**")
    |> Path.wildcard(match_dot: true)
    |> Enum.map(&{&1, File.lstat!(&1).size})
    |> Enum.sort()
  end

  defp bindings!(dir, sb, store_dir) do
    %{cert: der} = :public_key.pkix_test_root_cert(~c"telelem composition test CA", [])
    pem = :public_key.pem_encode([{:Certificate, der, :not_encrypted}])
    fx = Path.join(dir, "fx")
    File.mkdir_p!(fx)

    doc = %{
      "version" => 2,
      "tenant_id" => @tenant,
      "mode" => "sandbox",
      "fixture_targets" => %{
        "a" => %{"host" => "127.0.0.1", "port" => 1, "ca_pem" => pem},
        "b" => %{"host" => "127.0.0.1", "port" => 2, "ca_pem" => pem}
      },
      "sandbox_store_root" => store_dir,
      "sandbox_signer_ref" => "sandbox:local-fixture"
    }

    {:ok, b} = Bootstrap.from_map(doc, fixture_root: fx, sandbox_root: sb)
    b
  end
end
