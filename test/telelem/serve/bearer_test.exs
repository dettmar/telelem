defmodule Telelem.Serve.BearerTest.CountingStore do
  @moduledoc false
  # Wraps a real `RevisionStore` and reports each fetch to the test process.
  @behaviour Telelem.Ops.RevisionStore

  @impl true
  def fetch({mod, arg, pid}, tenant, route) do
    send(pid, {:store_fetch, tenant, route})
    mod.fetch(arg, tenant, route)
  end

  @impl true
  def compare_and_write({mod, arg, _pid}, tenant, route, expected, new, digest),
    do: mod.compare_and_write(arg, tenant, route, expected, new, digest)
end

defmodule Telelem.Serve.BearerTest do
  @moduledoc """
  Offline tests for `Telelem.Serve.Bearer.new/1,2` and its callback, alone and
  as Ingress's `:authenticate`. Synthetic fixture tokens only.

  Not covered: timing (constant-time comparison is a property of
  `:crypto.hash_equals/2`, not measured here), a listener, HTTP header
  handling, credential issuance or delivery.
  """
  # Synchronous for the same reason as IngressTest: the `capture_log/1`
  # assertions must not pick up logs from concurrently running async modules.
  use ExUnit.Case, async: false
  use ExUnitProperties

  import ExUnit.CaptureLog

  alias Telelem.Instance.ManualClock
  alias Telelem.Ops.{Context, MemoryStore}
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.{Bootstrap, Principal}
  alias Telelem.Serve.{Bearer, Ingress}
  alias Telelem.Serve.Ingress.Prepared
  alias Telelem.Serve.BearerTest.CountingStore

  @token_a "fixture-token-a.synthetic_0001~+/=="
  @token_b "fixture-token-b"
  @token_c "fixture-token-c"
  @all_perms [:dispatch, :route_read, :route_write, :receipt_read]

  defp sha(t), do: :crypto.hash(:sha256, t)

  defp entries do
    [
      {sha(@token_a), "local", "alice", [:dispatch]},
      {sha(@token_b), "local", "bob", [:route_read]},
      {sha(@token_c), "other", "carol", [:dispatch]}
    ]
  end

  defp auth do
    {:ok, f} = Bearer.new(entries())
    f
  end

  defp entry(i, perms \\ [:dispatch]), do: {sha("fixture-#{i}"), "local", "s#{i}", perms}

  ## Configuration

  test "builds one sandbox principal per entry through Principal.new/4" do
    f = auth()
    assert is_function(f, 1)

    {:ok, a} = Principal.new("local", "alice", :sandbox, [:dispatch])
    {:ok, b} = Principal.new("local", "bob", :sandbox, [:route_read])
    {:ok, c} = Principal.new("other", "carol", :sandbox, [:dispatch])

    assert f.("Bearer " <> @token_a) == {:ok, a}
    assert f.("Bearer " <> @token_b) == {:ok, b}
    assert f.("Bearer " <> @token_c) == {:ok, c}
    assert Principal.check(a) == :ok
  end

  test "accepts 1 and 16 entries and 0 to 4 distinct permissions" do
    assert {:ok, _} = Bearer.new([entry(1)])
    assert {:ok, f} = Bearer.new(for i <- 1..16, do: entry(i))
    assert {:ok, %Principal{subject_id: "s16"}} = f.("Bearer fixture-16")

    assert {:ok, g} = Bearer.new([entry(1, []), entry(2, @all_perms)])
    assert {:ok, %Principal{permissions: none}} = g.("Bearer fixture-1")
    assert {:ok, %Principal{permissions: all}} = g.("Bearer fixture-2")
    assert MapSet.size(none) == 0
    assert all == MapSet.new(@all_perms)
  end

  test "every malformed or out-of-bounds configuration is the fixed :invalid_config" do
    sixteen = for i <- 1..16, do: entry(i)
    d = sha("fixture-x")

    bad = [
      nil,
      :entries,
      %{},
      {entry(1)},
      MapSet.new([entry(1)]),
      [],
      sixteen ++ [entry(17)],
      # Improper lists, including one whose bad tail is past the 16th entry.
      [entry(1) | entry(2)],
      [entry(1) | :tail],
      sixteen ++ :tail,
      # Duplicate digest, even with a different identity.
      [entry(1), {elem(entry(1), 0), "local", "other-subject", [:dispatch]}],
      # Entry shape.
      [{d, "local", "s"}],
      [{d, "local", "s", [:dispatch], :extra}],
      [[d, "local", "s", [:dispatch]]],
      [%{digest: d, tenant_id: "local", subject_id: "s", permissions: [:dispatch]}],
      # Digest: raw 32 bytes only.
      [{binary_part(d, 0, 31), "local", "s", [:dispatch]}],
      [{d <> <<0>>, "local", "s", [:dispatch]}],
      [{Base.encode16(d, case: :lower), "local", "s", [:dispatch]}],
      [{<<d::binary, 1::1>>, "local", "s", [:dispatch]}],
      [{:digest, "local", "s", [:dispatch]}],
      # IDs.
      [{d, "", "s", [:dispatch]}],
      [{d, "local", "", [:dispatch]}],
      [{d, "lo cal", "s", [:dispatch]}],
      [{d, "local", "s/1", [:dispatch]}],
      [{d, String.duplicate("t", 65), "s", [:dispatch]}],
      [{d, "local", ~c"s", [:dispatch]}],
      [{d, :local, "s", [:dispatch]}],
      # Permissions.
      [{d, "local", "s", MapSet.new([:dispatch])}],
      [{d, "local", "s", :dispatch}],
      [{d, "local", "s", [:dispatch, :dispatch]}],
      [{d, "local", "s", [:route_plan]}],
      [{d, "local", "s", ["dispatch"]}],
      [{d, "local", "s", [:dispatch | :route_read]}],
      [{d, "local", "s", @all_perms ++ [:dispatch]}],
      [{d, "local", "s", @all_perms ++ [:other]}]
    ]

    log =
      capture_log(fn ->
        for cfg <- bad, do: assert(Bearer.new(cfg) == {:error, :invalid_config}, inspect(cfg))
      end)

    assert log == ""
  end

  test "retained binaries reference only their own bytes" do
    # OTP 28 already copies slices this small; `new/1` copies regardless, so
    # this holds whatever the caller's binaries reference.
    big = :binary.copy(sha("fixture-big") <> "localsubject" <> String.duplicate("x", 4096))
    d = binary_part(big, 0, 32)

    {:ok, f} = Bearer.new([{d, binary_part(big, 32, 5), binary_part(big, 37, 7), [:dispatch]}])
    {:ok, p} = f.("Bearer fixture-big")
    assert {p.tenant_id, p.subject_id} == {"local", "subject"}
    assert :binary.referenced_byte_size(p.tenant_id) == 5
    assert :binary.referenced_byte_size(p.subject_id) == 7

    {:env, [table]} = Function.info(f, :env)
    assert [{^d, ^p}] = table
    assert :binary.referenced_byte_size(hd(table) |> elem(0)) == 32
  end

  ## Requests

  test "scheme is ASCII case-insensitive and takes one or more spaces" do
    f = auth()

    for scheme <- ["Bearer", "bearer", "BEARER", "bEaReR"],
        sep <- [" ", "  ", String.duplicate(" ", 900)] do
      assert {:ok, %Principal{subject_id: "alice"}} = f.(scheme <> sep <> @token_a)
    end
  end

  test "the size bound applies to the whole value before parsing" do
    token = String.duplicate("A", 1024 - byte_size("Bearer "))
    long = token <> "B"

    {:ok, f} =
      Bearer.new([
        {sha(token), "local", "max", [:dispatch]},
        {sha(long), "local", "long", [:dispatch]}
      ])

    assert byte_size("Bearer " <> token) == Bearer.max_input_bytes()
    assert {:ok, %Principal{subject_id: "max"}} = f.("Bearer " <> token)
    # 1025 bytes: refused although its token is configured.
    assert f.("Bearer " <> long) == {:error, :unauthenticated}
    # Padding spaces count too.
    assert f.("Bearer  " <> token) == {:error, :unauthenticated}
    assert f.(String.duplicate("x", 1_000_000)) == {:error, :unauthenticated}
  end

  test "the original token is hashed, exactly as received" do
    {:ok, f} = Bearer.new([{sha("abc=="), "local", "padded", [:dispatch]}])
    assert {:ok, %Principal{subject_id: "padded"}} = f.("Bearer abc==")

    for miss <- ["Bearer abc", "Bearer abc=", "Bearer abc===", "Bearer ABC==", "Bearer  abc"] do
      assert f.(miss) == {:error, :unauthenticated}, miss
    end
  end

  test "new/2: a token below the minimum is refused although it is configured" do
    tokens = ["a", "abcdefg", "abcdefg==", "abcdefgh", "abcdefgh=="]
    entries = for {t, i} <- Enum.with_index(tokens), do: {sha(t), "local", "s#{i}", [:dispatch]}
    {:ok, any} = Bearer.new(entries)
    {:ok, eight} = Bearer.new([{sha(""), "local", "empty", [:dispatch]} | entries], 8)

    for t <- tokens, do: assert({:ok, %Principal{}} = any.("Bearer " <> t))

    # Padding does not count towards the minimum.
    for t <- ["", "a", "abcdefg", "abcdefg==", "========"],
        do: assert(eight.("Bearer " <> t) == {:error, :unauthenticated}, inspect(t))

    for t <- ["abcdefgh", "abcdefgh=="] do
      assert eight.("Bearer " <> t) == any.("Bearer " <> t)
      assert {:ok, %Principal{}} = eight.("bearer   " <> t)
    end

    for input <- [nil, :credential, "abcdefgh", "Bearer ijklmnop", <<"Bearer abcdefgh", 1::1>>],
        do: assert(eight.(input) == {:error, :unauthenticated})
  end

  test "new/2: the minimum is 1 to the input bound; entries are checked as in new/1" do
    assert {:ok, _} = Bearer.new([entry(1)], 1)
    assert {:ok, _} = Bearer.new([entry(1)], Bearer.max_input_bytes())

    for min <- [0, -1, Bearer.max_input_bytes() + 1, 8.0, nil, "8"],
        do: assert(Bearer.new([entry(1)], min) == {:error, :invalid_config}, inspect(min))

    for bad <- [[], nil, [entry(1), entry(1)]],
        do: assert(Bearer.new(bad, 8) == {:error, :invalid_config})
  end

  test "malformed input and a well-formed miss give the same fixed result" do
    f = auth()

    malformed = [
      nil,
      :credential,
      123,
      ~c"Bearer fixture-token-b",
      %{authorization: "Bearer " <> @token_b},
      {"authorization", "Bearer " <> @token_b},
      ["Bearer ", @token_b],
      <<"Bearer ", @token_b::binary, 1::1>>,
      "",
      "Bearer",
      "Bearer ",
      "Bearer    ",
      "Bearer" <> @token_b,
      "Bearer\t" <> @token_b,
      "Bearer \t" <> @token_b,
      "Bearer " <> @token_b,
      " Bearer " <> @token_b,
      "Bearer " <> @token_b <> " ",
      "Bearer " <> @token_b <> "\t",
      "Bearer " <> @token_b <> "\r\n",
      "Bearer " <> @token_b <> "\0",
      "Bearer " <> @token_b <> " x",
      "Bearer " <> @token_b <> ",",
      "Bearer " <> @token_b <> ", realm=x",
      "Bearer realm=" <> @token_b,
      "Bearer =",
      "Bearer ==",
      "Bearer =" <> @token_b,
      "Bearer ab=c",
      "Bearer ab==c",
      "Bearer a\"b",
      "Bearer a:b",
      "Bearer a%2Fb",
      "Bearer aéb",
      "Bearer " <> <<0xFF, 0xFE>>,
      "Bearers " <> @token_b,
      "Bear " <> @token_b,
      "Béarer " <> @token_b,
      "Basic " <> @token_b,
      "Token " <> @token_b,
      @token_b
    ]

    miss = [
      "Bearer fixture-token-d",
      "Bearer FIXTURE-TOKEN-B",
      "Bearer fixture-token-b=",
      "Bearer " <> Base.encode16(sha(@token_b), case: :lower),
      "Bearer " <> Base.encode64(sha(@token_b))
    ]

    log =
      capture_log(fn ->
        for input <- malformed ++ miss,
            do: assert(f.(input) == {:error, :unauthenticated}, inspect(input))
      end)

    assert log == ""
  end

  test "outputs never carry the token, the digest or the entries" do
    f = auth()
    shown = inspect(f) <> inspect(Bearer.new(entries())) <> inspect(f.("Bearer nope"))

    for secret <- [
          @token_a,
          @token_b,
          "fixture",
          Base.encode16(sha(@token_a)),
          Base.encode16(sha(@token_a), case: :lower),
          "alice",
          "carol"
        ] do
      refute String.contains?(shown, secret)
    end

    assert Bearer.new([{sha(@token_a), "local", "alice", [:bogus]}]) == {:error, :invalid_config}
  end

  property "random inputs never raise and never authenticate" do
    f = auth()

    check all(
            input <-
              one_of([
                binary(max_length: 1100),
                map(string(:printable, max_length: 64), &("Bearer " <> &1)),
                map(
                  string(Enum.concat([?a..?z, ~c"-._~+/="]), max_length: 64),
                  &("bearer " <> &1)
                ),
                term()
              ]),
            max_runs: 500
          ) do
      assert f.(input) == {:error, :unauthenticated}
    end
  end

  ## Through Ingress

  describe "as Ingress :authenticate" do
    @describetag :tmp_dir

    setup %{tmp_dir: d} do
      %{cert: der} = :public_key.pkix_test_root_cert(~c"telelem bearer test CA", [])
      pem = :public_key.pem_encode([{:Certificate, der, :not_encrypted}])
      fx = Path.join(d, "fx")
      sb = Path.join(d, "sbx")
      File.mkdir_p!(fx)
      File.mkdir_p!(Path.join(sb, "store"))

      doc = %{
        "version" => 2,
        "tenant_id" => "local",
        "mode" => "sandbox",
        "fixture_targets" => %{
          "a" => %{"host" => "127.0.0.1", "port" => 18443, "ca_pem" => pem},
          "b" => %{"host" => "127.0.0.1", "port" => 18444, "ca_pem" => pem}
        },
        "sandbox_store_root" => Path.join(sb, "store"),
        "sandbox_signer_ref" => "sandbox:local-fixture"
      }

      {:ok, bindings} = Bootstrap.from_map(doc, fixture_root: fx, sandbox_root: sb)

      {:ok, mem} = MemoryStore.start_link()

      rev =
        Revision.new!(
          route_id: "chat",
          rev: 1,
          deployments: ["a", "b"],
          preferred: "a",
          fallback_on_refusal: false,
          deadline_ms: 5000,
          max_attempts: 1
        )

      :ok = MemoryStore.seed(mem, "local", rev)
      clock = start_supervised!(ManualClock)
      me = self()

      {:ok, cfg} =
        Ingress.config(
          authenticate: auth(),
          context: %Context{
            mode: :sandbox,
            store: {CountingStore, {MemoryStore, mem, me}},
            revisions: Revision
          },
          bindings: bindings,
          route_id: "chat",
          max_attempts: 1,
          deadline_ceiling_ms: 10_000,
          max_body_bytes: 4096,
          clock: {ManualClock, clock},
          new_gateway_id: fn ->
            send(me, :gateway_id)
            Ingress.random_id()
          end
        )

      reader = fn max, remaining ->
        send(me, {:read_body, max, remaining})
        {:ok, "{}"}
      end

      %{cfg: cfg, reader: reader}
    end

    test "a configured token prepares a request for its configured identity", t do
      assert {:ok, %Prepared{} = p} = Ingress.prepare(t.cfg, "Bearer " <> @token_a, t.reader)
      assert {p.tenant_id, p.subject_id, p.mode} == {"local", "alice", :sandbox}
      assert_received {:store_fetch, "local", "chat"}
      assert_received {:read_body, 4096, _}
      assert_received :gateway_id
    end

    test "denials read no store, no body and generate no ID", t do
      cases = [
        {"Bearer fixture-token-d", :unauthenticated},
        {"Basic " <> @token_a, :unauthenticated},
        {"Bearer " <> @token_a <> " ", :unauthenticated},
        {"Bearer " <> String.duplicate("A", 1018), :unauthenticated},
        {:credential, :unauthenticated},
        # Configured, but without :dispatch.
        {"Bearer " <> @token_b, :permission_denied},
        # Configured, but for a tenant the bindings do not cover.
        {"Bearer " <> @token_c, :no_route}
      ]

      log =
        capture_log(fn ->
          for {input, reason} <- cases do
            assert Ingress.prepare(t.cfg, input, t.reader) == {:error, reason}
            refute_received {:store_fetch, _, _}
            refute_received {:read_body, _, _}
            refute_received :gateway_id
          end
        end)

      assert log == ""
    end
  end
end
