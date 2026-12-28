defmodule Telelem.Sandbox.RememberedBindingsTest do
  # Bootstrap remembers the `Bindings` it accepted, so that `Bindings.check/1` and
  # `VerifiedTarget.check/2` need not repeat the full check for the same value. These
  # tests hold that only the identical value is answered from memory, that every
  # changed one gets the answer of the full check, and that nothing refused is kept.
  #
  # Synchronous: the memory and the call counter belong to the whole VM.
  use ExUnit.Case, async: false

  alias Telelem.Sandbox
  alias Telelem.Sandbox.{Bindings, Bootstrap, Principal, VerifiedTarget}

  @moduletag :tmp_dir
  @bindings {Bindings, :accepted}
  @targets {VerifiedTarget, :accepted_targets}
  # Part of every full check of a target, and called by nothing else here.
  @full {VerifiedTarget, :loopback, 1}

  setup %{tmp_dir: d} do
    forget()
    on_exit(&forget/0)
    fx = Path.join(d, "fixture")
    File.mkdir_p!(fx)
    File.mkdir_p!(Path.join(d, "sandbox/store"))

    doc = %{
      "version" => 2,
      "tenant_id" => "local",
      "mode" => "sandbox",
      "fixture_targets" => %{
        "a" => %{"host" => "127.0.0.1", "port" => 18443, "ca_pem" => ca_pem()},
        "b" => %{"host" => "127.0.0.1", "port" => 18444, "ca_pem" => ca_pem()}
      },
      "sandbox_store_root" => Path.join(d, "sandbox/store"),
      "sandbox_signer_ref" => "sandbox:local-fixture"
    }

    opts = [fixture_root: fx, sandbox_root: Path.join(d, "sandbox")]
    {:ok, b} = Bootstrap.from_map(doc, opts)
    {:ok, p} = Principal.new("local", "operator", :sandbox, [:dispatch])
    %{doc: doc, opts: opts, b: b, a: b.fixture_targets["a"], p: p}
  end

  test "the accepted value is not checked in full again, by check or resolve",
       %{b: b, a: a} = c do
    run = fn ->
      assert :ok = Bindings.check(b)
      assert :ok = VerifiedTarget.check(a, "a")
      assert {:ok, ^a} = Sandbox.resolve(c.p, b, "a")
    end

    assert full(run) == 0
    # Also for an equal value that shares no memory with it.
    copy = b |> :erlang.term_to_binary() |> :erlang.binary_to_term()
    assert full(fn -> assert :ok = Bindings.check(copy) end) == 0

    # Control: the counter sees the full checks, and they accept the value too.
    forget()
    assert full(run) > 0
  end

  test "every changed target gets the full check and is refused, alone and in Bindings", c do
    %{a: a, b: b} = c
    other = b.fixture_targets["b"]

    changes = [
      deployment_id: "b",
      scheme: :http,
      host: "192.0.2.1",
      host: "127.0.0.2",
      address: {127, 0, 0, 2},
      port: 0,
      port: 18443.0,
      cacerts: [],
      cacerts: other.cacerts,
      cacerts: a.cacerts ++ a.cacerts,
      ca_sha256: [],
      ca_sha256: other.ca_sha256,
      connections: nil,
      connections: :http2,
      verify: :verify_none
    ]

    for {k, v} <- changes do
      changed = Map.put(a, k, v)
      assert {:error, why} = VerifiedTarget.check(changed, "a")
      tampered = put_in(b.fixture_targets["a"], changed)
      assert {:error, :invalid_fixture_targets} = Bindings.check(tampered)
      assert {:denied, :invalid_bindings} = Sandbox.resolve(c.p, tampered, "a")
      # Nor the untouched target of a tampered envelope.
      assert {:denied, :invalid_bindings} = Sandbox.resolve(c.p, tampered, "b")
      # The full check says the same without any memory.
      assert {:error, ^why} = without_memory(fn -> VerifiedTarget.check(changed, "a") end)
    end

    # Every field of the struct is in the list.
    assert Map.keys(a) -- [:__struct__ | Keyword.keys(changes)] == []
  end

  test "a remembered target is accepted only under its own ID", %{a: a, b: b} do
    for id <- ["b", "c", "", "a/b", nil, :a],
        do: assert({:error, :target_id_mismatch} = VerifiedTarget.check(a, id))

    swapped = %{"a" => b.fixture_targets["b"], "b" => a}

    assert {:error, :invalid_fixture_targets} =
             Bindings.check(%{b | fixture_targets: swapped})

    for bad <- [nil, %{}, Map.from_struct(a), {a}],
        do: assert({:error, :target_unverified} = VerifiedTarget.check(bad, "a"))
  end

  test "every other changed field of Bindings is refused", %{b: b, a: a} = c do
    changes = [
      tenant_id: "no/id",
      mode: :serving,
      fixture_targets: %{},
      fixture_targets: %{"a" => a, "b" => %{a | deployment_id: "b"}},
      sandbox_store_root: "/var/lib/telelem/store",
      sandbox_store_root: b.sandbox_store_root <> "/..",
      sandbox_signer_ref: "file:/key",
      extra: true
    ]

    for {k, v} <- changes do
      changed = Map.put(b, k, v)
      assert {:error, why} = Bindings.check(changed)
      assert {:error, ^why} = without_memory(fn -> Bindings.check(changed) end)
      assert {:denied, :invalid_bindings} = Sandbox.resolve(c.p, changed, "a")
    end

    assert Map.keys(b) -- [:__struct__ | Keyword.keys(changes)] == []
  end

  test "memory gives no access: tenant, permission and mode are checked on every call", c do
    for {tenant, mode, perms, why} <- [
          {"other", :sandbox, [:dispatch], :no_binding},
          {"local", :sandbox, [:route_read], :permission_denied},
          {"local", :serving, [:dispatch], :no_serving_resolver}
        ] do
      {:ok, p} = Principal.new(tenant, "operator", mode, perms)
      assert {:ok, _} = Sandbox.resolve(c.p, c.b, "a")
      assert {:denied, ^why} = Sandbox.resolve(p, c.b, "a")
    end

    assert {:denied, :invalid_principal} = Sandbox.resolve(nil, c.b, "a")

    # The same targets for another tenant: only the targets are answered from memory,
    # the envelope is another value, and it stays closed to this principal.
    foreign = %{c.b | tenant_id: "other"}
    assert full(fn -> assert :ok = Bindings.check(foreign) end) == 0
    assert :persistent_term.get(@bindings) == c.b
    assert {:denied, :no_binding} = Sandbox.resolve(c.p, foreign, "a")
  end

  test "a refused value is not remembered and does not displace the accepted one",
       %{b: b, doc: doc} = c do
    bad = put_in(b.fixture_targets["a"].port, 0)
    assert {:error, :invalid_fixture_targets} = Bindings.remember(bad)
    assert {:error, :invalid_signer_ref} = Bindings.remember(%{c.b | sandbox_signer_ref: "x"})
    assert {:error, :invalid_bindings} = Bindings.remember(nil)
    assert {:error, :target_unverified} = VerifiedTarget.remember_targets(bad.fixture_targets)

    doc = put_in(doc["fixture_targets"]["a"]["host"], "192.0.2.1")
    assert {:error, {:non_loopback_host, "a"}} = Bootstrap.from_map(doc, c.opts)

    assert :persistent_term.get(@bindings) === c.b
    assert :persistent_term.get(@targets) === c.b.fixture_targets
    assert {:error, :invalid_fixture_targets} = Bindings.check(bad)
  end

  test "check remembers nothing; the next accepted Bindings replace the memory",
       %{doc: doc} = c do
    forget()
    assert :ok = Bindings.check(c.b)
    assert :ok = VerifiedTarget.check(c.a, "a")
    assert :persistent_term.get(@bindings, nil) == nil
    assert :persistent_term.get(@targets, nil) == nil

    {:ok, _} = Bootstrap.from_map(c.doc, c.opts)
    ca = %{"host" => "127.0.0.1", "port" => 18443, "ca_pem" => ca_pem()}
    {:ok, new} = Bootstrap.from_map(put_in(doc["fixture_targets"]["a"], ca), c.opts)
    assert :persistent_term.get(@bindings) === new
    # The earlier target is another value now, so it gets the full check.
    assert new.fixture_targets["a"] != c.a
    assert full(fn -> assert :ok = VerifiedTarget.check(c.a, "a") end) == 1
  end

  defp forget, do: for(k <- [@bindings, @targets], do: :persistent_term.erase(k))

  defp without_memory(f) do
    kept = for k <- [@bindings, @targets], do: {k, :persistent_term.get(k)}
    forget()
    answer = f.()
    for {k, v} <- kept, do: :persistent_term.put(k, v)
    answer
  end

  # Full checks of a target while `f` runs.
  defp full(f) do
    1 = :erlang.trace_pattern(@full, true, [:call_count])

    try do
      f.()
      {:call_count, n} = :erlang.trace_info(@full, :call_count)
      n
    after
      :erlang.trace_pattern(@full, false, [:call_count])
    end
  end

  defp ca_pem do
    ec = [digest: :sha256, key: {:namedCurve, :secp256r1}]
    %{cert: der} = :public_key.pkix_test_root_cert(~c"telelem sandbox test CA", ec)
    :public_key.pem_encode([{:Certificate, der, :not_encrypted}])
  end
end
