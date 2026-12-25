defmodule Telelem.Sandbox.VerifiedTargetCACheckTest do
  # `VerifiedTarget.build/4` remembers the CA certificates it accepted, so that
  # `check/2` does not decode them on every call. These tests hold that this
  # saves work and changes no answer:
  #
  #   * a remembered CA is not decoded again; any other bytes are, and get the
  #     answer that the full check gives them;
  #   * refused bytes are never remembered, and `check/2` remembers nothing;
  #   * every other rule still applies to a target whose CA is remembered;
  #   * over real loopback TLS, a remembered CA gives no trust by itself: a
  #     foreign, replaced or expired CA, an expired leaf and a wrong name are
  #     refused in every handshake.
  #
  # Every handshake here is made twice, with the CA as DER (`tls_opts/1`) and in the
  # remembered decoded form (`connect_opts/1`), and must end the same way.
  #
  # Synchronous: the memory and the call counter belong to the whole VM.
  use ExUnit.Case, async: false

  import Bitwise
  require Record

  alias Telelem.Sandbox
  alias Telelem.Sandbox.{Bindings, Principal, VerifiedTarget}

  @hrl "public_key/include/public_key.hrl"
  Record.defrecordp(:otp_cert, :OTPCertificate, Record.extract(:OTPCertificate, from_lib: @hrl))

  Record.defrecordp(
    :otp_tbs,
    :OTPTBSCertificate,
    Record.extract(:OTPTBSCertificate, from_lib: @hrl)
  )

  @key {VerifiedTarget, :accepted_cas}
  @decoded {VerifiedTarget, :decoded_cas}
  @ca_cert {VerifiedTarget, :ca_cert?, 1}
  @io_ms 5_000
  @ec [digest: :sha256, key: {:namedCurve, :secp256r1}]

  setup do
    before = :persistent_term.get(@key, [])
    decoded = :persistent_term.get(@decoded, %{})
    :persistent_term.put(@key, [])
    :persistent_term.put(@decoded, %{})

    on_exit(fn ->
      :persistent_term.put(@key, before)
      :persistent_term.put(@decoded, decoded)
    end)

    %{cert: der, key: key} = root()
    %{der: der, ca_key: key}
  end

  # ── work saved ──────────────────────────────────────────────────────────

  test "a remembered CA is not decoded again by check, Bindings.check or resolve", %{der: der} do
    {:ok, a} = VerifiedTarget.build("a", "127.0.0.1", 18443, [der])
    {:ok, b} = VerifiedTarget.build("b", "127.0.0.1", 18444, [der])

    bindings = %Bindings{
      tenant_id: "local",
      mode: :sandbox,
      fixture_targets: %{"a" => a, "b" => b},
      sandbox_store_root: "/tmp/telelem-ca-check/store",
      sandbox_signer_ref: "sandbox:local-fixture"
    }

    {:ok, p} = Principal.new("local", "operator", :sandbox, Principal.permissions())

    assert 0 ==
             decodes(fn ->
               for _ <- 1..20 do
                 assert :ok = VerifiedTarget.check(a, "a")
                 assert :ok = Bindings.check(bindings)
                 assert {:ok, ^a} = Sandbox.resolve(p, bindings, "a")
               end
             end)

    # Positive control: the counter sees a decode when the CA is not remembered.
    :persistent_term.put(@key, [])
    assert 1 == decodes(fn -> assert :ok = VerifiedTarget.check(a, "a") end)
  end

  # ── same answers ────────────────────────────────────────────────────────

  test "one changed bit anywhere is checked in full and answered as without memory", %{der: der} do
    {:ok, t} = VerifiedTarget.build("a", "127.0.0.1", 1, [der])

    answers =
      for i <- 0..(byte_size(der) - 1) do
        other = flip(der, i)
        changed = %{t | cacerts: [other]}

        # The stored digest no longer matches, whatever the certificate says.
        assert outcome(fn -> VerifiedTarget.check(changed, "a") end) in [
                 {:error, :invalid_fixture_ca},
                 {:error, :ca_digest_mismatch},
                 :exit
               ]

        # Digest changed too: only the certificate check is left to answer.
        full = outcome(fn -> VerifiedTarget.ca_cert?(other) end)
        changed = %{changed | ca_sha256: [sha256(other)]}

        expected =
          case full do
            true -> :ok
            false -> {:error, :invalid_fixture_ca}
            :exit -> :exit
          end

        assert 1 ==
                 decodes(fn ->
                   assert expected == outcome(fn -> VerifiedTarget.check(changed, "a") end)
                 end)

        full
      end

    # Both answers occur, so the comparison above is not one-sided.
    assert true in answers and false in answers
    assert :persistent_term.get(@key) == [der]
  end

  test "refused certificates stay refused and are never remembered", ctx do
    {:ok, t} = VerifiedTarget.build("a", "127.0.0.1", 1, [ctx.der])
    leaf = leaf(ctx.der, ctx.ca_key, [])[:cert]

    for bad <- [leaf, ctx.der <> <<0>>, binary_part(ctx.der, 0, 40), "", "not DER", nil, :ca] do
      for cas <- [[bad], [ctx.der, bad], [bad, ctx.der]], _ <- 1..3 do
        assert {:error, :invalid_fixture_ca} = VerifiedTarget.build("a", "127.0.0.1", 1, cas)
        changed = %{t | cacerts: cas, ca_sha256: Enum.map(cas, &sha256/1)}
        assert {:error, :invalid_fixture_ca} = VerifiedTarget.check(changed, "a")
      end
    end

    assert :persistent_term.get(@key) == [ctx.der]
  end

  test "a refused target leaves no memory of its valid CA", %{der: der} do
    assert {:error, :invalid_port} = VerifiedTarget.build("a", "127.0.0.1", 0, [der])
    assert {:error, :target_id_mismatch} = VerifiedTarget.build("a/b", "127.0.0.1", 1, [der])
    assert {:error, :non_loopback_host} = VerifiedTarget.build("a", "192.0.2.1", 1, [der])
    assert :persistent_term.get(@key) == []
  end

  test "check/2 remembers nothing, also for a valid CA it has not seen", %{der: der} do
    {:ok, t} = VerifiedTarget.build("a", "127.0.0.1", 1, [der])
    :persistent_term.put(@key, [])
    for _ <- 1..2, do: assert(1 == decodes(fn -> assert :ok = VerifiedTarget.check(t, "a") end))
    assert :persistent_term.get(@key) == []
  end

  test "every other rule still applies to a target whose CA is remembered", %{der: der} do
    {:ok, t} = VerifiedTarget.build("a", "127.0.0.1", 1, [der])
    assert :ok = VerifiedTarget.check(t, "a")

    for {changes, why} <- [
          {%{deployment_id: "b"}, :target_id_mismatch},
          {%{scheme: :http}, :scheme_not_https},
          {%{host: "192.0.2.1"}, :non_loopback_host},
          {%{address: {127, 0, 0, 2}}, :non_loopback_host},
          {%{port: 0}, :invalid_port},
          {%{cacerts: []}, :invalid_fixture_ca},
          {%{cacerts: der}, :invalid_fixture_ca},
          {%{cacerts: [der, der]}, :invalid_fixture_ca},
          {%{cacerts: List.duplicate(der, 9)}, :invalid_fixture_ca},
          {%{ca_sha256: []}, :ca_digest_mismatch},
          {%{ca_sha256: [sha256("other")]}, :ca_digest_mismatch},
          {%{ca_sha256: [String.upcase(sha256(der))]}, :ca_digest_mismatch}
        ] do
      assert {:error, ^why} = VerifiedTarget.check(Map.merge(t, changes), "a")
    end

    assert {:error, :target_unverified} =
             VerifiedTarget.check(Map.put(t, :verify, :verify_none), "a")
  end

  test "at most 128 are remembered; a dropped CA gets the same answer", %{der: der} do
    {:ok, first} = VerifiedTarget.build("a", "127.0.0.1", 1, [der])
    n = byte_size(der) - 1

    # The last byte belongs to the signature, which this check does not verify.
    others = for x <- 1..200, do: binary_part(der, 0, n) <> <<bxor(:binary.last(der), x)>>
    for o <- others, do: assert({:ok, _} = VerifiedTarget.build("a", "127.0.0.1", 1, [o]))

    kept = :persistent_term.get(@key)
    assert length(kept) == 128
    assert Enum.sort(kept) == others |> Enum.take(-128) |> Enum.sort()

    assert 1 == decodes(fn -> assert :ok = VerifiedTarget.check(first, "a") end)

    assert {:error, :ca_digest_mismatch} =
             VerifiedTarget.check(%{first | ca_sha256: [sha256("other")]}, "a")
  end

  # ── the decoded form ────────────────────────────────────────────────────

  test "connect_opts: the decoded form of exactly these bytes, nothing else differs", ctx do
    {:ok, t} = VerifiedTarget.build("a", "127.0.0.1", 1, [ctx.der])
    plain = VerifiedTarget.tls_opts(t)
    opts = VerifiedTarget.connect_opts(t)
    assert opts[:cacerts] == [{:cert, ctx.der, :public_key.pkix_decode_cert(ctx.der, :otp)}]
    assert is_function(opts[:partial_chain], 1)

    assert Enum.sort(Keyword.drop(opts, [:partial_chain, :cacerts])) ==
             Enum.sort(plain -- [cacerts: [ctx.der]])

    # Any other certificate, alone or among known ones, goes to `ssl` as it is.
    for cas <- [[flip(ctx.der, 100)], [ctx.der, flip(ctx.der, 100)], [ctx.der <> <<0>>]] do
      other = %{t | cacerts: cas}
      assert VerifiedTarget.connect_opts(other) == VerifiedTarget.tls_opts(other)
      assert VerifiedTarget.tls_opts(other)[:cacerts] == cas
    end
  end

  test "only accepted certificates are kept decoded, and no more than are remembered", ctx do
    leaf = leaf(ctx.der, ctx.ca_key, [])[:cert]
    assert {:error, _} = VerifiedTarget.build("a", "127.0.0.1", 1, [leaf])
    assert {:error, _} = VerifiedTarget.build("a", "127.0.0.1", 0, [ctx.der])
    assert :persistent_term.get(@decoded) == %{}

    n = byte_size(ctx.der) - 1

    for x <- 1..130 do
      ca = binary_part(ctx.der, 0, n) <> <<bxor(:binary.last(ctx.der), x)>>
      assert {:ok, _} = VerifiedTarget.build("a", "127.0.0.1", 1, [ca])
    end

    kept = Map.keys(:persistent_term.get(@decoded))
    assert length(kept) == 128 and Enum.sort(kept) == Enum.sort(:persistent_term.get(@key))
  end

  # ── every handshake still verifies ──────────────────────────────────────

  test "a remembered CA is still what each handshake verifies the peer against", ctx do
    port = serve(leaf(ctx.der, ctx.ca_key, []))
    %{cert: foreign} = root()

    good = remembered(port, [ctx.der])
    wrong = remembered(port, [foreign])

    # Alternating, so an accepted connection cannot carry over to the next one.
    for _ <- 1..3 do
      assert :ok = handshake(good)
      assert {:error, {:tls_alert, {:unknown_ca, _}}} = handshake(wrong)
    end
  end

  test "after a CA change the old CA's server is refused, although both are remembered", ctx do
    %{cert: new, key: new_key} = root()
    old_port = serve(leaf(ctx.der, ctx.ca_key, []))
    new_port = serve(leaf(new, new_key, []))

    # Same name, other key: the two differ only in their bytes.
    assert subject(new) == subject(ctx.der)
    assert :ok = handshake(remembered(old_port, [ctx.der]))
    assert :ok = handshake(remembered(new_port, [new]))
    assert {:error, {:tls_alert, _}} = handshake(remembered(old_port, [new]))
    assert {:error, {:tls_alert, _}} = handshake(remembered(new_port, [ctx.der]))
  end

  test "an expired CA is refused in the handshake although it is remembered", ctx do
    port = serve(leaf(ctx.der, ctx.ca_key, []))
    assert :ok = handshake(remembered(port, [ctx.der]))

    # The same name and key with past dates: only the dates can refuse it.
    expired = redate(ctx.der, ctx.ca_key, ~c"200101000000Z", ~c"210101000000Z")

    for _ <- 1..2 do
      assert {:error, {:tls_alert, {:certificate_expired, _}}} =
               handshake(remembered(port, [expired]))
    end
  end

  test "an expired leaf and a wrong name are refused under a remembered CA", ctx do
    old = serve(leaf(ctx.der, ctx.ca_key, validity: {{2020, 1, 1}, {2021, 1, 1}}))
    named = serve(leaf(ctx.der, ctx.ca_key, [], <<127, 0, 0, 2>>))

    for _ <- 1..2 do
      assert {:error, {:tls_alert, {:certificate_expired, _}}} =
               handshake(remembered(old, [ctx.der]))

      assert {:error, {:tls_alert, {:bad_certificate, text}}} =
               handshake(remembered(named, [ctx.der]))

      assert to_string(text) =~ "hostname_check_failed"
    end
  end

  test "a pinned intermediate CA is accepted, another one refused" do
    chain = fn ->
      %{server_config: server} =
        :public_key.pkix_test_data(%{
          server_chain: %{
            root: @ec,
            intermediates: [@ec],
            peer: [{:extensions, [san(<<127, 0, 0, 1>>)]} | @ec]
          },
          client_chain: %{root: @ec, peer: @ec}
        })

      [ca] = Enum.filter(server[:cacerts], &:public_key.pkix_is_issuer(server[:cert], &1))
      refute :public_key.pkix_is_self_signed(ca)
      {server, ca}
    end

    {server, ca} = chain.()
    {_, other} = chain.()
    port = serve(server)
    assert :ok = handshake(remembered(port, [ca]))
    assert {:error, {:tls_alert, {:unknown_ca, _}}} = handshake(remembered(port, [other]))
  end

  test "a server that sends its CA reissued with the same key is accepted as before", ctx do
    server = leaf(ctx.der, ctx.ca_key, [])
    reissued = redate(ctx.der, ctx.ca_key, ~c"200101000000Z", ~c"491231000000Z")
    stale = redate(ctx.der, ctx.ca_key, ~c"200101000000Z", ~c"210101000000Z")
    %{cert: foreign} = root()

    new = serve(Keyword.put(server, :cert, [server[:cert], reissued]))
    assert :ok = handshake(remembered(new, [ctx.der]))
    assert {:error, {:tls_alert, _}} = handshake(remembered(new, [foreign]))

    old = serve(Keyword.put(server, :cert, [server[:cert], stale]))
    assert {:error, {:tls_alert, _}} = handshake(remembered(old, [stale]))
  end

  # ── helpers ─────────────────────────────────────────────────────────────

  defp san(ip), do: {:Extension, {2, 5, 29, 17}, false, [iPAddress: ip]}

  defp root, do: :public_key.pkix_test_root_cert(~c"telelem ca check test CA", @ec)

  # The server side of a chain under the given CA.
  defp leaf(ca, ca_key, opts, ip \\ <<127, 0, 0, 1>>) do
    %{server_config: server} =
      :public_key.pkix_test_data(%{
        server_chain: %{
          root: %{cert: ca, key: ca_key},
          peer: [{:extensions, [san(ip)]} | opts] ++ @ec
        },
        client_chain: %{root: @ec, peer: @ec}
      })

    server
  end

  defp redate(der, key, from, to) do
    otp_cert(tbsCertificate: tbs) = :public_key.pkix_decode_cert(der, :otp)

    :public_key.pkix_sign(
      otp_tbs(tbs, validity: {:Validity, {:utcTime, from}, {:utcTime, to}}),
      key
    )
  end

  defp subject(der) do
    otp_cert(tbsCertificate: tbs) = :public_key.pkix_decode_cert(der, :otp)
    otp_tbs(tbs, :subject)
  end

  # A target whose CA is certainly answered from memory.
  defp remembered(port, cas) do
    {:ok, t} = VerifiedTarget.build("a", "127.0.0.1", port, cas)
    assert 0 == decodes(fn -> assert :ok = VerifiedTarget.check(t, "a") end)
    t
  end

  # The answer to both forms of the CA, which must be one.
  defp handshake(t) do
    decoded = VerifiedTarget.connect_opts(t)
    assert Enum.all?(decoded[:cacerts], &match?({:cert, _, _}, &1))
    as_der = handshake(t, VerifiedTarget.tls_opts(t))
    assert class(as_der) == class(handshake(t, decoded))
    as_der
  end

  # Without the text, which names the process state.
  defp class({:error, {:tls_alert, {alert, _}}}), do: alert
  defp class(:ok), do: :ok

  defp handshake(t, tls) do
    opts = [mode: :passive, protocols: [:http1], transport_opts: tls ++ [timeout: @io_ms]]

    case Mint.HTTP.connect(:https, t.host, t.port, opts) do
      {:ok, conn} ->
        {:ok, _} = Mint.HTTP.close(conn)
        :ok

      {:error, %Mint.TransportError{reason: reason}} ->
        {:error, reason}
    end
  end

  # Calls of the full certificate check while `fun` runs.
  defp decodes(fun) do
    1 = :erlang.trace_pattern(@ca_cert, true, [:call_count])

    try do
      fun.()
      {:call_count, n} = :erlang.trace_info(@ca_cert, :call_count)
      n
    after
      :erlang.trace_pattern(@ca_cert, false, [:call_count])
    end
  end

  # OTP's decoder exits, not raises, on some malformed extensions, and
  # `ca_cert?/1` lets that through: no answer, so not an accepted certificate.
  defp outcome(fun) do
    fun.()
  catch
    :exit, _ -> :exit
  end

  defp flip(bin, i) do
    <<head::binary-size(^i), x, tail::binary>> = bin
    <<head::binary, bxor(x, 1), tail::binary>>
  end

  defp sha256(b) when is_binary(b), do: Base.encode16(:crypto.hash(:sha256, b), case: :lower)
  defp sha256(_), do: ""

  # One connection at a time: accept, handshake, wait for the client to close.
  # It sends the leaf alone, so the client's own CA is the only root in play.
  defp serve(server) do
    {:ok, l} =
      :ssl.listen(0,
        ip: {127, 0, 0, 1},
        cert: server[:cert],
        key: server[:key],
        versions: [:"tlsv1.3"],
        active: false,
        mode: :binary,
        reuseaddr: true,
        log_level: :none
      )

    {:ok, {_, port}} = :ssl.sockname(l)
    pid = spawn(fn -> accept_loop(l) end)
    :ok = :ssl.controlling_process(l, pid)

    on_exit(fn ->
      Process.exit(pid, :kill)
      _ = :ssl.close(l)
    end)

    port
  end

  defp accept_loop(l) do
    with {:ok, t} <- :ssl.transport_accept(l) do
      with {:ok, s} <- :ssl.handshake(t, @io_ms) do
        _ = :ssl.recv(s, 0, @io_ms)
        :ssl.close(s)
      end

      accept_loop(l)
    end
  end
end
