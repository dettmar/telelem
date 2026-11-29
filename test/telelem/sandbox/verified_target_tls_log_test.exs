defmodule Telelem.Sandbox.VerifiedTargetTLSLogTest do
  # `VerifiedTarget.tls_opts/1` fixes OTP `ssl` `log_level: :none`. Over real
  # loopback TLS handshakes (in-memory test PKI, ephemeral port on 127.0.0.1,
  # no network), check that this level silences the client connection's
  # level-gated `ssl` reports and leaves the trust result unchanged:
  #
  #   * acceptance: a server chained to the target CA is accepted;
  #   * rejection: a target that trusts only an unrelated root rejects the
  #     same server with `unknown_ca`; no report is counted;
  #   * positive control: the same rejection with the level put back to the
  #     OTP default (`:notice`) gives the same error and counts at least one
  #     client report, so a zero count is not an artifact of the counter, the
  #     Logger configuration or the scenario.
  #
  # Counting only: the temporary handler increments `:counters` and keeps no
  # event content; the default handler drops the same reports for the duration
  # of the test (no capture, no replay). Both are removed on exit. The test
  # server runs with `log_level: :none`, so any counted report is the client's.
  # The module is synchronous (`async: false`): ExUnit runs it alone, after the
  # async modules, so no other test's `ssl` connections share the window.
  #
  # Scope: reports `ssl` routes through `ssl_logger` and gates on the
  # connection's `log_level`. It says nothing about other `ssl` logging, other
  # processes or telemetry.
  use ExUnit.Case, async: false

  alias Telelem.Sandbox.VerifiedTarget

  @handler :telelem_verified_target_tls_log_count
  @filter :telelem_verified_target_tls_log_drop
  @io_ms 5_000
  @san {:Extension, {2, 5, 29, 17}, false, [iPAddress: <<127, 0, 0, 1>>]}

  # Slot 1: every `ssl_logger` report. Slot 2: those with `role: :client`.
  @all 1
  @client 2

  defmodule Counter do
    @moduledoc false
    # `:logger` handler. Reads only `report_cb` and the report's `role`, adds
    # to a counter and returns; the event is not stored or forwarded.

    def log(%{meta: meta, msg: msg}, %{config: %{counter: c}}) do
      if Telelem.Sandbox.VerifiedTargetTLSLogTest.ssl_report?(meta) do
        :counters.add(c, 1, 1)

        case msg do
          {:report, %{role: :client}} -> :counters.add(c, 2, 1)
          _ -> :ok
        end
      end

      :ok
    end
  end

  @doc false
  def ssl_report?(%{report_cb: cb}), do: cb == (&:ssl_logger.format/1)
  def ssl_report?(_), do: false

  @doc false
  def drop_ssl_report(%{meta: meta}, _), do: if(ssl_report?(meta), do: :stop, else: :ignore)

  setup do
    opts = [digest: :sha256, key: {:namedCurve, :secp256r1}]

    %{server_config: server, client_config: client} =
      :public_key.pkix_test_data(%{
        server_chain: %{root: opts, peer: [{:extensions, [@san]} | opts]},
        client_chain: %{root: opts, peer: opts}
      })

    %{cert: wrong_root} =
      :public_key.pkix_test_root_cert(~c"telelem tls log test unrelated CA", opts)

    port = start_server(server)
    {:ok, good} = VerifiedTarget.build("a", "127.0.0.1", port, client[:cacerts])
    {:ok, wrong} = VerifiedTarget.build("a", "127.0.0.1", port, [wrong_root])
    %{good: good, wrong: wrong, counter: count_ssl_reports()}
  end

  test "tls_opts/1 fixes log_level :none and keeps verify_peer with the target CA only", ctx do
    opts = VerifiedTarget.tls_opts(ctx.good)
    assert opts[:log_level] == :none
    assert opts[:verify] == :verify_peer
    assert opts[:cacerts] == ctx.good.cacerts
  end

  test "a server chained to the target CA is accepted; no ssl report", ctx do
    assert {:ok, conn} = connect(ctx.good, VerifiedTarget.tls_opts(ctx.good))

    assert {:ok, [protocol: :"tlsv1.3"]} =
             conn |> Mint.HTTP.get_socket() |> :ssl.connection_information([:protocol])

    {:ok, _} = Mint.HTTP.close(conn)
    assert counts(ctx.counter) == {0, 0}
  end

  test "wrong root: same unknown_ca rejection; reports only without log_level :none", ctx do
    precondition_primary_level_allows_notice()
    silenced = VerifiedTarget.tls_opts(ctx.wrong)

    # The client logs its own alert in the connection process before it
    # replies to the caller, so the count is complete when connect returns.
    assert {:error, %Mint.TransportError{reason: {:tls_alert, {:unknown_ca, _}}}} =
             connect(ctx.wrong, silenced)

    assert counts(ctx.counter) == {0, 0}

    for control <- [
          Keyword.delete(silenced, :log_level),
          Keyword.put(silenced, :log_level, :notice)
        ] do
      before = counts(ctx.counter)

      assert {:error, %Mint.TransportError{reason: {:tls_alert, {:unknown_ca, _}}}} =
               connect(ctx.wrong, control)

      {all, client} = counts(ctx.counter)
      assert client - elem(before, 1) >= 1, "positive control counted no client ssl report"
      assert all - elem(before, 0) == client - elem(before, 1)
    end
  end

  # ── helpers ─────────────────────────────────────────────────────────────

  defp connect(%VerifiedTarget{} = t, tls_opts) do
    Mint.HTTP.connect(:https, t.host, t.port,
      mode: :passive,
      protocols: [:http1],
      transport_opts: tls_opts ++ [timeout: @io_ms]
    )
  end

  defp counts(c), do: {:counters.get(c, @all), :counters.get(c, @client)}

  # The positive control needs `:notice` events to pass the primary level.
  defp precondition_primary_level_allows_notice do
    %{level: primary} = :logger.get_primary_config()

    assert :logger.compare_levels(:notice, primary) in [:gt, :eq],
           "primary Logger level #{inspect(primary)} drops :notice; positive control impossible"
  end

  defp count_ssl_reports do
    c = :counters.new(2, [:atomics])
    assert {:error, {:not_found, @handler}} = :logger.get_handler_config(@handler)
    :ok = :logger.add_handler(@handler, Counter, %{level: :all, config: %{counter: c}})
    on_exit(fn -> :logger.remove_handler(@handler) end)

    case :logger.add_handler_filter(:default, @filter, {&__MODULE__.drop_ssl_report/2, nil}) do
      :ok -> on_exit(fn -> :logger.remove_handler_filter(:default, @filter) end)
      {:error, {:not_found, :default}} -> :ok
    end

    c
  end

  # One connection at a time: accept, handshake, wait for the client to
  # close, repeat. Server-side `ssl` logging off, so it adds no reports.
  defp start_server(server) do
    {:ok, l} =
      :ssl.listen(0,
        ip: {127, 0, 0, 1},
        cert: server[:cert],
        key: server[:key],
        cacerts: server[:cacerts],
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
      case :ssl.handshake(t, @io_ms) do
        {:ok, s} -> drain(s)
        {:error, _} -> :ok
      end

      accept_loop(l)
    end
  end

  defp drain(s) do
    case :ssl.recv(s, 0, @io_ms) do
      {:ok, _} -> drain(s)
      {:error, _} -> :ssl.close(s)
    end
  end
end
