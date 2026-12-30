defmodule Telelem.Serve.ListenerSpec do
  @moduledoc """
  Secret-free Bandit listener *policy* options for the M2a serving
  listener, checked against the pinned `bandit` 1.14.1 and `thousand_island`
  1.6.0 option names.

  `options/1` returns one keyword list. Its only input is the number of client
  connections (`Telelem.Serve.Sizing`); everything else is constant, with no
  override, merge or environment path. It is deliberately **not runnable**: it
  has no `:plug`, port, bind address (`:ip`, `:inet`, `:inet6`), TLS material
  or paths (`:certfile`, `:keyfile`, `:otp_app`, `:cipher_suite`,
  `transport_options`), handler or supervisor options, and it is not a child
  spec. `Bandit.start_link/1` raises on it for the missing plug before anything
  is bound. Whoever later owns listener startup adds those parts; this module
  only fixes the policy they must not change.

  ## Policy and its accurate limits (pinned versions)

    * `scheme: :https`, HTTP/1 only. `http_2_options: [enabled: false]`
      makes Bandit advertise only `"http/1.1"` by ALPN and never switch a
      connection to HTTP/2, with or without ALPN. TLS settings are not set
      here. These options do **not** reject HTTP/1.0: the pinned Bandit
      HTTP/1 handler parses and serves both `HTTP/1.1` and `HTTP/1.0`
      request lines (it rejects other version text itself). An HTTP/1.0
      request reaches the plug, and it is `Telelem.Serve.HTTP` that
      answers any protocol other than `:"HTTP/1.1"` with 505
      `version_not_supported`.
    * At most 1,000 requests per connection, one after the other:
      `http_1_options: [max_requests: 1_000]`. Bandit announces the close in
      the last response. Whether a connection is kept at all after a response
      is `Telelem.Serve.HTTP`'s decision ("Connection reuse" there).
    * At most that many connections: `thousand_island_options: [num_acceptors: 4,
      num_connections: a quarter of them]`. The second is a limit **per
      acceptor**. An acceptor that is full holds the next client that it accepts,
      before the TLS handshake, until it has room, also while another acceptor
      has room. It looks again every second. Other clients wait in the listen
      backlog. `Telelem.Serve.Sizing` chooses the number so that these and the
      upstream connections fit into the open files. It is not a defense against
      hostile clients.
    * An acceptor never refuses the client that it holds:
      `max_connections_retry_count: 1_000_000_000`, in effect no end. With the
      default, 5, it would close that socket with `:ssl.close/1`, and with the
      pinned OTP `ssl` a close before the handshake leaves the socket and its
      processes open for as long as the acceptor lives, also after the client
      has gone. Each refused client would then cost one open file for good.
    * 15 s for an idle connection: `thousand_island_options: [read_timeout:
      15_000]`. A connection without a next request is then closed, with no
      response. The time that a request takes does not count. The same value
      bounds each receive of a request's head: one that stalls gets Bandit's
      own empty 408 and a close. The body read has its own bound.
    * WebSocket upgrades disabled (`websocket_options: [enabled: false]`),
      with WebSocket compression and protocol-error logging also off.
    * No response compression: `compress: false`, `compress_chunked: false`.
    * Log options off: `startup_log: false`; `log_exceptions_with_status_codes:
      []` (no plug exception is logged by status); `log_protocol_errors:
      false` and `log_client_closures: false`; `log_unknown_messages: false`.
    * Also `silent_terminate_on_error: true` in `thousand_island_options`. In
      Thousand Island 1.6.0 this is read in one place: when a handler
      callback returns `{:error, reason, state}` with a `reason` other than
      `:timeout`, the connection stops with `{:shutdown,
      {:silent_termination, reason}}` instead of with `reason`. A
      `{:error, :timeout, state}` return is handled separately and stops
      with `{:shutdown, :read_timeout}` whatever this option is. On the
      HTTP/1 path this policy serves, the pinned Bandit HTTP/1 handler
      turns an `{:error, _}` result from `Bandit.Pipeline` into `{:close,
      state}`, so that connection ends as `{:shutdown, :local_closed}` and
      this option does not apply to it. The option does not change
      exceptions raised from a handler callback (Thousand Island re-raises
      them) or a `:tcp_error`/`:ssl_error` message (the connection stops
      with that reason).
    * Each connection's process collects in full each time: `genserver_options:
      [spawn_opt: [fullsweep_after: 0]]` in `thousand_island_options`
      (`Telelem.Wire.Limits`, "Full collection").

  These options do not make the listener silent. The pinned Bandit still has
  log calls no option disables (for example the HTTP/1 request-trailer
  warning, the date-cache warning, the clear-channel TLS warning and the
  `:eaddrinuse` startup error), OTP `ssl` and the runtime log through
  `:logger`, and telemetry events are always executed. Use
  `Telelem.Serve.Diagnostics` to refuse while Logger or telemetry could
  observe them; that check is a snapshot, not a mute.
  """

  @groups Telelem.Serve.Sizing.groups()

  @options [
    scheme: :https,
    startup_log: false,
    http_options: [
      compress: false,
      compress_chunked: false,
      log_exceptions_with_status_codes: [],
      log_protocol_errors: false,
      log_client_closures: false
    ],
    http_1_options: [
      enabled: true,
      max_requests: 1_000,
      log_unknown_messages: false
    ],
    http_2_options: [enabled: false],
    websocket_options: [
      enabled: false,
      compress: false,
      log_protocol_errors: false
    ],
    thousand_island_options: [
      num_acceptors: @groups,
      num_connections: 0,
      max_connections_retry_count: 1_000_000_000,
      read_timeout: 15_000,
      silent_terminate_on_error: true,
      genserver_options: [spawn_opt: Telelem.Wire.Limits.full_sweep()]
    ]
  ]

  @typedoc "The policy keyword list; see the module documentation."
  @type t :: keyword()

  @doc """
  The listener policy options for at most this many client connections, a
  multiple of the number of acceptors. Contains only atoms, booleans, integers and
  empty lists (no binaries, PIDs, references or functions).
  """
  @spec options(pos_integer()) :: t()
  def options(connections)
      when is_integer(connections) and connections > 0 and rem(connections, @groups) == 0 do
    path = [:thousand_island_options, :num_connections]
    put_in(@options, path, div(connections, @groups))
  end
end
