defmodule Telelem.Wire.Limits do
  @moduledoc """
  The declared TEL-005 budget. Build it (and print it) **before** a run.

  Application bytes the gateway holds for one request:

    * **attempt retained**: Mint's undecoded HTTP buffer + the partial SSE frame
      + complete events not yet transferred + a held `[DONE]`. The reader arms
      the TLS socket for one more delivery (`active: :once`) only while
      retained < `high_water`. That is the only *preventive* control. An attempt
      that serves requests (gated) may ask for four at once while it retains so
      little that the bound below stays the same ("Bound per stream").
    * `hard_cap` and `max_event` are **abort thresholds checked after** a
      delivery has been appended to Mint's buffer and split into events. They
      are not a ceiling on memory: before the check the attempt already holds
      its previous retained bytes (< `high_water`) plus the delivery, plus
      transient copies made while parsing. The gateway does not control the
      size of one TLS delivery (it is measured as `max_delivery`; in practice it
      tracked the pinned `upstream_recbuf`). If retained exceeds `hard_cap`
      after a delivery, or an event or partial frame exceeds `max_event`, the
      attempt aborts. Evidence reports `peak_retained` at those same check
      points, not a process-memory maximum.
    * **in flight**: bytes accepted by the coordinator but not yet written
      downstream. Bounded by `window` (byte credit), for a gated attempt by
      `window + credit_portion/0`. The requester returns
      credit only after `Plug.Conn.chunk/2` returned `:ok`, the serving one in
      portions of at least `credit_portion/0` bytes. Several events can
      be in flight as one binary. While it is built and handed over, its events
      are still in *attempt retained* too: at most `Upstream.write_limit/0`
      bytes twice.

  ## Bound per stream

  With `R` = 2 * `upstream_recbuf` and `D` the size of a TLS delivery, a gated
  attempt and its requester hold at most

    * `high_water + D` upstream bytes, those in the attempt's mailbox included, as
      long as no `D` is larger than `R`. That is the same bound as with one delivery
      at a time. In general it is the larger of `high_water + D` and
      `high_water - 3 * R + 4 * D`.
    * `window + credit_portion/0` bytes accepted and not yet written. The extra
      bytes are needed: the requester may hold back up to
      `credit_portion() - 1` bytes of credit, and an event of `max_event` = `window`
      bytes must still fit when everything else has been written.

  With the defaults: 131,072 + `D`, and 69,632. `D` is not under the gateway's
  control (above). The copy made for one write comes on top, as before.

  These two are not all that a stream holds. OTP `ssl` reads ahead of the attempt (next
  section), and that is on top. So are kernel socket buffers, and memory that the
  stream's processes have finished with and not yet collected: a process that waits
  does not collect by itself, so the attempt asks for it (`Telelem.Wire.Upstream`,
  "Collecting"). None of the three has a bound here.

  ## Read ahead by TLS

  The attempt's `active: n` limits what `ssl` hands over, not what it reads. `ssl` takes
  data from the network in rounds of a fixed number of reads, and looks only between two
  rounds whether anyone wants more. So once the attempt has stopped asking, as it does for
  a client that has stopped reading, the upstream's TLS process normally still takes the
  rest of its round and keeps it decrypted. A round is `tls_reads/0` reads, 16, for every
  TLS connection of the VM (`Telelem.Wire.Upstream.limit_read_ahead/0`); OTP's own number
  is 100.

  **There is no bound in bytes, only an estimate: 256 to 512 KiB for each stream,** 16
  reads of 16 KiB or of `R`. With 100 reads the same sums are 1.6 and 3.1 MiB, and
  1.16 MiB were measured. Two things can make it more:

    * `ssl` starts another round if it has nothing to hand over yet, for example only
      part of a TLS record;
    * the receive buffer is not a hard limit for one read. The largest we saw was 24 KiB.

  How much a stopped stream really holds also depends on where in its round it stopped.
  Leave room above the estimate when memory is reserved for a stream.

  ## Full collection

  By default a process collects only its young data most of the time, up to 65,535 times in a
  row, and keeps what became old, garbage or not. A stream's data passes through quickly, and
  each process that it passes through keeps some. So four processes of each stream collect
  everything every time (`full_sweep/0`): the attempt, the TLS process that reads from the
  upstream, the client connection's own process, and the TLS process that writes to the
  client. What lives in them is small, so it costs little: 4 to 10 % more CPU for each token
  when measured, for about a third less memory.

  Not the others. The rest of a stream's processes handle little data, and gained nothing.
  The processes that live as long as the gateway, such as the receipts store, have large
  heaps, which each collection would have to go through. That is why it is no setting of
  the whole VM.

  ## Early collection

  A stream's data lies outside the heaps of its processes. For such data each process has a
  limit, its binary virtual heap: when it has met more than that, Erlang collects. The limit
  starts at a minimum, `min_bin_vheap_size`. Erlang's own is about 360 KiB: much more than a
  stream needs at a time, and most of it finished with. With `early_sweep/0` the minimum is
  32 KiB. That is a setting, and no promise that a process collects at 32 KiB or never holds
  more: Erlang rounds the number, and raises the limit of a process that really holds more.

  It is a setting of the whole VM (`Telelem.Wire.Upstream.collect_early/0`), because the
  pinned OTP takes `min_bin_vheap_size` as an option of a process and ignores it. Every
  process that starts later gets it, and no other. So the gateway sets it once its own
  components have started: the receipts store and others that can have large heaps keep
  Erlang's own number. It is not only for streams: what starts later and lives as long as
  the gateway gets it too. That is the listener with the processes around it (the owner of
  its socket, the holder of its certificate, the fence), and a component that is restarted.

  `overflow: :abort` is the only action: the upstream is closed and the
  downstream ends `failed` (before commit) or `incomplete` (after commit).
  Nothing is dropped silently and the stream never resumes.

  ## Times of a gated attempt

    * `send_timeout_ms`: until the kernel has taken the whole request, on every
      route (`Telelem.Wire.Upstream`, "Sending the request").
    * `response_timeout_ms`: without any byte from the upstream, on a route that is
      not long (`Telelem.Route.Revision.long?/1`).
    * `first_output_ms`: on a long route instead, from the start of sending to the
      first output.
    * `silence_ms`: on a long route, from one output to the next.

  Only output counts for the last two (the same module, "Long routes").

  ## Socket buffers

  Kernel socket buffers are separate and not counted here; `upstream_recbuf`
  and `downstream_sndbuf` only pin the gateway's side of them (Linux doubles
  the value it is given). The first is set on each upstream connection, the second on
  the listen socket (`Telelem.Serve.Listener.tls_options/0`), from which accepted
  connections inherit it. The client's receive buffer and the upstream's send
  buffer are outside the gateway's control.

  `upstream_read_buffer` bounds nothing while a stream runs. It is the inet driver's own
  `buffer`, the most that one read can return, and it holds only until the connection is
  up: Mint then raises `buffer` to the largest of itself, the socket's receive buffer and
  its send buffer, which the kernel often makes megabytes. What keeps a read small in
  practice is `upstream_recbuf`, which is no hard limit either.
  """

  @enforce_keys []
  defstruct window: 65_536,
            max_event: 65_536,
            high_water: 131_072,
            hard_cap: 262_144,
            overflow: :abort,
            cleanup_timeout_ms: 500,
            cleanup_deadline_ms: 1_000,
            connect_timeout_ms: 2_000,
            register_timeout_ms: 2_000,
            response_timeout_ms: 30_000,
            send_timeout_ms: 30_000,
            first_output_ms: 600_000,
            silence_ms: 300_000,
            max_request_body: 1_048_576,
            upstream_recbuf: 16_384,
            upstream_read_buffer: 16_384,
            downstream_sndbuf: 65_536

  @type t :: %__MODULE__{}

  @doc """
  The requester returns credit once it owes at least this many bytes. A gated
  attempt starts with this much credit more than `window`.
  """
  def credit_portion, do: 4_096

  @doc """
  After how many network reads OTP `ssl` looks whether anyone wants more ("Read ahead by
  TLS"). Not a field: it holds for the whole VM and not for one request. Fewer saved no
  more memory when measured, and every round has a cost of its own for the TLS process.
  """
  def tls_reads, do: 16

  @doc """
  The spawn options of the processes for which "Full collection" pays. Not a field: they are
  the same for every request.
  """
  def full_sweep, do: [fullsweep_after: 0]

  @doc """
  The minimum for "Early collection", in words of 8 bytes: 32 KiB. Not a field: it is set
  for the whole VM.
  """
  def early_sweep, do: 4_096

  @doc "Validates the relations between limits. Raises on an inconsistent budget."
  @spec new(keyword()) :: t()
  def new(opts \\ []) do
    l = struct!(__MODULE__, opts)

    checks = [
      {l.overflow == :abort, "overflow must be :abort"},
      {l.max_event <= l.window, "max_event must fit in window (an event is transferred whole)"},
      {l.max_event < l.high_water,
       "max_event must be below high_water (else a split event deadlocks)"},
      {l.high_water < l.hard_cap, "high_water must be below hard_cap"},
      {l.cleanup_timeout_ms < l.cleanup_deadline_ms,
       "cleanup_timeout_ms (forced kill) must be below the declared cleanup_deadline_ms"}
    ]

    for {false, msg} <- checks, do: raise(ArgumentError, msg)
    l
  end

  @doc "Plain map for evidence files."
  def to_map(%__MODULE__{} = l), do: Map.from_struct(l)
end
