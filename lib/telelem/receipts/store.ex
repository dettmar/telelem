defmodule Telelem.Receipts.Store do
  @moduledoc """
  Standalone, bounded, payload-free evidence store (M2a contract §2).

  The ordinary composition starts one. A coordinator gets the shared handle with
  `producer/1` and opens one `Telelem.Receipts.Writer` per request; each
  accepted record is published by **one** atomic `:ets.insert_new/2` into a
  fixed-key pending table owned by this process (see
  `Telelem.Receipts.Producer`). There is no event mailbox: the store empties
  pending slots with `:ets.take/2` on a periodic sweep (`sweep_ms`) and before
  every `lookup/3` and `stats/1`, so a read sees every record whose
  publication completed before the read was issued.

  After a sweep that finds nothing pending the store sleeps until the next
  record's producer sends it `:wake`. That message has no evidence in it
  (`Telelem.Receipts.Producer`, "Waking a sleeping store"). Asleep, it still
  sweeps once a second (or every `sweep_ms`, if that is longer), for records
  whose producer died before its `:wake`.

  ## Limits (options and their defaults)

    * `max_pending: 256` – pending slots (hard bound on unswept records)
    * `max_retained: 1024` – retained records; the request that finished first
      loses its records first ("Retention" below). Eviction is counted
      (`evicted`) and recorded only on the receipt's own entry: a partly
      evicted receipt reports `:evicted` (plus the resulting sequence gaps), a
      fully evicted one is not found. It never sets a shared loss slot, so
      routine retention cannot make other receipts incomplete. If the same live
      writer publishes again after its receipt was fully evicted, the new entry
      starts above sequence one and reads `:missing_sequence`/`:no_ingress`.
      Request-ID reuse by another writer after full eviction is forbidden by
      the contract and is not detected (the earlier owner is forgotten with the
      entry).
    * `max_event_bytes: 512` – canonical encoding per event
    * `loss_slots: 1024` – fixed number of per-receipt loss flags
    * `sweep_ms: 10` – pending sweep interval while the store is awake

  The defaults are small. Serving accepts a store with larger limits, up to
  the contract ceilings (`Telelem.Receipts.Producer.within_ceilings?/1`).

  These bound event storage, not VM or process memory. Retained records and
  the per-request indexes are in private ETS tables of this process, so its
  garbage collections do not copy them; the rows of a sweep and the receipt
  built for a reply are ordinary heap data.

  The required option `mode: :sandbox | :serving` is the store's binding
  mode; readers must have the same mode.

  ## Retention

  Above `max_retained`, records of finished requests go first: the request
  that finished first, its oldest record first. So a stream may stay open while
  any number of others come and go, and its receipt starts to age only when it
  ends, not when it began.

  A request is finished once its terminal is retained, or once its writer's
  process is dead: a coordinator that is killed, or whose terminal was dropped,
  leaves no terminal. Every sweep that takes records looks for dead writers. A
  death has no stamp of its own, so such a request is placed at the earliest
  moment it can have ended: after its own last record and after everything
  retained when it was last seen alive. It therefore always goes before a
  request that finished after the death; it may also go before one that
  finished shortly earlier, within the same sweep. Request ids never decide.
  This is only about eviction; the receipt still reads `:no_terminal`.

  If every retained record belongs to an open request, the oldest record goes.
  The limit therefore holds whatever the writers do. Serving does not get there
  at the contract ceilings: open requests are bounded by its connections.

  ## Reads

  `lookup/3` takes an **already authenticated** principal (§3 shape:
  `tenant_id`, `subject_id`, `mode`, `permissions`); authentication itself
  happens outside the store, which only checks the shape it is handed. It
  requires valid ids, `mode` equal to the store mode, and `:receipt_read` in
  `permissions` (a `MapSet` or list); otherwise
  `{:error, {:denied, :unauthenticated | :mode_mismatch | :missing_permission}}`,
  decided before any data is touched. Only the exact
  `{principal.tenant_id, request_id}` key is read: another tenant's request
  and a request with no retained evidence both return `{:error, :not_found}`,
  which is never evidence of success. Completeness rules are in
  `Telelem.Receipts.Receipt`.

  ## Not durable

  Pending and retained evidence live in ETS tables that this process owns,
  without an heir, and are lost when it exits. After that, writers get
  `{:dropped, :store_down}` and the loss counters in the shared `:atomics`
  array remain readable through `Producer.stats/1`. A restarted store is a new
  store with new handles and no memory of earlier receipts.

  ## Binding descriptor

  At start the store also creates a second, unnamed, `:protected` ETS table
  with no heir, owned by this process like the pending table, and writes
  one row into it once: `{:binding, producer, mode, limits}`, with the exact
  handle `producer/1` returns, the actual mode and the actual configured
  `max_pending`, `max_retained`, `max_event_bytes` and `loss_slots`. Only
  this process can write it; it disappears when this process exits.
  `Telelem.Receipts.Producer.binding/2` reads it without messaging the store.

  The pending table is `:public` so writers can insert without a message;
  code holding the handle is trusted in-VM code. The store still re-validates
  every row it takes and discards (and counts as `rejected`) malformed ones.

  The store does not log. `format_status/1` is a total allowlist that keeps
  OTP's status keys: `state` becomes `%{mode, retained, receipts}`,
  `message` its kind (`{:call, :lookup}`, `:sweep`, ...), `reason` a fixed
  category and each `log` entry its sys tag; unknown keys and values become
  fixed atoms. It does not cover `:sys.get_state/1`, the raw sys debug state
  and process dictionary in `:sys.get_status/1`'s outer list, the error
  report's stacktrace and client info, or proc_lib/supervisor reports and
  exit reasons.
  """
  use GenServer

  alias Telelem.Receipts.{Event, Producer, Receipt}

  @defaults [
    max_pending: 256,
    max_retained: 1024,
    max_event_bytes: 512,
    loss_slots: 1024,
    sweep_ms: 10
  ]
  @modes [:sandbox, :serving]
  # Between the sweeps of a sleeping store, unless `sweep_ms` is longer.
  @asleep_ms 1_000

  # -- API -------------------------------------------------------------------

  def start_link(opts \\ []) do
    {gen_opts, opts} = Keyword.split(opts, [:name])
    GenServer.start_link(__MODULE__, opts, gen_opts)
  end

  @doc "Shared publication handle; pass it to `Telelem.Receipts.Writer.open/3`."
  @spec producer(GenServer.server()) :: Producer.t()
  def producer(store), do: GenServer.call(store, :producer)

  @type denied :: {:denied, :unauthenticated | :mode_mismatch | :missing_permission}

  @spec lookup(GenServer.server(), term(), term()) ::
          {:ok, Receipt.t()} | {:error, :not_found | denied()}
  def lookup(store, principal, request_id),
    do: GenServer.call(store, {:lookup, principal, request_id})

  @doc "Loss counters plus pending/retained counts and limits."
  @spec stats(GenServer.server()) :: map()
  def stats(store), do: GenServer.call(store, :stats)

  # -- Server ----------------------------------------------------------------

  @impl true
  def init(opts) do
    {mode, opts} = Keyword.pop(opts, :mode)

    unless mode in @modes,
      do: raise(ArgumentError, "receipts store requires mode: :sandbox | :serving")

    opts = Keyword.merge(@defaults, opts)

    for {k, v} <- opts do
      unless k in Keyword.keys(@defaults) and is_integer(v) and v > 0,
        do: raise(ArgumentError, "invalid receipts store option #{inspect(k)}")
    end

    # One set of effective values (the first occurrence of each key, as
    # `Keyword.get/2` reads it) feeds the handle, the descriptor and the
    # state alike, so a duplicate option can never make them disagree.
    opts = for {k, _} <- @defaults, do: {k, Keyword.fetch!(opts, k)}

    table = :ets.new(__MODULE__, [:set, :public, write_concurrency: true])
    # Binding descriptor (see Producer.binding/2): unnamed, protected (only
    # this process writes it), no heir (it dies with this process), same
    # owner as the pending table. Written once, here, never changed.
    descriptor = :ets.new(__MODULE__.Binding, [:set, :protected, {:heir, :none}])

    producer = %Producer{
      table: table,
      descriptor: descriptor,
      ref: :atomics.new(Producer.counters_size(opts[:loss_slots]), signed: true),
      max_pending: opts[:max_pending],
      max_event_bytes: opts[:max_event_bytes],
      loss_slots: opts[:loss_slots]
    }

    limits = Map.new(Keyword.delete(opts, :sweep_ms))
    true = :ets.insert_new(descriptor, {:binding, producer, mode, limits})

    {:ok,
     %{
       timer: schedule(opts[:sweep_ms]),
       mode: mode,
       producer: producer,
       sweep_ms: opts[:sweep_ms],
       max_retained: opts[:max_retained],
       retained: 0,
       # Private tables, not heap data: garbage collection would copy up to 32,768 records.
       # {{stamp, key}, {seq, dropped_before, event}}, oldest published first
       records: :ets.new(__MODULE__.Records, [:ordered_set, :private]),
       # {key, stamps of its retained records, owner, writer_conflict?, evicted?}
       by_key: :ets.new(__MODULE__.ByKey, [:set, :private]),
       # Each key in `by_key` is in exactly one of these two (see "Retention").
       # {key, owner}
       open: :ets.new(__MODULE__.Open, [:set, :private]),
       # {{stamp, tie, key}}, first finished first: a terminal's own stamp and 0, or see
       # finish_dead/2
       finished: :ets.new(__MODULE__.Finished, [:ordered_set, :private])
     }}
  end

  @impl true
  def handle_call(:producer, _from, s), do: {:reply, s.producer, s}

  def handle_call(:stats, _from, s) do
    s = sweep(s)
    p = s.producer

    stats =
      p
      |> Producer.stats()
      |> Map.merge(%{
        pending: :ets.info(p.table, :size),
        retained: s.retained,
        receipts: :ets.info(s.by_key, :size),
        limits: %{
          max_pending: p.max_pending,
          max_retained: s.max_retained,
          max_event_bytes: p.max_event_bytes,
          loss_slots: p.loss_slots
        }
      })

    {:reply, stats, s}
  end

  def handle_call({:lookup, principal, request_id}, _from, s) do
    case authorize(principal, s.mode) do
      {:ok, tenant} ->
        s = sweep(s)
        {:reply, read(s, {tenant, request_id}), s}

      denied ->
        {:reply, {:error, denied}, s}
    end
  end

  @impl true
  # Each `:sweep` starts the next timer, so there is always one timer or one waiting `:sweep`.
  def handle_info(:sweep, %{producer: p} = s) do
    if :ets.info(p.table, :size) == 0 and Producer.sleep(p) do
      {:noreply, %{s | timer: schedule(max(s.sweep_ms, @asleep_ms))}}
    else
      Producer.awaken(p)
      {:noreply, sweep(%{s | timer: schedule(s.sweep_ms)})}
    end
  end

  def handle_info(:wake, s), do: {:noreply, wake(s)}

  def handle_info(_msg, s), do: {:noreply, s}

  @reason_atoms [
    :normal,
    :shutdown,
    :kill,
    :killed,
    :noproc,
    :noconnection,
    :timeout,
    :function_clause,
    :undef,
    :badarg,
    :badarith,
    :system_limit
  ]
  @reason_tags [
    :shutdown,
    :timeout,
    :noproc,
    :badmatch,
    :case_clause,
    :try_clause,
    :with_clause,
    :badkey,
    :badmap,
    :bad_return_value,
    :nocatch
  ]
  @log_tags [:in, :out, :noreply, :continue, :code_change, :postpone, :consume, :enter]

  @impl true
  # Total allowlist projection with exactly the keys OTP passed (gen merges
  # the result over the raw map, so an omitted key would stay raw, and an
  # extra key or a crash leaves message/reason/log raw). Unknown keys and
  # values become fixed atoms; only the mode, counts and kinds are kept.
  def format_status(status) when is_map(status) do
    Map.new(status, fn {k, v} -> {k, status_view(k, v)} end)
  catch
    _, _ -> Map.new(status, fn {k, _} -> {k, if(k == :log, do: [], else: :redacted)} end)
  end

  def format_status(_status), do: %{}

  defp status_view(:state, %{retained: n, by_key: m} = s)
       when is_integer(n) and n >= 0 and is_reference(m) do
    case :ets.info(m, :size) do
      :undefined ->
        :redacted

      receipts ->
        %{
          mode: if(Map.get(s, :mode) in @modes, do: s.mode, else: :other),
          retained: n,
          receipts: receipts
        }
    end
  end

  defp status_view(:state, _), do: :redacted
  defp status_view(:message, m), do: message_view(m)
  defp status_view(:reason, r), do: reason_view(r)
  defp status_view(:log, l), do: log_view(l)
  defp status_view(_key, _v), do: :redacted

  defp message_view({:"$gen_call", _from, req}) when req in [:producer, :stats],
    do: {:call, req}

  defp message_view({:"$gen_call", _from, {:lookup, _, _}}), do: {:call, :lookup}
  defp message_view({:"$gen_call", _from, _}), do: {:call, :other}
  defp message_view({:"$gen_cast", _}), do: {:cast, :other}
  defp message_view({:system, _from, _req}), do: :system
  defp message_view({:EXIT, _, _}), do: :exit
  defp message_view(m) when m in [:sweep, :wake], do: m
  defp message_view(_), do: :other

  defp reason_view(r) when r in @reason_atoms, do: r
  defp reason_view(%{__exception__: true}), do: :exception
  defp reason_view({tag, _}) when tag in @reason_tags, do: {tag, :redacted}
  defp reason_view(_), do: :other

  defp log_view(log) when is_list(log), do: Enum.map(log, &log_event/1)
  defp log_view(_), do: []

  defp log_event(e) when is_tuple(e) and tuple_size(e) > 0 and elem(e, 0) in @log_tags,
    do: {elem(e, 0), :redacted}

  defp log_event(_), do: :redacted

  # -- Internals -------------------------------------------------------------

  defp schedule(ms), do: Process.send_after(self(), :sweep, ms)

  # Back to the short interval, if the store slept; a later `:wake` for the same sleep is
  # ignored.
  defp wake(%{producer: p} = s) do
    if Producer.asleep?(p) do
      Producer.awaken(p)

      # `false`: the slow timer has just fired, and its `:sweep` is waiting.
      if Process.cancel_timer(s.timer),
        do: %{s | timer: schedule(s.sweep_ms)},
        else: s
    else
      s
    end
  end

  defp authorize(
         %{tenant_id: tenant, subject_id: subject, mode: mode, permissions: perms},
         store_mode
       ) do
    cond do
      not (Event.valid_id?(tenant) and Event.valid_id?(subject) and mode in @modes) ->
        {:denied, :unauthenticated}

      mode != store_mode ->
        {:denied, :mode_mismatch}

      not permitted?(perms) ->
        {:denied, :missing_permission}

      true ->
        {:ok, tenant}
    end
  end

  defp authorize(_, _), do: {:denied, :unauthenticated}

  defp permitted?(%MapSet{} = perms), do: MapSet.member?(perms, :receipt_read)
  defp permitted?(perms) when is_list(perms), do: :receipt_read in perms
  defp permitted?(_), do: false

  # Take every occupied slot, then ingest in publication-stamp order (slot
  # order is meaningless). Reads order by sequence, not by this order.
  defp sweep(%{producer: p} = s) do
    if :ets.info(p.table, :size) == 0 do
      s
    else
      # A read can get here before the producers' `:wake`. Slots are freed only awake, which
      # bounds those messages.
      s = wake(s)
      before = newest(s)

      1..p.max_pending
      |> Enum.flat_map(&:ets.take(p.table, &1))
      |> Enum.sort_by(&elem(&1, 1))
      |> Enum.reduce(s, &ingest(&2, &1))
      |> finish_dead(before)
      |> evict()
    end
  end

  defp ingest(s, {_slot, stamp, {_, _} = key, owner, seq, dropped, event} = _row)
       when is_integer(stamp) and is_pid(owner) and is_integer(seq) and seq > 0 and
              is_integer(dropped) and dropped >= 0 do
    case Event.new(event) do
      {:ok, %Event{tenant_id: t, request_id: r} = e} when {t, r} == key ->
        if :ets.member(s.records, {stamp, key}),
          do: discard(s, key),
          else: retain(s, stamp, key, owner, {seq, dropped, e})

      _ ->
        discard(s, key)
    end
  end

  # Only reachable by writing to the public table without a Writer.
  defp ingest(s, row), do: discard(s, if(tuple_size(row) >= 3, do: elem(row, 2)))

  defp discard(%{producer: p} = s, key) do
    Producer.count(p, :rejected)

    case key do
      {t, r} -> if Event.valid_id?(t) and Event.valid_id?(r), do: Producer.mark_lost(p, key)
      _ -> :ok
    end

    s
  end

  defp retain(s, stamp, key, owner, {_seq, _dropped, event} = record) do
    entry =
      case :ets.lookup(s.by_key, key) do
        [{_, stamps, first, conflict?, evicted?}] ->
          {key, [stamp | stamps], first, conflict? or first != owner, evicted?}

        [] ->
          true = :ets.insert(s.open, {key, owner})
          {key, [stamp], owner, false, false}
      end

    true = :ets.insert(s.by_key, entry)
    true = :ets.insert(s.records, {{stamp, key}, record})
    if event.kind == :terminal, do: finish(s, key, stamp, 0)
    %{s | retained: s.retained + 1}
  end

  # Only the first finish counts, so a later record does not make a receipt younger.
  defp finish(s, key, stamp, tie) do
    if :ets.take(s.open, key) != [], do: :ets.insert(s.finished, {{stamp, tie, key}})
  end

  defp newest(s) do
    case :ets.last(s.records) do
      {stamp, _key} -> stamp
      :"$end_of_table" -> 0
    end
  end

  # Without this, requests that ended without a terminal would never leave. `before` is the
  # newest stamp of the previous sweep, which still saw these writers alive, unless their
  # first record is in this one. So whatever finished after the death has a higher stamp
  # than both `before` and `last`. Stamps are unique, so `last` also settles every tie.
  defp finish_dead(s, before) do
    for {key, owner} <- :ets.tab2list(s.open), not alive?(owner) do
      last = Enum.max(:ets.lookup_element(s.by_key, key, 2))
      finish(s, key, max(before, last), last)
    end

    s
  end

  # A pid of another node can only come from a row written without a Writer.
  defp alive?(pid), do: node(pid) == node() and Process.alive?(pid)

  defp evict(%{retained: n, max_retained: max} = s) when n <= max, do: s

  defp evict(%{producer: p} = s) do
    {index, row, key} =
      case :ets.first(s.finished) do
        {_, _, key} = first ->
          {s.finished, first, key}

        # Every retained record belongs to an open request.
        :"$end_of_table" ->
          {_, key} = :ets.first(s.records)
          {s.open, key, key}
      end

    [{_, stamps, owner, conflict?, _}] = :ets.lookup(s.by_key, key)
    stamp = Enum.min(stamps)
    true = :ets.delete(s.records, {stamp, key})

    # Counted, but no shared loss slot (see moduledoc): entry-local only.
    Producer.count(p, :evicted)

    case List.delete(stamps, stamp) do
      [] ->
        true = :ets.delete(s.by_key, key)
        true = :ets.delete(index, row)

      left ->
        true = :ets.insert(s.by_key, {key, left, owner, conflict?, true})
    end

    evict(%{s | retained: s.retained - 1})
  end

  defp read(s, key) do
    case :ets.lookup(s.by_key, key) do
      [{_, stamps, _owner, conflict?, evicted?}] ->
        ctx = %{
          lost?: Producer.lost?(s.producer, key),
          evicted?: evicted?,
          writer_conflict?: conflict?
        }

        # Publication-stamp order first, so equal sequence numbers keep a
        # deterministic order; `derive/3` then orders by sequence.
        records = for i <- Enum.sort(stamps), do: :ets.lookup_element(s.records, {i, key}, 2)
        {:ok, Receipt.derive(key, records, ctx)}

      [] ->
        {:error, :not_found}
    end
  end
end
