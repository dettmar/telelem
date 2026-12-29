defmodule Telelem.Admission.Ledger do
  @moduledoc """
  Pure, single-owner grant ledger for one local admission authority (TEL-006, M1).

  This module holds no processes and performs no I/O. `Telelem.Admission.Authority`
  is its only production caller and applies exactly one ledger transition per
  message, so every transition is atomic with respect to the instance.

  ## Grant states

      reserve           authorize          settle
      ───────▶ reserved ─────────▶ dispatched ──────▶ settled
                 │                   │                  ▲
         cancel/ │           cancel/ │                  │ settle (late usage)
      expire/    │        owner down │                  │ or reconcile
      owner down ▼                   ▼                  │
              released           unresolved ────────────┘

  * `:reserved` — holds a slot and refundable units. Never dispatched, so it
    can be refunded.
  * `:dispatched` — holds a slot; its units are *encumbered*, because the
    upstream may already bill for this work.
  * `:unresolved` — no slot (no live worker), but its units stay encumbered.
    Losing the worker, or a client cancel after dispatch, never refunds the
    spend that might be billed.
  * `:released` / `:settled` — terminal states.

  ## Observations

  * **occupancy** (`active`): grants that are `:reserved` or `:dispatched`
  * **unresolved exposure** (`encumbered_units`): units of grants that are
    `:dispatched` or `:unresolved`
  * `available_units = limit - reserved - encumbered - spent`. If a
    settlement reports more than the reservation, this goes negative
    (truthful overspend). With `units: :infinity` it is `:infinity`: units are
    still counted, and never refuse a reservation. The gateway runs this way.

  ## Identity and fencing

  Grant ids are opaque `{instance_id, incarnation, seq}` tokens.

    * `instance_id` is a boot-unique nonce (128 random bits from `:crypto`),
      minted each time an instance supervisor starts, including a restart by
      its parent. Two instances in one VM, or one instance in two OS sessions,
      never share it on purpose. Any token whose `instance_id` differs is
      rejected with `:foreign_instance`, whatever the call: a token from a
      previous life of the instance, or from another instance, cannot act here.
    * `incarnation` is the authority epoch inside one instance life. A token
      call (authorize, cancel, settle, expire) is rejected with
      `:stale_incarnation` unless the token is from the current incarnation.
      `owner_down/2` and `reconcile/3` accept any incarnation of this
      instance. `seq` survives `next_incarnation/1`, so no id is reused.

  `next_incarnation/1` fences the previous incarnation:

    * every `:reserved` grant is **retired** (`:released`, slot and units
      refunded). It was never authorized, so nothing can be billed, and its
      stale token could never authorize, cancel or expire it again
    * every `:dispatched` grant is **held**. It keeps its slot and its
      encumbrance until the authority sees its owner's monitored death
      (→ `:unresolved`), and then until a `reconcile/3`

  Retrying `reserve/4` for an op whose grant was fenced returns
  `{:error, :stale_incarnation}`, never `:duplicate`. `:duplicate` means the
  returned token is a live, usable grant in the current incarnation.

  ## Finished grants and `keep_closed`

  A grant that holds no slot any more (`:released`, `:unresolved` or
  `:settled`) is *finished*. By default (`keep_closed: :infinity`) every one is
  kept, so the ledger grows with each grant. With `keep_closed: n` (at least 1)
  it keeps the `n` grants that finished last; an older one is removed and only
  counted in `folded`, so the ledger holds at most `slots + n` grants. A grant
  that is settled after it finished keeps its place in that order.

  Removing a grant forgets which operation holds a unit, never how many are
  held: it changes no counter and refunds nothing. `folded` has the number of
  removed grants per final state, `unresolved_units` (part of
  `encumbered_units`) and `settled_units` (part of `spent_units`).

  For a removed grant:

    * authorize, cancel, settle and expire return `:unknown_grant`, or
      `:stale_incarnation` if the token is from an earlier incarnation
    * reconcile returns `:unknown_grant`. Usage that arrives this late can no
      longer be matched, so an unresolved grant's units stay encumbered for the
      rest of the instance life
    * `reserve/4` with its op id is **accepted as a new grant**. With a bounded
      `keep_closed`, a caller must never reuse an op id, and a retry with the
      same op id is idempotent only while the first grant is still kept

  ## Coverage (M1: deliberately volatile)

  The ledger lives only in memory and covers **one instance life**. It
  survives authority restarts, because the instance supervisor owns the
  directory, but not an instance restart. There is no WAL, no durable
  billing record and no global hard limit. A fresh ledger with zero exposure
  says nothing about spend in a previous life: see `coverage` in
  `Telelem.Admission.Authority.snapshot/1`.

  All transitions return `{:ok, grant_id, ledger}`, `{:duplicate, grant_id, ledger}`
  (no change), or `{:error, reason, ledger}` (no change). A duplicate or late
  event therefore cannot apply a transition twice.
  """

  @enforce_keys [:limits, :instance_id]
  defstruct limits: nil,
            instance_id: nil,
            incarnation: 0,
            seq: 0,
            grants: %{},
            ops: %{},
            active: 0,
            reserved_units: 0,
            encumbered_units: 0,
            spent_units: 0,
            keep_closed: :infinity,
            # Ids of the finished grants in `grants`, oldest first. Unused with :infinity.
            closed: :queue.new(),
            folded: %{
              released: 0,
              unresolved: 0,
              settled: 0,
              unresolved_units: 0,
              settled_units: 0
            }

  @type instance_id :: binary()
  @type grant_id :: {instance_id(), non_neg_integer(), pos_integer()}
  @type state :: :reserved | :dispatched | :unresolved | :released | :settled
  @type grant :: %{
          id: grant_id(),
          op_id: term(),
          owner: pid() | term(),
          units: pos_integer(),
          state: state(),
          actual: non_neg_integer() | nil
        }
  @type limits :: %{slots: non_neg_integer(), units: non_neg_integer() | :infinity}
  @type keep_closed :: :infinity | pos_integer()
  @type folded :: %{
          released: non_neg_integer(),
          unresolved: non_neg_integer(),
          settled: non_neg_integer(),
          unresolved_units: non_neg_integer(),
          settled_units: non_neg_integer()
        }
  @type t :: %__MODULE__{}
  @type result :: {:ok | :duplicate, grant_id(), t()} | {:error, term(), t()}
  @type fence :: %{released: [grant_id()], held: [grant_id()]}
  @type row_key :: grant_id() | {:finished, pos_integer()}
  @type row :: {grant_id(), grant()} | {{:finished, pos_integer()}, grant_id()}

  @live [:reserved, :dispatched]

  @doc "A fresh boot-unique instance id (128 bits from a strong RNG)."
  @spec new_instance_id() :: instance_id()
  def new_instance_id, do: :crypto.strong_rand_bytes(16)

  @doc "An empty ledger. `keep_closed` bounds the finished grants it keeps (see moduledoc)."
  @spec new(limits(), instance_id(), keep_closed()) :: t()
  def new(%{slots: slots, units: units} = limits, instance_id, keep_closed \\ :infinity)
      when is_integer(slots) and slots >= 0 and
             (units == :infinity or (is_integer(units) and units >= 0)) and
             is_binary(instance_id) and byte_size(instance_id) >= 16 and
             (keep_closed == :infinity or (is_integer(keep_closed) and keep_closed >= 1)) do
    %__MODULE__{
      limits: Map.take(limits, [:slots, :units]),
      instance_id: instance_id,
      keep_closed: keep_closed
    }
  end

  @doc """
  Advance to a new incarnation and fence the previous one: retire every
  never-dispatched grant and hold every dispatched one (see moduledoc).
  """
  @spec next_incarnation(t()) :: {t(), fence()}
  def next_incarnation(%__MODULE__{} = l) do
    l = %{l | incarnation: l.incarnation + 1}
    gs = l.grants |> Map.values() |> Enum.sort_by(& &1.id)

    l =
      gs
      |> Enum.filter(&(&1.state == :reserved))
      |> Enum.reduce(l, fn g, l -> move(l, g, :released) end)

    {l,
     %{
       released: for(g <- gs, g.state == :reserved, do: g.id),
       held: for(g <- gs, g.state == :dispatched, do: g.id)
     }}
  end

  @doc """
  All-or-none reservation of one slot plus `units`, idempotent by `op_id`
  (with a bounded `keep_closed`, only while that op's grant is kept).

  For an op id that is already known:

    * a different owner or units: `{:error, :op_conflict}`
    * the grant is from an earlier incarnation (fenced): `{:error, :stale_incarnation}`
    * the grant is live in this incarnation: `{:duplicate, grant_id}` (usable token)
    * otherwise: `{:error, {:op_closed, state}}`
  """
  @spec reserve(t(), term(), term(), term()) :: result()
  def reserve(%__MODULE__{} = l, op_id, owner, units) do
    case Map.fetch(l.ops, op_id) do
      {:ok, {_, inc, _} = gid} ->
        g = Map.fetch!(l.grants, gid)

        cond do
          g.owner != owner or g.units != units -> {:error, :op_conflict, l}
          inc != l.incarnation -> {:error, :stale_incarnation, l}
          live?(g) -> {:duplicate, gid, l}
          true -> {:error, {:op_closed, g.state}, l}
        end

      :error ->
        cond do
          not (is_integer(units) and units > 0) ->
            {:error, :invalid_units, l}

          l.active >= l.limits.slots ->
            {:error, :no_slot, l}

          units > available_units(l) ->
            {:error, :insufficient_units, l}

          true ->
            seq = l.seq + 1
            gid = {l.instance_id, l.incarnation, seq}

            grant = %{
              id: gid,
              op_id: op_id,
              owner: owner,
              units: units,
              state: :reserved,
              actual: nil
            }

            {:ok, gid,
             %{
               l
               | seq: seq,
                 grants: Map.put(l.grants, gid, grant),
                 ops: Map.put(l.ops, op_id, gid),
                 active: l.active + 1,
                 reserved_units: l.reserved_units + units
             }}
        end
    end
  end

  @doc "reserved → dispatched. The units become encumbered (possibly billed)."
  @spec authorize(t(), term()) :: result()
  def authorize(l, gid) do
    with_current(l, gid, fn
      %{state: :reserved} = g -> {:ok, move(l, g, :dispatched)}
      %{state: :dispatched} -> :duplicate
      %{state: s} -> {:error, {:not_reserved, s}}
    end)
  end

  @doc "Client/worker cancel: reserved → released (refund), dispatched → unresolved (no refund)."
  @spec cancel(t(), term()) :: result()
  def cancel(l, gid) do
    with_current(l, gid, fn
      %{state: :reserved} = g -> {:ok, move(l, g, :released)}
      %{state: :dispatched} = g -> {:ok, move(l, g, :unresolved)}
      _ -> :duplicate
    end)
  end

  @doc "Reservation TTL timer. Only a still-`:reserved` grant is released."
  @spec expire(t(), term()) :: result()
  def expire(l, gid) do
    with_current(l, gid, fn
      %{state: :reserved} = g -> {:ok, move(l, g, :released)}
      _ -> :duplicate
    end)
  end

  @doc "Worker usage report for a dispatched or unresolved grant."
  @spec settle(t(), term(), term()) :: result()
  def settle(l, gid, actual) do
    with_current(l, gid, fn g -> settle_grant(l, g, actual, [:dispatched, :unresolved]) end)
  end

  @doc """
  Reconcile an `:unresolved` grant from an out-of-band usage source.
  Accepts any incarnation of this instance, because a fenced grant can only
  be resolved this way. A token from another instance is `:foreign_instance`.
  """
  @spec reconcile(t(), term(), term()) :: result()
  def reconcile(l, gid, actual) do
    with_known(l, gid, fn g -> settle_grant(l, g, actual, [:unresolved]) end)
  end

  @doc "The authority's monitor saw the owner die. Accepts any incarnation of this instance."
  @spec owner_down(t(), term()) :: result()
  def owner_down(l, gid) do
    with_known(l, gid, fn
      %{state: :reserved} = g -> {:ok, move(l, g, :released)}
      %{state: :dispatched} = g -> {:ok, move(l, g, :unresolved)}
      _ -> :duplicate
    end)
  end

  # Any integer is less than `:infinity`, an atom.
  @spec available_units(t()) :: integer() | :infinity
  def available_units(%{limits: %{units: :infinity}}), do: :infinity

  def available_units(l),
    do: l.limits.units - l.reserved_units - l.encumbered_units - l.spent_units

  @spec live?(grant()) :: boolean()
  def live?(%{state: s}), do: s in @live

  @doc "`[{owner, grant_id}]` for grants that still hold a slot (the authority monitors these owners)."
  @spec live_owners(t()) :: [{term(), grant_id()}]
  def live_owners(l) do
    for {gid, g} <- l.grants, live?(g), do: {g.owner, gid}
  end

  @spec grant(t(), grant_id()) :: grant() | nil
  def grant(l, gid), do: Map.get(l.grants, gid)

  @spec snapshot(t()) :: map()
  def snapshot(l) do
    %{
      instance_id: l.instance_id,
      incarnation: l.incarnation,
      limits: l.limits,
      active: l.active,
      available_slots: l.limits.slots - l.active,
      reserved_units: l.reserved_units,
      encumbered_units: l.encumbered_units,
      spent_units: l.spent_units,
      available_units: available_units(l),
      grants: l.grants,
      folded: l.folded
    }
  end

  @doc """
  Recompute the cached counters from the grants and the `folded` totals, and
  check that every grant ever issued is in exactly one of the two. Self-check
  only; the test model does not use it.
  """
  @spec consistent?(t()) :: boolean()
  def consistent?(l) do
    gs = Map.values(l.grants)

    sum = fn states, f ->
      gs |> Enum.filter(&(&1.state in states)) |> Enum.map(f) |> Enum.sum()
    end

    l.active == Enum.count(gs, &live?/1) and
      l.reserved_units == sum.([:reserved], & &1.units) and
      l.encumbered_units ==
        sum.([:dispatched, :unresolved], & &1.units) + l.folded.unresolved_units and
      l.spent_units == sum.([:settled], & &1.actual) + l.folded.settled_units and
      map_size(l.ops) == map_size(l.grants) and
      l.seq ==
        map_size(l.grants) + l.folded.released + l.folded.unresolved + l.folded.settled and
      closed_consistent?(l, gs)
  end

  # -- rows ------------------------------------------------------------------

  @doc """
  What to write so that stored rows of `old` become rows of `new`, where `moved` lists the
  grants that changed, in the order they did: one after an ordinary transition, all of
  `released` after `next_incarnation/1`. The cost depends on `moved`, not on the ledger.

  Returns `{totals, rows, removed}`:

    * `totals`: the ledger without its grants, of constant size
    * `rows`: `{grant_id, grant}`, and with a bounded `keep_closed` also
      `{{:finished, n}, grant_id}` for the `n`-th grant that finished
    * `removed`: keys of rows that `new` no longer needs

  Store `totals` and `rows` in one atomic write, then delete `removed`. A writer that dies
  before or during the deletion does no harm: `from_rows/2` ignores what is left.
  """
  @spec to_rows(t(), t(), [grant_id()]) :: {t(), [row()], [row_key()]}
  def to_rows(%__MODULE__{} = old, %__MODULE__{} = new, moved) do
    grants =
      for gid <- moved do
        # Only a fenced reservation can finish and be removed in the same change.
        {gid, grant(new, gid) || %{grant(old, gid) | state: :released}}
      end

    totals = %{new | grants: %{}, ops: %{}, closed: :queue.new()}

    if new.keep_closed == :infinity do
      {totals, grants, []}
    else
      finished = for {gid, g} <- grants, not live?(g), live?(grant(old, gid)), do: gid
      # Every grant ever issued is live or has finished.
      order =
        Enum.with_index(finished, fn gid, i ->
          {{:finished, old.seq - old.active + 1 + i}, gid}
        end)

      from = folded_count(old)
      count = folded_count(new) - from
      gone = oldest(old.closed, finished, count)
      places = Enum.with_index(gone, fn _, i -> {:finished, from + 1 + i} end)
      {totals, grants ++ order, places ++ gone}
    end
  end

  @doc """
  The ledger that `to_rows/3` stored, and the keys of rows that are left over from a writer
  that died before it deleted them.
  """
  @spec from_rows(t(), [row()]) :: {t(), [row_key()]}
  def from_rows(%__MODULE__{} = totals, rows) do
    folded = folded_count(totals)
    {order, grants} = Enum.split_with(rows, &match?({{:finished, _}, _}, &1))
    {order, old_places} = Enum.split_with(order, fn {{:finished, n}, _} -> n > folded end)
    closed = order |> Enum.sort() |> Enum.map(&elem(&1, 1))
    in_order = MapSet.new(closed)

    {kept, removed} =
      Enum.split_with(grants, fn {gid, g} ->
        totals.keep_closed == :infinity or live?(g) or MapSet.member?(in_order, gid)
      end)

    {%{
       totals
       | grants: Map.new(kept),
         ops: Map.new(kept, fn {gid, g} -> {g.op_id, gid} end),
         closed: :queue.from_list(closed)
     }, for({key, _} <- old_places ++ removed, do: key)}
  end

  # -- internals -------------------------------------------------------------

  defp folded_count(%{folded: f}), do: f.released + f.unresolved + f.settled

  # The `count` grants that finished first, of those in the queue and then those in `later`.
  defp oldest(_closed, _later, 0), do: []

  defp oldest(closed, later, count) do
    case :queue.out(closed) do
      {{:value, gid}, closed} -> [gid | oldest(closed, later, count - 1)]
      {:empty, _} -> Enum.take(later, count)
    end
  end

  defp closed_consistent?(%{keep_closed: :infinity} = l, _gs), do: :queue.is_empty(l.closed)

  defp closed_consistent?(l, gs) do
    finished = for g <- gs, not live?(g), do: g.id

    length(finished) <= l.keep_closed and
      Enum.sort(:queue.to_list(l.closed)) == Enum.sort(finished)
  end

  defp with_current(l, gid, fun) do
    case token(l, gid) do
      {:ok, inc} when inc != l.incarnation -> {:error, :stale_incarnation, l}
      {:ok, _} -> known(l, gid, fun)
      {:error, reason} -> {:error, reason, l}
    end
  end

  # Any incarnation of this instance; never another instance.
  defp with_known(l, gid, fun) do
    case token(l, gid) do
      {:ok, _} -> known(l, gid, fun)
      {:error, reason} -> {:error, reason, l}
    end
  end

  defp token(%{instance_id: iid}, {iid, inc, seq}) when is_integer(inc) and is_integer(seq),
    do: {:ok, inc}

  defp token(_l, {iid, inc, seq}) when is_binary(iid) and is_integer(inc) and is_integer(seq),
    do: {:error, :foreign_instance}

  defp token(_l, _gid), do: {:error, :invalid_token}

  defp known(l, gid, fun) do
    case Map.fetch(l.grants, gid) do
      :error ->
        {:error, :unknown_grant, l}

      {:ok, g} ->
        case fun.(g) do
          {:ok, l2} -> {:ok, gid, l2}
          :duplicate -> {:duplicate, gid, l}
          {:error, reason} -> {:error, reason, l}
        end
    end
  end

  defp settle_grant(_l, _g, actual, _from) when not (is_integer(actual) and actual >= 0),
    do: {:error, :invalid_amount}

  defp settle_grant(l, g, actual, from) do
    cond do
      g.state in from ->
        {:ok, move(%{l | spent_units: l.spent_units + actual}, %{g | actual: actual}, :settled)}

      g.state == :settled and g.actual == actual ->
        :duplicate

      g.state == :settled ->
        {:error, :settle_conflict}

      :unresolved in from and :dispatched not in from ->
        {:error, {:not_unresolved, g.state}}

      true ->
        {:error, :not_dispatched}
    end
  end

  # Moves one grant and updates the cached counters by the delta of its contribution.
  defp move(l, g, to) do
    from = g.state
    u = g.units

    l = %{
      l
      | active: l.active - live(from) + live(to),
        reserved_units: l.reserved_units - held(from, u) + held(to, u),
        encumbered_units: l.encumbered_units - enc(from, u) + enc(to, u)
    }

    l = %{l | grants: Map.put(l.grants, g.id, %{g | state: to})}
    if live(from) == 1 and live(to) == 0, do: finished(l, g.id), else: l
  end

  # A grant enters the queue once, when it frees its slot. That adds at most one grant
  # over the bound, so removing the oldest one restores it. The newest always stays.
  defp finished(%{keep_closed: :infinity} = l, _gid), do: l

  defp finished(l, gid) do
    l = %{l | closed: :queue.in(gid, l.closed)}
    # Every kept grant is either live (counted in `active`) or in the queue.
    if map_size(l.grants) - l.active > l.keep_closed, do: fold_oldest(l), else: l
  end

  # Moves the oldest finished grant into the totals. The counters stay as they are: its
  # units remain encumbered or spent.
  defp fold_oldest(l) do
    {{:value, gid}, closed} = :queue.out(l.closed)
    {g, grants} = Map.pop!(l.grants, gid)

    %{
      l
      | closed: closed,
        grants: grants,
        ops: Map.delete(l.ops, g.op_id),
        folded: fold(l.folded, g)
    }
  end

  defp fold(f, %{state: :released}), do: %{f | released: f.released + 1}

  defp fold(f, %{state: :unresolved, units: u}),
    do: %{f | unresolved: f.unresolved + 1, unresolved_units: f.unresolved_units + u}

  defp fold(f, %{state: :settled, actual: a}),
    do: %{f | settled: f.settled + 1, settled_units: f.settled_units + a}

  defp live(s) when s in @live, do: 1
  defp live(_), do: 0
  defp held(:reserved, u), do: u
  defp held(_, _), do: 0
  defp enc(s, u) when s in [:dispatched, :unresolved], do: u
  defp enc(_, _), do: 0
end
