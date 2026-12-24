defmodule Telelem.Test.Admission.Model do
  @moduledoc """
  Independent reference model of local admission (TEL-006).

  It shares **no** code with `Telelem.Admission.Ledger`: no aliases, no
  helpers, no cached counters. Every observation is recomputed from the
  per-op grant list. Grants are keyed by op id (an op has at most one kept
  grant), and owners are symbolic `{index, generation}`.

  Commands (symbolic; the driver maps ops and owners to real ids and pids):

      {:reserve, op, owner_ix, units}
      {:authorize, op} | {:cancel, op}
      {:settle, op, actual} | {:reconcile, op, actual}
      {:kill_owner, owner_ix}          # owner death
      :crash_authority                 # kill the authority; the successor fences
      :replace_instance                # stop and restart the whole instance (new life)
      {:advance, ms}                   # manual clock; due TTL timers fire in order

  Rules the model encodes:

    * reserve is all-or-none (one slot and the units). Re-reserving a known
      op with the same owner and units is `:duplicate` only while its grant
      is live in the current incarnation; it is `:stale_incarnation` if the
      grant is from a fenced incarnation and `{:op_closed, state}` otherwise.
      Another owner or other units conflict.
    * a token is only valid in the incarnation that issued it, and never in
      another instance life (`:foreign_instance`)
    * an authority crash retires every never-dispatched grant at once
      (refund); a dispatched grant stays live and exposed until its owner dies
    * owner death releases a live slot once and refunds only never-dispatched
      units; dispatched units stay exposed until a settle/reconcile
    * a TTL timer only releases a grant that is still reserved, in its own
      incarnation. A timer from a replaced instance is not delivered.
    * with `keep: n` only the `n` grants that stopped being live last are
      kept. An older one is moved to `gone`: its units still count, its token
      is unknown (or stale, from an earlier incarnation), its timer finds no
      grant, and its op id is new again
    * replacing the instance forgets the ledger. Exposure from the old life
      is reported as unknown (`prior_instances` > 0), never as zero.
  """

  def new(%{slots: slots, units: units, ttl: ttl} = config) do
    %{
      keep: Map.get(config, :keep, :infinity),
      n: 0,
      closes: 0,
      gone: [],
      slots: slots,
      units: units,
      ttl: ttl,
      inc: 1,
      now: 0,
      tseq: 0,
      grants: %{},
      timers: [],
      gens: %{},
      life: 0,
      foreign: MapSet.new()
    }
  end

  def owner(m, ix), do: {ix, Map.get(m.gens, ix, 0)}

  # -- transitions -------------------------------------------------------------

  # Every command, then the retention rule on its result.
  def step(m, cmd) do
    {result, m} = run(m, cmd)
    {result, retain(m)}
  end

  defp run(m, {:reserve, op, ix, units}) do
    me = owner(m, ix)

    case m.grants[op] do
      %{owner: o, units: u} when o != me or u != units ->
        {{:error, :op_conflict}, m}

      %{inc: inc} when inc != m.inc ->
        {{:error, :stale_incarnation}, m}

      %{st: st} when st in [:reserved, :dispatched] ->
        {:duplicate, m}

      %{st: st} ->
        {{:error, {:op_closed, st}}, m}

      nil ->
        live = Enum.count(Map.values(m.grants), &(&1.st == :reserved or &1.st == :dispatched))

        committed =
          Enum.reduce(all(m), 0, fn g, acc ->
            case g.st do
              :settled -> acc + g.actual
              :released -> acc
              _ -> acc + g.units
            end
          end)

        cond do
          live >= m.slots ->
            {{:error, :no_slot}, m}

          units > m.units - committed ->
            {{:error, :insufficient_units}, m}

          true ->
            g = %{
              owner: me,
              units: units,
              st: :reserved,
              inc: m.inc,
              actual: nil,
              n: m.n + 1,
              closed: nil
            }

            timer = {m.now + m.ttl, m.tseq, {op, g.n}, m.inc, m.life}

            {:ok,
             %{
               m
               | grants: Map.put(m.grants, op, g),
                 timers: m.timers ++ [timer],
                 tseq: m.tseq + 1,
                 n: m.n + 1,
                 foreign: MapSet.delete(m.foreign, op)
             }}
        end
    end
  end

  defp run(m, {:authorize, op}) do
    tokened(m, op, fn
      %{st: :reserved} -> {:ok, :dispatched}
      %{st: :dispatched} -> :duplicate
      %{st: st} -> {:error, {:not_reserved, st}}
    end)
  end

  defp run(m, {:cancel, op}) do
    tokened(m, op, fn
      %{st: :reserved} -> {:ok, :released}
      %{st: :dispatched} -> {:ok, :unresolved}
      _ -> :duplicate
    end)
  end

  defp run(m, {:settle, op, actual}) do
    tokened(m, op, fn
      %{st: st} when st in [:dispatched, :unresolved] -> {:ok, {:settled, actual}}
      %{st: :settled, actual: ^actual} -> :duplicate
      %{st: :settled} -> {:error, :settle_conflict}
      _ -> {:error, :not_dispatched}
    end)
  end

  defp run(m, {:reconcile, op, actual}) do
    case m.grants[op] do
      nil ->
        {missing(m, op), m}

      g ->
        case g do
          %{st: :unresolved} -> apply_change(m, op, g, {:settled, actual})
          %{st: :settled, actual: ^actual} -> {:duplicate, m}
          %{st: :settled} -> {{:error, :settle_conflict}, m}
          %{st: st} -> {{:error, {:not_unresolved, st}}, m}
        end
    end
  end

  defp run(m, {:kill_owner, ix}) do
    me = owner(m, ix)

    live? =
      Enum.any?(m.grants, fn {_, g} -> g.owner == me and g.st in [:reserved, :dispatched] end)

    grants =
      Map.new(m.grants, fn
        {op, %{owner: ^me, st: :reserved} = g} -> {op, %{g | st: :released}}
        {op, %{owner: ^me, st: :dispatched} = g} -> {op, %{g | st: :unresolved}}
        other -> other
      end)

    {{:killed, live?}, %{m | grants: grants, gens: Map.put(m.gens, ix, elem(me, 1) + 1)}}
  end

  defp run(m, :crash_authority) do
    grants =
      Map.new(m.grants, fn
        {op, %{st: :reserved} = g} -> {op, %{g | st: :released}}
        other -> other
      end)

    {:crashed, %{m | inc: m.inc + 1, grants: grants}}
  end

  defp run(m, :replace_instance) do
    foreign = MapSet.union(m.foreign, MapSet.new(Map.keys(m.grants)))
    foreign = MapSet.union(foreign, MapSet.new(m.gone, & &1.op))
    {:replaced, %{m | inc: 1, grants: %{}, gone: [], foreign: foreign, life: m.life + 1}}
  end

  defp run(m, {:advance, ms}) do
    now = m.now + ms
    {due, rest} = Enum.split_with(m.timers, fn {d, _, _, _, _} -> d <= now end)
    due = Enum.sort(due)

    {results, m} =
      Enum.map_reduce(due, %{m | now: now, timers: rest}, fn {_, _, {op, n}, inc, life}, m ->
        g = m.grants[op]

        cond do
          life != m.life -> {:undelivered, m}
          inc != m.inc -> {{:error, :stale_incarnation}, m}
          # Removed, and perhaps its op id was reserved again.
          g == nil or g.n != n -> {{:error, :unknown_grant}, m}
          g.st == :reserved -> {:ok, retain(put_in(m.grants[op].st, :released))}
          true -> {:duplicate, m}
        end
      end)

    {{:timers, results}, m}
  end

  # The driver still holds the old life's token for a forgotten op.
  defp missing(m, op) do
    if MapSet.member?(m.foreign, op),
      do: {:error, :foreign_instance},
      else: {:error, :unknown_grant}
  end

  # Stamps the grants that this step closed, in issue order, then moves the oldest
  # closed ones over the bound to `gone`.
  defp retain(m) do
    m =
      m.grants
      |> Enum.filter(fn {_, g} -> g.closed == nil and g.st not in [:reserved, :dispatched] end)
      |> Enum.sort_by(fn {_, g} -> g.n end)
      |> Enum.reduce(m, fn {op, _}, m ->
        m = put_in(m.grants[op].closed, m.closes)
        %{m | closes: m.closes + 1}
      end)

    closed = for({op, %{closed: c}} <- m.grants, c != nil, do: {c, op}) |> Enum.sort()
    over = if m.keep == :infinity, do: 0, else: max(length(closed) - m.keep, 0)

    closed
    |> Enum.take(over)
    |> Enum.reduce(m, fn {_, op}, m ->
      {g, grants} = Map.pop!(m.grants, op)
      %{m | grants: grants, gone: [Map.put(g, :op, op) | m.gone]}
    end)
  end

  defp all(m), do: Map.values(m.grants) ++ m.gone

  # The incarnation of the last grant removed for this op (`gone` is newest first).
  defp gone_inc(m, op), do: Enum.find_value(m.gone, &(&1.op == op and &1.inc))

  defp tokened(m, op, rule) do
    case m.grants[op] do
      nil ->
        if gone_inc(m, op) in [nil, m.inc],
          do: {missing(m, op), m},
          else: {{:error, :stale_incarnation}, m}

      %{inc: inc} when inc != m.inc ->
        {{:error, :stale_incarnation}, m}

      g ->
        case rule.(g) do
          {:ok, change} -> apply_change(m, op, g, change)
          :duplicate -> {:duplicate, m}
          {:error, r} -> {{:error, r}, m}
        end
    end
  end

  defp apply_change(m, op, g, {:settled, actual}),
    do: {:ok, %{m | grants: Map.put(m.grants, op, %{g | st: :settled, actual: actual})}}

  defp apply_change(m, op, g, st), do: {:ok, %{m | grants: Map.put(m.grants, op, %{g | st: st})}}

  # -- observations ------------------------------------------------------------

  @doc "What the authority must report after every transition."
  def observe(m) do
    gs = all(m)
    units_in = fn sts -> for(g <- gs, g.st in sts, do: g.units) |> Enum.sum() end
    spent = for(g <- gs, g.st == :settled, do: g.actual) |> Enum.sum()
    active = Enum.count(gs, &(&1.st in [:reserved, :dispatched]))
    reserved = units_in.([:reserved])
    exposure = units_in.([:dispatched, :unresolved])

    %{
      incarnation: m.inc,
      active: active,
      available_slots: m.slots - active,
      reserved_units: reserved,
      encumbered_units: exposure,
      spent_units: spent,
      available_units: m.units - reserved - exposure - spent,
      prior_instances: m.life,
      prior_exposure: if(m.life == 0, do: :no_prior_instance_in_spool, else: :unknown),
      states: Map.new(m.grants, fn {op, g} -> {op, g.st} end),
      folded: %{
        released: Enum.count(m.gone, &(&1.st == :released)),
        unresolved: Enum.count(m.gone, &(&1.st == :unresolved)),
        settled: Enum.count(m.gone, &(&1.st == :settled)),
        unresolved_units: for(%{st: :unresolved, units: u} <- m.gone, do: u) |> Enum.sum(),
        settled_units: for(%{st: :settled, actual: a} <- m.gone, do: a) |> Enum.sum()
      }
    }
  end
end
