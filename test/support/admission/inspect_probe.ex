defmodule Telelem.Test.InspectProbe do
  @moduledoc """
  Test-only `op_id` whose `Inspect` implementation reports that it ran.

  Inspecting `%InspectProbe{to: pid, label: label}` sends
  `{:telelem_inspect_probe, label}` to `pid` and renders
  `#InspectProbe<label>`. It does nothing else: no file, port or network.
  Lives in `test/support` so the implementation is part of the consolidated
  `Inspect` protocol in the test build.
  """
  @enforce_keys [:to, :label]
  defstruct [:to, :label]

  @type t :: %__MODULE__{to: pid(), label: term()}
end

defimpl Inspect, for: Telelem.Test.InspectProbe do
  def inspect(%{to: to, label: label}, _opts) do
    send(to, {:telelem_inspect_probe, label})
    "#InspectProbe<#{label}>"
  end
end
