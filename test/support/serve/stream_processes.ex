defmodule Telelem.Test.Serve.StreamProcesses do
  @moduledoc "Which process of a running stream is which, for tests that look at each of them."

  @doc "The module of the function that a process was started with."
  def started(pid) do
    case :proc_lib.initial_call(pid) do
      {module, _, _} -> module
      false -> pid |> Process.info(:initial_call) |> elem(1) |> elem(0)
    end
  end

  @doc "The two processes of the TLS connection on this TCP port, as `ssl` of the pinned OTP has them."
  def tls!(port) do
    {:connected, receiver} = Port.info(port, :connected)
    {:dictionary, dictionary} = Process.info(receiver, :dictionary)
    children = Supervisor.which_children(hd(dictionary[:"$ancestors"]))
    {_, ^receiver, _, _} = List.keyfind(children, :receiver, 0)
    {_, sender, _, _} = List.keyfind(children, :sender, 0)
    %{receiver: receiver, sender: sender}
  end
end
