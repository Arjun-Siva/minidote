defmodule Minidote.ReplicaStack do
  use Supervisor

  @doc """
  Convenience helper to boot the replica supervisor and complete the
  two-way handshake between Server and Broadcast.
  """
  def start_replica(replica_id) do
    {:ok, sup_pid} = start_sup_link(replica_id)

    # Look up the live PIDs from local Registry; these are created already by this point
    [{server_pid, _}] = Registry.lookup(Minidote.ReplicaRegistry, {:server, replica_id})
    [{broadcast_pid, _}] = Registry.lookup(Minidote.ReplicaRegistry, {:broadcast, replica_id})

    # attaching the broadcast layer is not needed when using server from ReplicaStack
    # coz the broadcast layer is resolved at the time of function call viva `:via´
    # :ok = Minidote.MultinodeServer.attach_broadcast_layer(server_pid, broadcast_pid)

    {:ok, sup_pid, server_pid, broadcast_pid}
  end

  def start_link(replica_id) do
    name = {:via, Registry, {Minidote.ReplicaRegistry, {:stack, replica_id}}}
    Supervisor.start_link(__MODULE__, replica_id, name: name)
  end

  defp start_sup_link(replica_id) do
    name = {:via, Registry, {Minidote.ReplicaRegistry, {:stack, replica_id}}}
    Supervisor.start_link(__MODULE__, replica_id, name: name)
  end

  @impl true
  def init(replica_id) do
    server_via = {:via, Registry, {Minidote.ReplicaRegistry, {:server, replica_id}}}
    broadcast_via = {:via, Registry, {Minidote.ReplicaRegistry, {:broadcast, replica_id}}}

    children = [
      # 1. MultinodeServer (Child #1)
      %{
        id: {:server, replica_id},
        start:
          {Minidote.MultinodeServer, :start_link,
           [
             [
               name: server_via,
               replica_id: replica_id
             ]
           ]}
      },
      # 2. Broadcast Layer (Child #2)
      %{
        id: {:broadcast, replica_id},
        start:
          {Minidote.Broadcast, :start_link,
           [
             [
               name: broadcast_via,
               # Points to shared global LinkLayer
               link_layer_pid: Minidote.LinkLayer,
               server_pid: server_via,
               replica_id: replica_id
             ]
           ]}
      }
    ]

    Supervisor.init(children, strategy: :one_for_all)
  end

  @doc "Helper to get the live Server PID for a replica ID"
  @spec get_server_pid(term()) :: pid()
  def get_server_pid(replica_id) do
    case Registry.lookup(Minidote.ReplicaRegistry, {:server, replica_id}) do
      [{pid, _}] -> pid
      [] -> nil
    end
  end
end
