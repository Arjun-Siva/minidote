defmodule Minidote.ReplicaSupervisor do
  use DynamicSupervisor

  def start_link(init_arg) do
    DynamicSupervisor.start_link(__MODULE__, init_arg, name: __MODULE__)
  end

  @impl true
  def init(_init_arg) do
    DynamicSupervisor.init(strategy: :one_for_one)
  end

  def start_replica(replica_id) do
    spec = {Minidote.ReplicaStack, replica_id}
    DynamicSupervisor.start_child(__MODULE__, spec)
  end

  @doc """
  Terminates and removes a live ReplicaStack by looking up its supervisor PID.
  """
  def stop_replica(replica_id) do
    # Find the PID of the ReplicaStack supervisor itself
    case Registry.lookup(Minidote.ReplicaRegistry, {:stack, replica_id}) do
      [{stack_pid, _}] ->
        # shut it down
        DynamicSupervisor.terminate_child(__MODULE__, stack_pid)

      [] ->
        {:error, :not_found}
    end
  end
end
