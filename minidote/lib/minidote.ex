defmodule Minidote do
  @moduledoc """
  Public API of the Minidote key-CRDT store.

  An object is addressed by a `{key, type, bucket}` triple,
  where `type` is an `antidote_crdt` type (e.g. `:antidote_crdt_counter_pn`).
  These functions talk to the default store started by `Minidote.Application`
  """

  @type key :: {binary(), :antidote_crdt.typ(), binary()}
  @type clock :: Minidote.Server.clock()

  # @doc "The default store registered by the application."
  # @spec default_server() :: GenServer.server()
  # def default_server(), do: Minidote.Server

  # @spec read_objects([key()], clock() | :ignore) ::
  #         {:ok, [{key(), any()}], clock()} | {:error, any()}
  # def read_objects(objects, clock \\ :ignore) do
  #   Minidote.Server.read_objects(default_server(), objects, clock)
  # end

  # @spec update_objects([{key(), atom(), any()}], clock() | :ignore) ::
  #         {:ok, clock()} | {:error, any()}
  # def update_objects(updates, clock \\ :ignore) do
  #   Minidote.Server.update_objects(default_server(), updates, clock)
  # end

  alias Minidote.{ReplicaSupervisor, MultinodeServer}

  @doc "Spawns a new replica stack dynamically"
  def start_replica(replica_id), do: ReplicaSupervisor.start_replica(replica_id)

  @doc "Stops a live replica stack cleanly"
  def stop_replica(replica_id), do: ReplicaSupervisor.stop_replica(replica_id)

  @doc """
  Returns a list of all currently active replica IDs
  """
  def active_replicas do
    Registry.select(Minidote.ReplicaRegistry, [
      {{{:server, :"$1"}, :_, :_}, [], [:"$1"]}
    ])
  end

  @doc """
  Reads CRDT objects. Routes to the specified `:replica`, or picks one randomly.

  ## Examples
      Minidote.read([key])
      Minidote.read([key], replica: :node_b)
  """
  def read_objects(keys, opts \\ []) do
    with {:ok, replica_id} <- resolve_target_replica(opts) do
      MultinodeServer.read_objects(via_server(replica_id), keys)
    end
  end

  @doc """
  Updates CRDT objects. Routes to the specified coordinator `:replica`, or picks one defaults.

  ## Examples
      Minidote.update([update_op])
      Minidote.update([update_op], replica: :node_a)
  """
  def update_objects(updates, opts \\ []) do
    with {:ok, replica_id} <- resolve_target_replica(opts) do
      MultinodeServer.update_objects(via_server(replica_id), updates)
    end
  end

  ## Internal Routing Helpers

  defp via_server(replica_id) do
    {:via, Registry, {Minidote.ReplicaRegistry, {:server, replica_id}}}
  end

  defp resolve_target_replica(opts) do
    case Keyword.get(opts, :replica) do
      nil -> pick_default_replica()
      replica_id -> {:ok, replica_id}
    end
  end

  defp pick_default_replica do
    case active_replicas() do
      [] -> {:error, :no_active_replicas}
      # picked at random
      replicas -> {:ok, Enum.random(replicas)}
    end
  end
end
