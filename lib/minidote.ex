defmodule Minidote do
  @moduledoc """
  Top-level client facade for interacting with the distributed CRDT database.
  In this architecture, each Erlang node hosts exactly one replica coordinator.
  """

  alias Minidote.MultinodeServer

  @doc """
  Reads CRDT objects from the database.
  Defaults to the local node's server unless `:replica` is explicitly specified.

  ## Examples
      Minidote.read_objects([key])
      Minidote.read_objects([key], replica: :node2@127.0.0.1)
  """
  def read_objects(keys, opts \\ []) do
    with {:ok, replica_id} <- resolve_target_replica(opts) do
      MultinodeServer.read_objects(via_server(replica_id), keys)
    end
  end

  @doc """
  Updates CRDT objects by routing the operation to a coordinator replica.
  Defaults to the local node unless `:replica` is explicitly specified.

  ## Examples
      Minidote.update_objects([update_op])
      Minidote.update_objects([update_op], replica: :node2@127.0.0.1)
  """
  def update_objects(updates, opts \\ []) do
    with {:ok, replica_id} <- resolve_target_replica(opts) do
      MultinodeServer.update_objects(via_server(replica_id), updates)
    end
  end

  ## Internal Routing Helpers

  # If targeting another machine, use BEAM's native remote process tuple: {Name, Node}
  defp via_server(remote_node_id) do
    {Minidote.MultinodeServer, remote_node_id}
  end

  # The default replica is always the local Erlang node (node())
  defp resolve_target_replica(opts) do
    {:ok, Keyword.get(opts, :replica, node())}
  end
end
