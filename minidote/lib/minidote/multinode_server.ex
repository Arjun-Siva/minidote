defmodule Minidote.MultinodeServer do
  use GenServer

  alias Minidote.VectorClock

  @type key :: {binary(), :antidote_crdt.typ(), binary()}
  @type update :: {key(), op :: atom(), arg :: any()}

  @type state :: %{
          crdts: %{optional(key()) => :antidote_crdt.crdt()},
          replica: VectorClock.actor(),
          broadcast_layer: GenServer.server()
        }

  ## Client API

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    name = Keyword.fetch!(opts, :name)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @spec attach_broadcast_layer(GenServer.server(), pid()) :: :ok
  def attach_broadcast_layer(server, broadcast_layer_pid) do
    GenServer.call(server, {:attach_broadcast_layer, broadcast_layer_pid})
  end

  @spec read_objects(GenServer.server(), [key()]) :: {:ok, [{key(), any()}]}
  def read_objects(server, keys) do
    GenServer.call(server, {:read_objects, keys})
  end

  @spec update_objects(GenServer.server(), [update()]) :: :ok
  def update_objects(server, updates) do
    GenServer.call(server, {:update_objects, updates})
  end

  @doc """
  Called by `Minidote.Broadcast` when effects are causally ready to be applied locally
  """
  @spec receive_effects(GenServer.server(), VectorClock.actor(), [{key(), any()}]) ::
          :ok
  def receive_effects(server, from_replica_id, effects) do
    # from_replica_id here is the replica from which the effects are originally sent
    GenServer.cast(server, {:apply_effects, from_replica_id, effects})
  end

  ## GenServer Callbacks

  @impl true
  def init(opts) do
    # this server's replica id provided by the initiator
    replica_id = Keyword.get(opts, :replica_id, node())

    # fetching the broadcast_layer's pid from registry incase the ReplicaStack Supervisor restarts the server
    # On crash and restart, the attach_broadcast_layer() is not called, so broadcast layer's name has to be set statically
    broadcast_via = {:via, Registry, {Minidote.ReplicaRegistry, {:broadcast, replica_id}}}

    read_result = Persistence.read(replica_id)

    case read_result do
      # no backup found
      {:error, :not_found} ->
        state = %{
          crdts: %{},
          replica: Keyword.get(opts, :replica_id, node()),
          # broadcast layer process' pid
          broadcast_layer: broadcast_via
        }

        {:ok, state}

      # backup found, restore to state
      {:ok, crdts} ->
        state = %{
          crdts: crdts,
          replica: Keyword.get(opts, :replica_id, node()),
          # broadcast layer process' pid
          broadcast_layer: broadcast_via
        }

        {:ok, state}

      other ->
        raise other
    end
  end

  @impl true
  def handle_call({:attach_broadcast_layer, broadcast_layer_pid}, _from, state) do
    {:reply, :ok, %{state | broadcast_layer: broadcast_layer_pid}}
  end

  @impl true
  def handle_call({:read_objects, keys}, _from, state) do
    results =
      Enum.map(keys, fn key ->
        type = crdt_type(key)
        {key, :antidote_crdt.value(type, crdt_for(state, key))}
      end)

    {:reply, {:ok, results}, state}
  end

  @impl true
  def handle_call({:update_objects, updates}, _from, state) do
    {_tmp_crdts, effects_reversed} =
      Enum.reduce(
        updates,
        {state.crdts, []},
        fn
          {key, op, arg}, {crdts, effs} ->
            type = crdt_type(key)
            crdt = crdt_for(%{state | crdts: crdts}, key)
            {:ok, effect} = :antidote_crdt.downstream(type, {op, arg}, crdt)
            {crdts, [{key, effect} | effs]}
        end
      )

    effects = Enum.reverse(effects_reversed)

    # Hand off the prepared effects to the Broadcast layer
    # Broadcast will tick the clock, hand off to link layer
    Minidote.Broadcast.broadcast(state.broadcast_layer, effects)

    {:reply, :ok, state}
  end

  @impl true
  def handle_cast({:apply_effects, _from_replica_id, effects}, state) do
    # Purely apply the CRDT updates to our local state map
    new_crdts =
      Enum.reduce(
        effects,
        state.crdts,
        fn {key, effect}, crdts ->
          type = crdt_type(key)
          st = crdt_for(%{state | crdts: crdts}, key)
          {:ok, st2} = :antidote_crdt.update(type, effect, st)
          Map.put(crdts, key, st2)
        end
      )

    # crash restoration persistence
    :ok = Persistence.write(state.replica, new_crdts)

    {:noreply, %{state | crdts: new_crdts}}
  end

  ## Internal Helpers

  defp crdt_type({_key, type, _bucket}), do: type

  defp crdt_for(state, key) do
    Map.get_lazy(state.crdts, key, fn -> :antidote_crdt.new(crdt_type(key)) end)
  end
end
