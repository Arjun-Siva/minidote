defmodule Minidote.Server do
  @moduledoc """
  A single-node key-CRDT store.

  The server keeps one CRDT instance per key in a plain map and serves
  `read_objects/3` and `update_objects/3` against it. An update goes through the
  operation-based CRDT lifecycle of `antidote_crdt`.

  Replication is uniform: every replica is a member of its own group (`:peers`
  always contains this replica and is therefore never empty). `update_objects/3`
  *prepares* each effect once and broadcasts it to the whole group; effects are
  applied only on delivery (`receive_effects/4` -> `handle_cast`), so the local
  replica is just another delivery target and "single node" is simply a group of
  size one. The broadcast here is naive (immediate, no causal ordering).
  """
  use GenServer

  alias Minidote.VectorClock

  @type key :: {binary(), :antidote_crdt.typ(), binary()}
  @type clock :: VectorClock.t()
  @type update :: {key(), op :: atom(), arg :: any()}

  @type state :: %{
          crdts: %{optional(key()) => :antidote_crdt.crdt()},
          vc: clock(),
          replica: VectorClock.actor(),
          peers: [GenServer.server()]
        }

  @doc """
  Start a store.

  Options:
    * `:name`: registered name (required)
    * `:replica_id`: actor id for this replica's clock (default: `node()`)
    * `:peers`: list of peer servers for naive replication (default: `[]`)
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    name = Keyword.fetch!(opts, :name)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @spec read_objects(GenServer.server(), [key()], clock() | :ignore) ::
          {:ok, [{key(), any()}], clock()} | {:error, any()}
  def read_objects(server, keys, clock \\ :ignore) do
    GenServer.call(server, {:read_objects, keys, clock})
  end

  @spec update_objects(GenServer.server(), [update()], clock() | :ignore) ::
          {:ok, clock()} | {:error, any()}
  def update_objects(server, updates, clock \\ :ignore) do
    GenServer.call(server, {:update_objects, updates, clock})
  end

  @doc """
  Deliver effects to a replica (the delivery end of replication). This is how
  *every* effect is applied, including a replica delivering to itself.
  """
  @spec receive_effects(GenServer.server(), VectorClock.actor(), clock(), [{key(), any()}]) :: :ok
  def receive_effects(server, from, remote_vc, effects) do
    GenServer.cast(server, {:remote_effects, from, remote_vc, effects})
  end

  @spec set_peers(GenServer.server(), [GenServer.server()]) :: :ok
  def set_peers(server, peers), do: GenServer.call(server, {:set_peers, peers})

  @spec clock(GenServer.server()) :: clock()
  def clock(server), do: GenServer.call(server, :clock)

  @impl true
  def init(opts) do
    state = %{
      crdts: %{},
      vc: VectorClock.new(),
      replica: Keyword.get(opts, :replica_id, node()),
      # The group always contains this replica, so the peer list is never empty
      # and `broadcast_effects` always delivers at least locally.
      peers: Enum.uniq([self() | Keyword.get(opts, :peers, [])])
    }

    {:ok, state}
  end

  @impl true
  def handle_call({:read_objects, keys, _clock}, _from, state) do
    # Single node: the dependency clock is always satisfied, so we ignore it.
    results =
      Enum.map(keys, fn key ->
        type = crdt_type(key)
        {key, :antidote_crdt.value(type, crdt_for(state, key))}
      end)

    {:reply, {:ok, results, state.vc}, state}
  end

  @impl true
  def handle_call({:update_objects, updates, _clock}, _from, state) do
    {_tmp_crdts, effects_reversed} =
      Enum.reduce(updates, {state.crdts, []}, fn {key, op, arg}, {crdts, effs} ->
        type = crdt_type(key)
        crdt = Map.get_lazy(crdts, key, fn -> :antidote_crdt.new(crdt_type(key)) end)
        {:ok, effect} = :antidote_crdt.downstream(type, {op, arg}, crdt)
        {crdts, [{key, effect} | effs]}
      end)

    effects = Enum.reverse(effects_reversed)

    # vectorclock update
    new_vc = VectorClock.increment(state.vc, state.replica)

    # Broadcast to the whole group (this replica included). Delivery applies the
    # effects; we deliberately do not apply them inline here.
    broadcast_effects(%{state | vc: new_vc}, new_vc, effects)

    {:reply, {:ok, new_vc}, %{state | vc: new_vc}}
  end

  def handle_call({:set_peers, peers}, _from, state),
    do: {:reply, :ok, %{state | peers: Enum.uniq([self() | peers])}}

  def handle_call(:clock, _from, state), do: {:reply, state.vc, state}

  @impl true
  def handle_cast({:remote_effects, _from, remote_vc, effects}, state) do
    # Delivery only applies effects; it never re-broadcasts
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

    new_vc =
      VectorClock.merge(
        state.vc,
        remote_vc
      )

    {:noreply, %{state | crdts: new_crdts, vc: new_vc}}
  end

  ## ------------------------------------------------------------------ Helpers

  @spec crdt_type(key()) :: :antidote_crdt.typ()
  defp crdt_type({_key, type, _bucket}), do: type

  # Current CRDT state for a key, lazily initialised to the type's empty value.
  @spec crdt_for(state(), key()) :: :antidote_crdt.crdt()
  defp crdt_for(state, key) do
    Map.get_lazy(state.crdts, key, fn -> :antidote_crdt.new(crdt_type(key)) end)
  end

  # Hand the prepared effects to every member of the group (this replica
  # included). Delivery is the only place effects are applied.
  @spec broadcast_effects(state(), clock(), [{key(), any()}]) :: :ok
  defp broadcast_effects(state, vc, effects) do
    Enum.each(state.peers, fn peer ->
      receive_effects(peer, state.replica, vc, effects)
    end)
  end
end
