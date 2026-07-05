defmodule Minidote.Broadcast do
  @moduledoc """
  STUB causal broadcast layer for the distributed final project.

  For the project you implement a real causal broadcast here and wire it between
  the link layer and `Minidote.MultinodeServer`:

      update on replica r:                  delivery on replica r':
        compute effects                       Minidote.Broadcast delivers in
        Minidote.Broadcast.broadcast(...)  -> causal order, then calls
                                              Minidote.Server.receive_effects/4
  """
  use GenServer

  alias Minidote.{VectorClock, MultinodeServer, LinkLayer}

  @type state :: %{
          server_pid: GenServer.server(),
          linklayer_pid: GenServer.server(),
          replica_id: term(),
          vc: VectorClock.t(),
          counter: non_neg_integer(),
          seen_messag_ids: MapSet.t(),
          holdback_buffer: list(envelope())
        }

  # envelope is used only by the broadcast layer. it will be uncovered at the this layer and only the effects are sent to MultinodeServer
  @type envelope :: %{
          msg_id: {non_neg_integer(), term()},
          from: term(),
          vc: VectorClock.t(),
          effects: [{MultinodeServer.key(), any()}]
        }

  @doc "Start the broadcast process for `server`, attached to a link layer."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    # LinkLayer pid
    # Server pid
    # Server replica id

    # seen_message_ids
    # counter
    # holdback buffer
    name = Keyword.get(opts, :name)

    if name do
      GenServer.start_link(__MODULE__, opts, name: name)
    else
      GenServer.start_link(__MODULE__, opts)
    end
  end

  @doc "Broadcast `effects` (stamped with `vc`) to all replicas, in causal order.
  Called by the local Server to broadcast a payload to all peers."
  @spec broadcast(GenServer.server(), [{MultinodeServer.key(), any()}]) :: :ok
  def broadcast(bl, effects) do
    GenServer.cast(bl, {:broadcast, effects})
  end

  @doc """
  Deliver a received message: enqueue it, then release every buffered message
  whose causal dependencies are now met via `Server.receive_effects/4`.
  """
  @spec deliver(GenServer.server(), envelope()) :: :ok
  def deliver(bl, envelope) do
    GenServer.cast(bl, {:deliver, envelope})
  end

  ## GenServer callbacks
  @impl true
  def init(opts) do
    ll = Keyword.fetch!(opts, :link_layer_pid)
    server = Keyword.fetch!(opts, :server_pid)
    replica = Keyword.fetch!(opts, :replica_id)

    LinkLayer.register(ll)

    state = %{
      server_pid: server,
      linklayer_pid: ll,
      replica_id: replica,
      vc: VectorClock.new(),
      counter: 0,
      seen_message_ids: MapSet.new(),
      holdback_buffer: []
    }

    {:ok, state}
  end

  @impl true
  def handle_cast({:broadcast, effects}, state) do
    msg_id = {state.counter, state.replica_id}
    new_vc = VectorClock.increment(state.vc, state.replica_id)

    envelope = %{
      msg_id: msg_id,
      from: state.replica_id,
      vc: new_vc,
      effects: effects
    }

    # deliver immediately to local server
    MultinodeServer.receive_effects(state.server_pid, state.replica_id, effects)

    # broadcast
    broadcast_to_peers(state.linklayer_pid, envelope)
    {:noreply, %{state | counter: state.counter + 1, vc: new_vc}}
  end

  @impl true
  def handle_cast({:deliver, envelope}, state) do
    if MapSet.member?(state.seen_message_ids, envelope.msg_id) do
      # Duplicate message; discard
      {:noreply, state}
    else
      # Record as seen
      new_seen = MapSet.put(state.seen_message_ids, envelope.msg_id)
      state = %{state | seen_message_ids: new_seen}

      # re-broadcast
      broadcast_to_peers(state.linklayer_pid, envelope)

      # evaluate causal delivery conditions
      if causal_ready?(envelope, state.vc) do
        state = deliver_envelope(envelope, state)
        # Check if delivering this envelope unlocks buffered messages
        state = flush_buffer(state)
        {:noreply, state}
      else
        # hold the line, love isn't always on time
        {:noreply, %{state | holdback_buffer: [envelope | state.holdback_buffer]}}
      end
    end
  end

  defp broadcast_to_peers(ll, envelope) do
    LinkLayer.other_nodes(ll)
    |> Enum.each(fn node ->
      LinkLayer.send(ll, envelope, node)
    end)
  end

  defp causal_ready?(envelope, local_vc) do
    sender = envelope.from
    msg_vc = envelope.vc

    # FIFO from sender (m.V[sender] == local_V[sender] + 1)
    sender_ready? = VectorClock.get(msg_vc, sender) == VectorClock.get(local_vc, sender) + 1

    # All causal dependencies met (for all j != sender, m.V[j] <= local_V[j])
    dependencies_vc = Map.delete(msg_vc, sender)
    dependencies_ready? = VectorClock.leq(dependencies_vc, local_vc)

    sender_ready? and dependencies_ready?
  end

  defp deliver_envelope(envelope, state) do
    MultinodeServer.receive_effects(
      state.server_pid,
      envelope.from,
      envelope.effects
    )

    # update local causal clock
    updated_vc = VectorClock.merge(state.vc, envelope.vc)
    %{state | vc: updated_vc}
  end

  defp flush_buffer(state) do
    case Enum.split_with(state.holdback_buffer, &causal_ready?(&1, state.vc)) do
      # no causally ready envelopes
      {[], _still_buffered} ->
        state

      {ready_envelopes, remaining_buffer} ->
        state = %{state | holdback_buffer: remaining_buffer}

        Enum.reduce(ready_envelopes, state, fn env, acc_state ->
          deliver_envelope(env, acc_state)
        end)
        # Recurse in case delivering these unlocked even more messages
        |> flush_buffer()
    end
  end
end
