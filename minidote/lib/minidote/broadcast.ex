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
          holdback_buffer: list(envelope()),
          status: term(),
          sync_replicas: []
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

  @doc "Deliver a protocol control message from the LinkLayer"
  def deliver_protocol_msg(bl, msg) do
    GenServer.cast(bl, msg)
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
      holdback_buffer: [],

      # for booting
      status: :syncing,
      sync_replies: []
    }

    {:ok, state, {:continue, :join_cluster}}
  end

  @impl true
  def handle_continue(:join_cluster, state) do
    peers = LinkLayer.other_nodes(state.linklayer_pid)

    if peers == [] do
      IO.puts("[Node #{state.replica_id}] No peers. Active.")
      {:noreply, %{state | status: :active}}
    else
      IO.puts("[Node #{state.replica_id}] Found peers. Syncing...")

      # cast to other broadcast layers' pid directly to get their vector clocks
      Enum.each(peers, fn peer_pid ->
        GenServer.cast(peer_pid, {:sync_ping, state.replica_id})
      end)

      # 1 second timeout
      # Wait for a second to receive VCs from other nodes
      Process.send_after(self(), :evaluate_clocks, 1000)
      {:noreply, %{state | status: :syncing, sync_replies: []}}
    end
  end

  # --- STANDARD BROADCAST LOGIC ---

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

  # --- PROTOCOL MESSAGING (Phase 1 & Phase 2) ---

  @impl true
  def handle_cast({:sync_ping, from_replica_id}, state) do
    msg =
      if state.status == :active do
        {:sync_pong, state.replica_id, state.vc}
      else
        {:sync_error, state.replica_id, :im_syncing}
      end

    LinkLayer.send_async_protocol_msg(state.linklayer_pid, msg, from_replica_id)
    {:noreply, state}
  end

  @impl true
  def handle_cast({:sync_pong, peer_replica_id, peer_vc}, state) do
    if state.status == :syncing do
      {:noreply, %{state | sync_replies: [{peer_replica_id, peer_vc} | state.sync_replies]}}
    else
      {:noreply, state}
    end
  end

  @impl true
  def handle_cast({:sync_error, _peer_replica_id, _reason}, state), do: {:noreply, state}

  @impl true
  def handle_cast({:fetch_state, from_replica_id}, state) do
    if state.status == :active do
      # 1. Ask local server for the binary snapshot
      {:ok, binary} = MultinodeServer.get_binary(state.server_pid)
      # 2. Send it back to the requesting node (broadcast layer)
      msg = {:sync_state_reply, binary, state.vc}
      LinkLayer.send_async_protocol_msg(state.linklayer_pid, msg, from_replica_id)
    end

    {:noreply, state}
  end

  # --- PROTOCOL RECONCILIATION (Phase 3) ---

  @impl true
  def handle_cast({:sync_state_reply, binary_data, peer_vc}, state) do
    if state.status == :syncing do
      IO.puts("[Node #{state.replica_id}] Received snapshot! Reconciling...")

      # 1. Send the binary to the Server layer
      MultinodeServer.overwrite_from_binary(state.server_pid, binary_data)

      # 2. Prune the buffer of stale messages
      # Loop through the messages that were collected in the holdback_buffer during :syncing
      # Drop messages whose sender's value in their VC <= sender's value our new VC -- this just means that we already have this update in our state
      pruned_buffer =
        Enum.reject(state.holdback_buffer, fn env ->
          sender_replica_id = env.from
          msg_tick = VectorClock.get(env.vc, sender_replica_id)
          peer_tick = VectorClock.get(peer_vc, sender_replica_id)
          msg_tick <= peer_tick
        end)

      # 3. Transition to Active
      state = %{state | status: :active, vc: peer_vc, holdback_buffer: pruned_buffer}

      # 4. Flush the future/concurrent messages that survived the prune
      {:noreply, flush_buffer(state)}
    else
      {:noreply, state}
    end
  end

  # --- TIMEOUT EVALUATION ---

  @impl true
  def handle_info(:evaluate_clocks, state) do
    if state.sync_replies == [] do
      IO.puts("[Node #{state.replica_id}] Sync failed (no valid pongs). Falling back to active.")
      {:noreply, %{state | status: :active}}
    else
      # Sort by total clock ticks (highest first) - proxy for the age of the nodes
      [{best_peer, _best_vc} | _others] =
        Enum.sort_by(
          state.sync_replies,
          fn {_id, vc} ->
            Map.values(vc) |> Enum.sum()
          end,
          :desc
        )

      IO.puts("[Node #{state.replica_id}] Fetching state from best peer: #{best_peer}")

      # Request the snapshot from the chosen peer!
      msg = {:fetch_state, state.replica_id}
      LinkLayer.send_async_protocol_msg(state.linklayer_pid, msg, best_peer)

      # NOTE: may be add another timeout here if the best peer doesn't reply

      {:noreply, state}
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
