defmodule Minidote.Broadcast do
  @moduledoc """
  causal broadcast layer for the distributed final project.
  """
  use GenServer
  require Logger

  alias Minidote.{VectorClock, MultinodeServer, LinkLayer, StorageEngine}

  # milliseconds
  @snapshot_interval 300_000

  @doc "Start the broadcast process for `server`, attached to a link layer."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    name = Keyword.get(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @doc "Broadcast `effects` (stamped with `vc`) to all replicas
  Called by the local Server to broadcast a payload to all peers."
  @spec broadcast(GenServer.server(), [{MultinodeServer.key(), any()}]) :: :ok
  def broadcast(bl, effects) do
    GenServer.call(bl, {:broadcast, effects})
  end

  @doc """
  Deliver a received message: enqueue it, then release every buffered message
  whose causal dependencies are now met via `Server.receive_effects/4`.
  """
  def deliver(bl, envelope) do
    GenServer.cast(bl, {:deliver, envelope})
  end

  @doc "Deliver a protocol control message from the LinkLayer"
  def deliver_protocol_msg(bl, msg) do
    GenServer.cast(bl, msg)
  end

  @doc "Synchronously fetch the authoritative local Vector Clock."
  def get_vc(bl) do
    GenServer.call(bl, :get_vc)
  end

  ## GenServer callbacks
  @impl true
  def init(opts) do
    ll = Keyword.fetch!(opts, :link_layer_pid)
    server = Keyword.fetch!(opts, :server_pid)
    replica_id = Keyword.fetch!(opts, :replica_id)
    storage_engine = Keyword.get(opts, :storage_engine, Minidote.StorageEngine)

    LinkLayer.register(ll)

    # 1. Ask StorageEngine for disk snapshot AND unordered WAL entries
    {initial_vc, wal_to_replay} =
      case StorageEngine.load_latest_snapshot(storage_engine) do
        {:ok, {binary_blob, saved_vc, pending_logs}} ->
          Logger.info("[Broadcast #{replica_id}] Disk snapshot found! Hydrating Server memory...")
          # Binary blob must first be converted to a map of CRDT binaries
          MultinodeServer.overwrite_from_binary(server, binary_blob)
          {saved_vc, pending_logs}

        {:no_snapshot, pending_logs} ->
          Logger.info(
            "[Broadcast #{replica_id}] No disk snapshot found. Starting with clean memory."
          )

          {Minidote.VectorClock.new(), pending_logs}
      end

    # During boot, scan the WAL to find the highest existing tick for our local node
    highest_tick =
      Enum.reduce(wal_to_replay, 0, fn envelope, max_tick ->
        if envelope.from == replica_id do
          max(max_tick, Map.get(envelope.vc, replica_id, 0))
        else
          max_tick
        end
      end)

    state = %{
      server_pid: server,
      linklayer_pid: ll,
      replica_id: replica_id,
      storage_engine: storage_engine,
      vc: initial_vc,
      counter: highest_tick,
      seen_message_ids: MapSet.new(),
      holdback_buffer: wal_to_replay,

      # peer_checkpoints track all peers' last snapshot VC
      peer_checkpoints: %{replica_id => initial_vc},

      # once the connection succeeds with other nodes, it can start syncing
      status: :booting,
      sync_replies: []
    }

    # Execute the flush loop to causally apply the WAL into Server memory
    replayed_state = flush_buffer(%{state | status: :active})

    if wal_to_replay != [] do
      Logger.info(
        "[Broadcast #{replica_id}] Flushed #{length(wal_to_replay)} disk WAL entries! Final VC: #{inspect(replayed_state.vc)}"
      )
    end

    # monitor new nodes joining and existing ones leaving
    :ok = :net_kernel.monitor_nodes(true)

    Process.send_after(self(), :trigger_snapshot, @snapshot_interval)

    {:ok, replayed_state, {:continue, :ping_existing_peers}}
  end

  @impl true
  def handle_continue(:ping_existing_peers, state) do
    existing_peers = Node.list()

    if existing_peers != [] do
      for peer <- existing_peers do
        send_to_remote_node(peer, {:vc_ping, state.replica_id, state.vc})
      end
    end

    {:noreply, state}
  end

  # --- Syncing logic ---

  @impl true
  def handle_info({:nodeup, remote_node}, state) do
    Logger.info(
      "[Broadcast #{state.replica_id}] Network connected to #{remote_node}! Initiating clock ping..."
    )

    # Instantly fire this node's Vector Clock to the new peer
    # ask the peer to send their response back to our registered atom name: Minidote.Broadcast
    send_to_remote_node(remote_node, {:vc_ping, state.replica_id, state.vc})

    {:noreply, state}
  end

  @impl true
  def handle_info({:nodedown, remote_node}, state) do
    Logger.warning("[Broadcast #{state.replica_id}] Lost TCP connection to peer: #{remote_node}.")
    {:noreply, state}
  end

  @impl true
  def handle_info({:vc_ping, remote_id, remote_vc}, state) do
    # 1. Check if WE are behind and need to pull data from the remote node
    if needs_sync?(state.vc, remote_vc) do
      Logger.info("[Broadcast #{state.replica_id}] behind peer #{remote_id}. Requesting pull...")
      send_to_remote_node(remote_id, {:sync_request, state.replica_id, state.vc})

      # CRITICAL: Transition to :syncing so the drop guard lets the payload through
      {:noreply, %{state | status: :syncing}}
    else
      # 2. SYMMETRIC CHECK: If we aren't pulling, check if the REMOTE node is behind us
      if needs_sync?(remote_vc, state.vc) do
        Logger.info(
          "[Broadcast #{state.replica_id}] Peer #{remote_id} is behind. Prompting peer to sync..."
        )

        send_to_remote_node(remote_id, {:vc_ping, state.replica_id, state.vc})
      else
        Logger.info("[Broadcast #{state.replica_id}] Peer #{remote_id} is in sync")
      end

      {:noreply, state}
    end
  end

  @impl true
  def handle_info({:sync_request, remote_id, remote_vc}, state) do
    Logger.info("[Broadcast #{state.replica_id}] Evaluating sync request from #{remote_id}...")

    payload =
      case StorageEngine.get_replication_payload(state.storage_engine, remote_vc, state.vc) do
        :needs_full_state ->
          # Ask server for live binary dump and package it with our live Vector Clock
          {:ok, live_binary} = MultinodeServer.get_binary(state.server_pid)
          {:full_state, live_binary, state.vc}

        {:sync_deltas, deltas} ->
          {:sync_deltas, deltas}
      end

    send_to_remote_node(remote_id, {:sync_response, state.replica_id, payload})
    {:noreply, state}
  end

  # --- THE DROP GUARD: Catch and ignore late responses if already active ---

  @impl true
  def handle_info({:sync_response, remote_id, _payload}, %{status: :active} = state) do
    Logger.debug(
      "[Broadcast #{state.replica_id}] Already :active! Dropping redundant sync response from #{remote_id}."
    )

    {:noreply, state}
  end

  # --- THE RECEIVERS: Only execute if we are NOT active (e.g., :syncing) ---

  @impl true
  def handle_info({:sync_response, remote_id, {:sync_deltas, unordered_deltas}}, state) do
    Logger.info(
      "[Broadcast #{state.replica_id}] Received #{length(unordered_deltas)} deltas from #{remote_id}. Dumping to holdback buffer..."
    )

    new_buffer = state.holdback_buffer ++ unordered_deltas

    #  transition status to :active
    new_state = flush_buffer(%{state | holdback_buffer: new_buffer, status: :active})

    {:noreply, new_state}
  end

  @impl true
  def handle_info({:sync_response, remote_id, {:full_state, live_binary, remote_vc}}, state) do
    require Logger

    Logger.info(
      "[Broadcast #{state.replica_id}] Received FULL live state from #{remote_id}. Overwriting local state..."
    )

    # 1. Blindly overwrite local CRDT RAM with the peer's authoritative binary
    MultinodeServer.overwrite_from_binary(state.server_pid, live_binary)

    # 2. Filter holdback buffer: discard any buffered envelopes already covered by the new remote_vc
    surviving_buffer =
      Enum.reject(state.holdback_buffer, fn env ->
        sender = env.from
        Map.get(env.vc, sender, 0) <= Map.get(remote_vc, sender, 0)
      end)

    # 3. Adopt the peer's Vector Clock, set status to :active, and flush any surviving newer messages
    state_with_new_vc = %{
      state
      | vc: remote_vc,
        holdback_buffer: surviving_buffer,
        status: :active,
        counter: max(state.counter, Map.get(remote_vc, state.replica_id, 0))
    }

    new_state = flush_buffer(state_with_new_vc)

    {:noreply, new_state}
  end

  # --- PERIODIC TIMER: Save local snapshot, gossip, and prune ---
  @impl true
  def handle_info(:trigger_snapshot, state) do
    Logger.debug("[Broadcast #{state.replica_id}] Starting checkpoint & pruning cycle...")

    # A. Fetch live memory binary from Server and save snapshot to disk
    {:ok, live_binary} = MultinodeServer.get_binary(state.server_pid)
    :ok = StorageEngine.save_snapshot(state.storage_engine, live_binary, state.vc)

    # B. Gossip our successful checkpoint Vector Clock to all active peers
    send_snapshot_vc(state.replica_id, state.vc)

    # C. Record our own checkpoint and calculate the cluster pruning floor
    updated_checkpoints = Map.put(state.peer_checkpoints, state.replica_id, state.vc)
    pruning_floor = calculate_pruning_floor(updated_checkpoints)

    # D. Command StorageEngine to delete old WAL envelopes
    pruned_count = StorageEngine.prune_wal(state.storage_engine, pruning_floor)

    if pruned_count > 0 do
      Logger.info(
        "[Broadcast #{state.replica_id}] Pruned #{pruned_count} obsolete WAL envelopes below floor: #{inspect(pruning_floor)}"
      )
    end

    # E. Schedule the next 30s timer cycle
    Process.send_after(self(), :trigger_snapshot, @snapshot_interval)
    {:noreply, %{state | peer_checkpoints: updated_checkpoints}}
  end

  # --- GOSSIP RECEIVER: Peer reports a saved checkpoint ---
  @impl true
  def handle_info({:checkpoint_saved, from_replica, peer_vc}, state) do
    # in-memory update: store the peer's latest checkpoint clock
    updated_checkpoints = Map.put(state.peer_checkpoints, from_replica, peer_vc)
    {:noreply, %{state | peer_checkpoints: updated_checkpoints}}
  end

  # --- Element-wise minimum across all checkpoints ---
  defp calculate_pruning_floor(peer_checkpoints) do
    # only consider checkpoints from nodes that are currently connected + this node
    active_nodes = Node.list() ++ [node()]

    Enum.reduce(active_nodes, %{}, fn replica_id, acc_floor ->
      # Find the lowest tick that ANY active peer has safely stored on their hard drive
      min_tick =
        peer_checkpoints
        |> Map.take(active_nodes)
        |> Map.values()
        |> Enum.map(fn vc -> Map.get(vc, replica_id, 0) end)
        |> Enum.min(fn -> 0 end)

      Map.put(acc_floor, replica_id, min_tick)
    end)
  end

  # checkpoint broadcast helper
  defp send_snapshot_vc(replica_id, saved_vc) do
    message = {:checkpoint_saved, replica_id, saved_vc}
    # Iterate over all connected cluster peers and ship the checkpoint
    for peer <- Node.list() do
      send_to_remote_node(peer, message)
    end
  end

  # Helper to route protocol messages to the remote node's Broadcast process
  defp send_to_remote_node(remote_node, message) do
    # Uses native BEAM process routing: {ProcessName, RemoteNodeAtom}
    send({Minidote.Broadcast, remote_node}, message)
  end

  # Helper math: Returns true if remote_vc has any sender tick strictly greater than ours
  defp needs_sync?(local_vc, remote_vc) do
    # Filter through all the (replica_id, tick) in the VC map and see if there are any ticks that is greater than the local tick
    Enum.any?(remote_vc, fn {sender, remote_tick} ->
      remote_tick > Map.get(local_vc, sender, 0)
    end)
  end

  # --- STANDARD BROADCAST LOGIC ---

  @impl true
  def handle_call({:broadcast, effects}, _from, state) do
    msg_id = {state.counter, state.replica_id}
    new_vc = VectorClock.increment(state.vc, state.replica_id)

    envelope = %{
      msg_id: msg_id,
      from: state.replica_id,
      vc: new_vc,
      effects: effects
    }

    # Block until StorageEngine confirms write to disk
    :ok = StorageEngine.log_update(state.storage_engine, envelope)
    # deliver immediately to local server
    MultinodeServer.receive_effects(state.server_pid, state.replica_id, effects)

    # broadcast
    broadcast_to_peers(state.linklayer_pid, envelope)
    {:reply, {:ok, new_vc}, %{state | counter: state.counter + 1, vc: new_vc}}
  end

  @impl true
  def handle_call(:get_vc, _from, state) do
    {:reply, {:ok, state.vc}, state}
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
        # log before delivery
        :ok = StorageEngine.log_update(state.storage_engine, envelope)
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
          :ok = StorageEngine.log_update(acc_state.storage_engine, env)
          # deliver_envelop merges VC
          deliver_envelope(env, acc_state)
        end)
        # Recurse in case delivering these unlocked even more messages
        |> flush_buffer()
    end
  end
end
