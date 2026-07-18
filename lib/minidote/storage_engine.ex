defmodule Minidote.StorageEngine do
  @moduledoc """
  Handles DETS based Write-Ahead Logging (WAL) and periodic snapshots for a single replica node.
  """
  use GenServer
  require Logger

  # --- PUBLIC API ---

  @doc "Starts the StorageEngine linked to the current node"
  def start_link(opts) do
    name = Keyword.get(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @doc """
  SYNCHRONOUS CALL: Atomically writes the binary snapshot and its Vector Clock to disk.
  """
  @spec save_snapshot(GenServer.server(), binary(), map()) :: :ok | {:error, term()}
  def save_snapshot(engine \\ __MODULE__, crdt_binary, current_vc) do
    GenServer.call(engine, {:save_snapshot, crdt_binary, current_vc})
  end

  @doc """
  SYNCHRONOUS CALL: Logs an envelope to the WAL before applying to memory.
  Must return :ok before the caller proceeds.
  """
  @spec log_update(GenServer.server(), map()) :: :ok | {:error, term()}
  def log_update(engine \\ __MODULE__, envelope) do
    GenServer.call(engine, {:log_update, envelope})
  end

  @doc """
  SYNCHRONOUS CALL: Loads the latest snapshot and Vector Clock on startup.
  Returns {:ok, {crdt_binary, vector_clock, pending_logs}} or {:no_snapshot, pending_logs} if starting fresh.
  """
  @spec load_latest_snapshot(GenServer.server()) ::
          {:ok, {binary(), map(), list(term())}} | {:no_snapshot, list(term())}
  def load_latest_snapshot(engine \\ __MODULE__) do
    GenServer.call(engine, :load_latest_snapshot)
  end

  @doc """
  SYNCHRONOUS CALL: Generates a replication payload for a requesting peer.
  Returns {:full_sync, snap_binary, snap_vc, deltas} or {:sync_deltas, deltas}.
  """
  def get_replication_payload(engine \\ __MODULE__, requestor_vc, current_vc) do
    GenServer.call(engine, {:get_replication_payload, requestor_vc, current_vc})
  end

  def prune_wal(engine \\ __MODULE__, pruning_floor_map) do
    GenServer.call(engine, {:prune_wal, pruning_floor_map})
  end

  @doc """
  SYNCHRONOUS CALL: Saves the snapshot to disk and forcibly wipes all entries from the DETS WAL.
  Useful for deterministic persistence testing and manual overrides.
  """
  @spec force_checkpoint(GenServer.server(), binary(), map()) :: :ok | {:error, term()}
  def force_checkpoint(engine \\ __MODULE__, crdt_binary, current_vc) do
    GenServer.call(engine, {:force_checkpoint, crdt_binary, current_vc})
  end

  # --- GENSERVER CALLBACKS ---

  @impl true
  def init(opts) do
    replica_id = Keyword.get(opts, :replica_id, node())

    # Ensure the data directory exists when the engine boots
    File.mkdir_p!("data")
    snap_path = "data/#{replica_id}.snap"

    wal_table = :"wal_#{replica_id}"
    wal_path = ~c"data/#{wal_table}.dets"

    Logger.info("[StorageEngine #{replica_id}] Booting storage engine (Snapshots, WAL)...")

    {:ok, ^wal_table} = :dets.open_file(wal_table, file: wal_path, type: :set)

    state = %{
      replica_id: replica_id,
      snap_path: snap_path,
      wal_table: wal_table
    }

    {:ok, state}
  end

  @impl true
  def handle_call({:save_snapshot, crdt_binary, current_vc}, _from, state) do
    temp_path = "#{state.snap_path}.tmp"
    payload = :erlang.term_to_binary({:snapshot, crdt_binary, current_vc})

    # Write to temporary file first, then atomically rename over the old snapshot
    result =
      with :ok <- File.write(temp_path, payload),
           :ok <- File.rename(temp_path, state.snap_path) do
        Logger.info(
          "[StorageEngine #{state.replica_id}] Successfully saved snapshot at VC: #{inspect(current_vc)}"
        )

        :ok
      else
        error ->
          Logger.error(
            "[StorageEngine #{state.replica_id}] Failed to save snapshot: #{inspect(error)}"
          )

          error
      end

    {:reply, result, state}
  end

  @impl true
  def handle_call({:prune_wal, pruning_floor}, _from, state) do
    # Traverse DETS: delete an envelope if its Vector Clock is causally less than
    # or equal to the cluster's collective pruning floor.
    pruned_count =
      :dets.foldl(
        fn {key, envelope}, count ->
          if Minidote.VectorClock.leq(envelope.vc, pruning_floor) do
            :dets.delete(state.wal_table, key)
            count + 1
          else
            count
          end
        end,
        0,
        state.wal_table
      )

    {:reply, pruned_count, state}
  end

  @impl true
  def handle_call(:load_latest_snapshot, _from, state) do
    # 1. Try loading the base snapshot
    {snapshot_status, binary_blob, snapshot_vc} =
      case File.read(state.snap_path) do
        {:ok, raw_bytes} ->
          {:snapshot, bin, vc} = :erlang.binary_to_term(raw_bytes)
          {:ok, bin, vc}

        {:error, :enoent} ->
          {:no_snapshot, nil, %{}}
      end

    # 2. Filter the DETS WAL for envelopes newer than the snapshot_vc
    valid_envelopes =
      :dets.foldl(
        fn {_msg_id, envelope}, acc ->
          sender = envelope.from
          msg_tick = Map.get(envelope.vc, sender, 0)
          snap_tick = Map.get(snapshot_vc, sender, 0)

          if msg_tick > snap_tick do
            [envelope | acc]
          else
            acc
          end
        end,
        [],
        state.wal_table
      )

    ## Note: Causal ordering will be done in holdback_buffer at broadcast layer

    Logger.info(
      "[StorageEngine #{state.replica_id}] Found #{length(valid_envelopes)} WAL entries to replay."
    )

    if snapshot_status == :ok do
      {:reply, {:ok, {binary_blob, snapshot_vc, valid_envelopes}}, state}
    else
      {:reply, {:no_snapshot, valid_envelopes}, state}
    end
  end

  @impl true
  def handle_call({:log_update, envelope}, _from, state) do
    # Insert {key, value} into DETS where key is msg_id: {counter, replica_id}
    case :dets.insert(state.wal_table, {envelope.msg_id, envelope}) do
      :ok ->
        # :dets.sync(state.wal_table)
        {:reply, :ok, state}

      error ->
        Logger.error("[StorageEngine #{state.replica_id}] WAL Write Failed: #{inspect(error)}")
        {:reply, error, state}
    end
  end

  @impl true
  def handle_call({:get_replication_payload, requestor_vc, current_vc}, _from, state) do
    # 1. Scan DETS: collect unordered deltas and track minimum tick per sender
    {unordered_envelopes, horizon_map} =
      :dets.foldl(
        # each envelope is stored in dets set as {envelope.msg_id, envelope}
        fn {_msg_id, envelope}, {acc_list, min_map} ->
          sender = envelope.from
          msg_tick = Map.get(envelope.vc, sender, 0)

          current_min = Map.get(min_map, sender, :empty)

          updated_min_map =
            if current_min == :empty or msg_tick < current_min do
              Map.put(min_map, sender, msg_tick)
            else
              min_map
            end

          # send the envelope to requestor if the requestor's VC tick for this particular sender is less than the envelope's tick
          if msg_tick > Map.get(requestor_vc, sender, 0) do
            {[envelope | acc_list], updated_min_map}
          else
            {acc_list, updated_min_map}
          end
        end,
        {[], %{}},
        state.wal_table
      )

    # 2. Check if the requestor fell behind our surviving log floor on any timeline
    needs_full_state? =
      Enum.any?(current_vc, fn {sender_id, our_latest_tick} ->
        peer_known_tick = Map.get(requestor_vc, sender_id, 0)

        if our_latest_tick > peer_known_tick do
          # We have newer data. Check if DETS actually has the next tick they need (peer_known_tick + 1).
          oldest_in_wal = Map.get(horizon_map, sender_id, :missing)
          oldest_in_wal == :missing or peer_known_tick + 1 < oldest_in_wal
        else
          false
        end
      end)

    reply =
      if needs_full_state? do
        Logger.warning(
          "[StorageEngine #{state.replica_id}] Peer fell behind WAL pruning horizon! Signaling full state override."
        )

        :needs_full_state
      else
        Logger.info(
          "[StorageEngine #{state.replica_id}] Serving #{length(unordered_envelopes)} WAL deltas."
        )

        {:sync_deltas, unordered_envelopes}
      end

    {:reply, reply, state}
  end

  @impl true
  def handle_call({:force_checkpoint, crdt_binary, current_vc}, _from, state) do
    temp_path = "#{state.snap_path}.tmp"
    payload = :erlang.term_to_binary({:snapshot, crdt_binary, current_vc})

    # Write snapshot atomically, then wipe the DETS table completely
    with :ok <- File.write(temp_path, payload),
         :ok <- File.rename(temp_path, state.snap_path) do
      :dets.delete_all_objects(state.wal_table)
      {:reply, :ok, state}
    else
      error ->
        Logger.error(
          "[StorageEngine #{state.replica_id}] Force checkpoint failed: #{inspect(error)}"
        )

        {:reply, error, state}
    end
  end

  @impl true
  def terminate(_reason, state) do
    # not sure if this is needed. couldn't find documentation that dets.close writes fsyncs to disk
    :dets.sync(state.wal_table)
    :dets.close(state.wal_table)
  end
end
