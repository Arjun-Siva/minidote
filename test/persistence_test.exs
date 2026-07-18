defmodule MinidotePersistenceTest do
  use ExUnit.Case, async: false

  alias Minidote.{StorageEngine, MultinodeServer, Broadcast, LinkLayer}

  # Helper to poll an assertion until it passes or times out
  defp assert_eventually(assertion_fn, retries \\ 40, delay \\ 50) do
    try do
      assertion_fn.()
    rescue
      e in [ExUnit.AssertionError] ->
        if retries <= 0 do
          reraise(e, __STACKTRACE__)
        else
          Process.sleep(delay)
          assert_eventually(assertion_fn, retries - 1, delay)
        end
    end
  end

  # Completely removes disk artifacts for a specific replica
  defp wipe_disk(replica_id) do
    snap_path = "data/#{replica_id}.snap"
    wal_path = "data/wal_#{replica_id}.dets"
    File.rm(snap_path)
    File.rm(wal_path)
  end

  # Starts a replica stack without deleting existing disk files
  defp start_replica(replica_id) do
    storage_name = :"storage_#{replica_id}"
    server_name = :"server_#{replica_id}"
    link_name = :"link_#{replica_id}"
    broadcast_name = :"broadcast_#{replica_id}"

    {:ok, storage} =
      StorageEngine.start_link(name: storage_name, replica_id: replica_id)

    {:ok, server} =
      MultinodeServer.start_link(name: server_name, replica_id: replica_id)

    {:ok, link_layer} =
      LinkLayer.start_link(name: link_name, group: :minidote_replicas)

    {:ok, broadcast} =
      Broadcast.start_link(
        name: broadcast_name,
        replica_id: replica_id,
        server_pid: server,
        link_layer_pid: link_layer,
        storage_engine: storage_name
      )

    :ok = MultinodeServer.attach_broadcast_layer(server, broadcast)

    %{
      replica_id: replica_id,
      storage: storage,
      server: server,
      broadcast: broadcast,
      link_layer: link_layer
    }
  end

  # Gracefully shuts down a replica stack while keeping disk files intact
  defp stop_replica(node_map) do
    # Close DETS table cleanly before stopping the supervision tree
    :dets.close(:"wal_#{node_map.replica_id}")

    GenServer.stop(node_map.broadcast)
    GenServer.stop(node_map.link_layer)
    GenServer.stop(node_map.server)
    GenServer.stop(node_map.storage)
  end

  # --- TEST CASE 4 ---
  test "crash recovery before wal pruning restores memory from disk" do
    replica_id = :persist_wal_node
    key = {"shopping_list", :antidote_crdt_set_aw, "user_cart"}
    snap_path = "data/#{replica_id}.snap"

    # Ensure start with a clean slate
    wipe_disk(replica_id)

    # Boot the node initially
    node_run_a = start_replica(replica_id)

    # Execute 2 sequential writes to populate the DETS WAL
    update_a = {key, :add, "Milk"}
    update_b = {key, :add, "Bread"}
    update_c = {key, :add, "Eggs"}

    {:ok, _vc_a} = MultinodeServer.update_objects(node_run_a.server, [update_a, update_b])
    {:ok, vc_c} = MultinodeServer.update_objects(node_run_a.server, [update_c])

    assert vc_c == %{persist_wal_node: 2}

    # Verify memory state before crash
    {:ok, results_a, read_vc_a} = MultinodeServer.read_objects(node_run_a.server, [key])
    [{^key, items_a}] = results_a
    assert Enum.sort(items_a) == ["Bread", "Eggs", "Milk"]
    assert read_vc_a == %{persist_wal_node: 2}

    # Verify no snapshot file exists yet on the filesystem
    assert File.exists?(snap_path) == false

    # Simulate a node crash or shutdown without wiping the disk
    stop_replica(node_run_a)

    # Reboot the node pointing to the exact same disk directory
    node_run_b = start_replica(replica_id)

    # Assert that during boot, the engine read DETS and hydrated RAM
    assert_eventually(fn ->
      {:ok, results_b, read_vc_b} = MultinodeServer.read_objects(node_run_b.server, [key])
      [{^key, items_b}] = results_b

      assert Enum.sort(items_b) == ["Bread", "Eggs", "Milk"]
      assert read_vc_b == %{persist_wal_node: 2}
    end)

    # Clean up disk after test succeeds
    stop_replica(node_run_b)
    wipe_disk(replica_id)
  end

  # --- TEST CASE 5 ---
  test "atomic snapshot creation prunes WAL and cleanly hydrates memory on reboot" do
    replica_id = :persist_snap_node
    key = {"inventory", :antidote_crdt_set_aw, "warehouse_1"}
    snap_path = "data/#{replica_id}.snap"
    wal_table = :"wal_#{replica_id}"

    # Clean slate launch
    wipe_disk(replica_id)
    node_run_a = start_replica(replica_id)

    # Write ten sequential updates to advance the clock
    items = Enum.map(1..10, fn i -> "Item_#{String.pad_leading(to_string(i), 2, "0")}" end)

    Enum.each(items, fn item ->
      {:ok, _vc} = MultinodeServer.update_objects(node_run_a.server, [{key, :add, item}])
    end)

    # Assert that memory and clock reached the tenth tick
    {:ok, results_a, read_vc_a} = MultinodeServer.read_objects(node_run_a.server, [key])
    [{^key, stored_items_a}] = results_a
    assert length(stored_items_a) == 10
    assert read_vc_a == %{persist_snap_node: 10}

    # Verify WAL currently holds ten entries and snapshot does not exist yet
    assert :dets.info(wal_table, :size) == 10
    assert File.exists?(snap_path) == false

    # Grab live binary from server and execute force checkpoint on the storage engine
    {:ok, live_binary} = MultinodeServer.get_binary(node_run_a.server)
    :ok = StorageEngine.force_checkpoint(node_run_a.storage, live_binary, read_vc_a)

    # Verify disk state immediately after synchronous return
    assert File.exists?(snap_path) == true
    assert :dets.info(wal_table, :size) == 0

    # Kill the node while keeping the snapshot file intact
    stop_replica(node_run_a)

    # Reboot the node pointing to the exact same directory
    node_run_b = start_replica(replica_id)

    # Assert that init hydrated RAM from the binary snapshot and resumed clock
    assert_eventually(fn ->
      {:ok, results_b, read_vc_b} = MultinodeServer.read_objects(node_run_b.server, [key])
      [{^key, stored_items_b}] = results_b

      assert Enum.sort(stored_items_b) == Enum.sort(items)
      assert read_vc_b == %{persist_snap_node: 10}
    end)

    # Execute one more write
    {:ok, post_boot_vc} =
      MultinodeServer.update_objects(node_run_b.server, [{key, :add, "Item_11"}])

    assert post_boot_vc == %{persist_snap_node: 11}

    # Clean up disk
    stop_replica(node_run_b)
    wipe_disk(replica_id)
  end
end
