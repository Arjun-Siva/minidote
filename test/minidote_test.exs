defmodule MinidoteTest do
  use ExUnit.Case, async: false

  alias Minidote.{StorageEngine, MultinodeServer, Broadcast, LinkLayer}

  # Helper to poll an assertion until it passes or times out
  # Prevents flaky tests caused by asynchronous network delivery delays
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

  # Helper to boot a complete, isolated replica stack inside the test VM
  defp boot_replica(replica_id) do
    snap_path = "data/#{replica_id}.snap"
    wal_path = "data/wal_#{replica_id}.dets"

    File.rm(snap_path)
    File.rm(wal_path)

    storage_name = :"storage_#{replica_id}"

    {:ok, _storage} =
      StorageEngine.start_link(name: storage_name, replica_id: replica_id)

    {:ok, server} =
      MultinodeServer.start_link(name: :"server_#{replica_id}", replica_id: replica_id)

    {:ok, link_layer} =
      LinkLayer.start_link(name: :"link_#{replica_id}", group: :minidote_replicas)

    {:ok, broadcast} =
      Broadcast.start_link(
        name: :"broadcast_#{replica_id}",
        replica_id: replica_id,
        server_pid: server,
        link_layer_pid: link_layer,
        storage_engine: storage_name
      )

    :ok = MultinodeServer.attach_broadcast_layer(server, broadcast)

    on_exit(fn ->
      :dets.close(:"wal_#{replica_id}")
      File.rm(snap_path)
      File.rm(wal_path)
    end)

    %{replica_id: replica_id, server: server, broadcast: broadcast, link_layer: link_layer}
  end

  # --- TEST CASE 1 ---
  test "basic VC update checking and read-after-write consistency" do
    node1 = boot_replica(:test_node_1)
    key = {"cart", :antidote_crdt_set_aw, "user_123"}

    #  destructure the 3-element tuple {:ok, results, vc} directly
    {:ok, initial_results, initial_vc} = MultinodeServer.read_objects(node1.server, [key])
    assert initial_results == [{key, []}]
    assert initial_vc == %{}

    update_1 = {key, :add, "Apple"}
    # update_objects directly returns {:ok, vc_after_write}
    {:ok, vc_after_write} = MultinodeServer.update_objects(node1.server, [update_1])
    assert vc_after_write == %{:test_node_1 => 1}

    {:ok, results_1, read_vc_1} = MultinodeServer.read_objects(node1.server, [key])
    assert results_1 == [{key, ["Apple"]}]
    assert read_vc_1 == %{:test_node_1 => 1}

    update_2 = {key, :add, "Banana"}
    {:ok, vc_after_second_write} = MultinodeServer.update_objects(node1.server, [update_2])
    assert vc_after_second_write == %{:test_node_1 => 2}

    {:ok, results_2, read_vc_2} = MultinodeServer.read_objects(node1.server, [key])
    [{^key, items}] = results_2
    assert Enum.sort(items) == ["Apple", "Banana"]
    assert read_vc_2 == %{:test_node_1 => 2}
  end

  # --- TEST CASE 2 ---
  test "two node replication and vector clock propagation" do
    node1 = boot_replica(:node_alpha)
    node2 = boot_replica(:node_beta)

    key = {"shared_set", :antidote_crdt_set_aw, "cluster_test"}

    # Verify both nodes start with empty state and empty clocks via read_objects
    {:ok, results_node1, vc_initial_node1} = MultinodeServer.read_objects(node1.server, [key])
    {:ok, results_node2, vc_initial_node2} = MultinodeServer.read_objects(node2.server, [key])
    assert results_node1 == [{key, []}]
    assert results_node2 == [{key, []}]
    assert vc_initial_node1 == %{}
    assert vc_initial_node2 == %{}

    # Execute an update on Node 1 and assert on the returned clock
    update = {key, :add, "Distributed Data"}
    {:ok, vc_node1} = MultinodeServer.update_objects(node1.server, [update])
    assert vc_node1 == %{:node_alpha => 1}

    # Asynchronously poll Node 2 until read_objects returns the replicated data and merged clock
    assert_eventually(fn ->
      {:ok, read_results, vc_node2} = MultinodeServer.read_objects(node2.server, [key])
      assert read_results == [{key, ["Distributed Data"]}]
      assert vc_node2 == %{:node_alpha => 1}
    end)

    # Execute a secondary write from Node 2 to verify bidirectional propagation
    update_beta = {key, :add, "Return Payload"}
    {:ok, vc_node2_updated} = MultinodeServer.update_objects(node2.server, [update_beta])
    assert vc_node2_updated == %{:node_alpha => 1, :node_beta => 1}

    # Poll Node 1 to ensure it absorbs Node 2's update and merges clocks cleanly
    assert_eventually(fn ->
      {:ok, final_results, final_vc} = MultinodeServer.read_objects(node1.server, [key])
      [{^key, items}] = final_results
      assert Enum.sort(items) == ["Distributed Data", "Return Payload"]
      assert final_vc == %{:node_alpha => 1, :node_beta => 1}
    end)
  end

  # --- TEST CASE 3 ---
  test "concurrent updates and causal convergence" do
    node1 = boot_replica(:node_alpha)
    node2 = boot_replica(:node_beta)

    key = {"playlist", :antidote_crdt_set_aw, "collab_album"}

    # SIMULATE NETWORK SPLIT: Pause outbound traffic on both nodes
    :ok = LinkLayer.pause(node1.link_layer)
    :ok = LinkLayer.pause(node2.link_layer)

    # Execute concurrent writes on both nodes simultaneously
    update_alpha = {key, :add, "Song A - Node 1 Track"}
    update_beta = {key, :add, "Song B - Node 2 Track"}

    {:ok, vc_alpha} = MultinodeServer.update_objects(node1.server, [update_alpha])
    {:ok, vc_beta} = MultinodeServer.update_objects(node2.server, [update_beta])

    # Assert that each node initially only stamped its own local timeline
    assert vc_alpha == %{:node_alpha => 1}
    assert vc_beta == %{:node_beta => 1}

    :ok = LinkLayer.resume(node1.link_layer)
    :ok = LinkLayer.resume(node2.link_layer)

    # 3. Asynchronously poll Node 1 until it receives Node 2's broadcast
    # Both items must be present and the clock must merge both timelines
    assert_eventually(fn ->
      {:ok, results_node1, merged_vc_1} = MultinodeServer.read_objects(node1.server, [key])
      [{^key, items_1}] = results_node1

      assert Enum.sort(items_1) == ["Song A - Node 1 Track", "Song B - Node 2 Track"]
      assert merged_vc_1 == %{:node_alpha => 1, :node_beta => 1}
    end)

    # 4. Poll Node 2 to guarantee 100% bidirectional convergence
    assert_eventually(fn ->
      {:ok, results_node2, merged_vc_2} = MultinodeServer.read_objects(node2.server, [key])
      [{^key, items_2}] = results_node2

      assert Enum.sort(items_2) == ["Song A - Node 1 Track", "Song B - Node 2 Track"]
      assert merged_vc_2 == %{:node_alpha => 1, :node_beta => 1}
    end)
  end
end
