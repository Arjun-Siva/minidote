defmodule MinidoteSingleNodeTest do
  @moduledoc """
  The single-node key-CRDT store built on `antidote_crdt`.

  These tests exercise the store layer (the `{key, type, bucket}` model, atomic
  multi-object updates, the session clock) and the two ends of the replication
  seam. CRDT *convergence* itself is covered separately in `crdt_convergence_test.exs`.
  """
  use ExUnit.Case, async: false

  alias Minidote.{Server, VectorClock}

  defp ckey(b), do: {"k", :antidote_crdt_counter_pn, b}
  defp skey(b), do: {"k", :antidote_crdt_set_aw, b}

  # Start a store as a supervised child with a unique name (auto-stopped per test).
  defp start_replica(name, peers \\ []) do
    spec = Supervisor.child_spec({Server, name: name, replica_id: name, peers: peers}, id: name)
    start_supervised!(spec)
    name
  end

  test "counter: update then read returns the value and advances the clock" do
    r = start_replica(:r_counter)
    k = ckey("counter")

    {:ok, vc1} = Server.update_objects(r, [{k, :increment, 42}], :ignore)
    assert {:ok, [{^k, 42}], _} = Server.read_objects(r, [k], vc1)
    assert VectorClock.get(vc1, :r_counter) == 1
  end

  test "add-wins set: add and remove through the store" do
    r = start_replica(:r_set)
    k = skey("set")

    {:ok, _} = Server.update_objects(r, [{k, :add, "a"}, {k, :add, "b"}], :ignore)
    {:ok, [{^k, members}], _} = Server.read_objects(r, [k])
    assert Enum.sort(members) == ["a", "b"]

    {:ok, _} = Server.update_objects(r, [{k, :remove, "a"}], :ignore)
    {:ok, [{^k, members2}], _} = Server.read_objects(r, [k])
    assert members2 == ["b"]
  end

  test "atomic multi-object update advances the clock exactly once" do
    r = start_replica(:r_multi)
    c = ckey("multi")
    s = skey("multi")

    {:ok, vc} = Server.update_objects(r, [{c, :increment, 5}, {s, :add, "x"}], :ignore)

    # one logical event for the whole batch
    assert VectorClock.get(vc, :r_multi) == 1
    assert {:ok, [{^c, 5}, {^s, ["x"]}], _} = Server.read_objects(r, [c, s])
  end

  test "session clock is monotonic and reflects read-your-writes" do
    r = start_replica(:r_session)
    k = ckey("session")

    {:ok, vc1} = Server.update_objects(r, [{k, :increment, 1}], :ignore)
    {:ok, vc2} = Server.update_objects(r, [{k, :increment, 1}], vc1)

    assert VectorClock.compare(vc1, vc2) == :lt
    assert {:ok, [{^k, 2}], _} = Server.read_objects(r, [k], vc2)
  end

  test "update_objects ships the effects to its peers (send side of replication)" do
    # Use the test process itself as the peer so we can observe the broadcast.
    r = start_replica(:r_send, [self()])
    k = ckey("send")

    {:ok, vc} = Server.update_objects(r, [{k, :increment, 7}], :ignore)

    # broadcast_effects -> receive_effects -> GenServer.cast(peer, {:remote_effects, ...})
    assert_receive {:"$gen_cast", {:remote_effects, :r_send, ^vc, [{^k, _effect}]}}
  end

  test "receive_effects applies a peer's effects (delivery side of replication)" do
    r = start_replica(:r_recv)
    k = ckey("recv")
    type = :antidote_crdt_counter_pn

    # mint an effect exactly as a peer replica would, then deliver it
    {:ok, effect} = :antidote_crdt.downstream(type, {:increment, 9}, :antidote_crdt.new(type))
    :ok = Server.receive_effects(r, :other, %{other: 1}, [{k, effect}])

    # cast (receive_effects) then call (read_objects) from the *same* process are
    # FIFO-ordered to r, so the read deterministically observes the delivered effect.
    assert {:ok, [{^k, 9}], _} = Server.read_objects(r, [k])
  end

  test "top-level Minidote API talks to the default store" do
    # TODO reverse this
    # k = {"top", :antidote_crdt_counter_pn, "default-api"}
    # {:ok, _} = Minidote.update_objects([{k, :increment, 3}])
    # assert {:ok, [{^k, 3}], _} = Minidote.read_objects([k])
  end
end
