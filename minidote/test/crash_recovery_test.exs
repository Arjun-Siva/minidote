defmodule CrashRecoveryTest do
  @moduledoc """
  Verifies state recovery operation by simulating crashes and checking state across nodes.
  """

  use ExUnit.Case, async: false

  @valid_key {"key_1", :antidote_crdt_set_aw, "user"}

  # defp all_minidote_processes do
  #   Registry.select(
  #     Minidote.ReplicaRegistry,
  #     [
  #       {
  #         {:"$1", :"$2", :"$3"},
  #         [],
  #         [{{:"$1", :"$2", :"$3"}}]
  #       }
  #     ]
  #   )
  # end

  defp process_ids_for_replica(replica_id) do
    Registry.select(
      Minidote.ReplicaRegistry,
      [
        {
          # pattern match filtering
          {{:_, replica_id}, :"$2", :_},
          [],
          # shape into list of pids for later loop
          [:"$2"]
        }
      ]
    )
  end

  defp is_apple_in_objects(replica_id) do
    {:ok, result} = Minidote.read_objects([@valid_key], replica: replica_id)
    Enum.any?(result, fn {_key, values} -> "Apple" in values end)
  end

  test "stateful node crashes and recovers state" do
    # start replica
    Minidote.start_replica(:beta_node)
    Process.sleep(10)
    assert not is_apple_in_objects(:beta_node), "starting state already has expected object"

    # set values
    Minidote.update_objects([{@valid_key, :add, "Apple"}])
    # wait for update propagation
    Process.sleep(10)
    assert is_apple_in_objects(:beta_node), "initial setter update call didn't work"

    {:ok, state_before_crash} = Minidote.read_objects([@valid_key], replica: :beta_node)
    IO.inspect(state_before_crash)
    # simulate crash
    for pid <- process_ids_for_replica(:beta_node), do: Process.exit(pid, :kill)
    # give time so supervisor can revive replica
    Process.sleep(10)

    # confirm replica revival
    assert :beta_node in Minidote.active_replicas(), "replica not revived after simulated crash"

    {:ok, state_after_crash} = Minidote.read_objects([@valid_key], replica: :beta_node)
    IO.inspect(state_after_crash)
    assert is_apple_in_objects(:beta_node), "expected value not restored"
  end
end
