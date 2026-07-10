defmodule CrdtUsage do
  @moduledoc """
  run with

     mix test/crdt_usage_test.exs
  """
  use ExUnit.Case, async: true

  test "add-wins set: ..." do
    IO.inspect("crdt value of crdt set:")
    # supports add, add_all, remove, remove_all, reset (check source)
    crdt_laptop = :antidote_crdt.new(:antidote_crdt_set_aw)
    crdt_pc = :antidote_crdt.new(:antidote_crdt_set_aw)

    # things happen locally at laptop1
    {:ok, effect_laptop_1} =
      :antidote_crdt.downstream(:antidote_crdt_set_aw, {:add, :my_item_1}, crdt_laptop)

    # effect_laptop_1 is being sent to pc, but stuck

    {:ok, effect_pc_1} =
      :antidote_crdt.downstream(:antidote_crdt_set_aw, {:add, :my_item_1}, crdt_pc)

    {:ok, new_crdt_pc} = :antidote_crdt.update(:antidote_crdt_set_aw, effect_pc_1, crdt_pc)

    {:ok, effect_pc_2} =
      :antidote_crdt.downstream(:antidote_crdt_set_aw, {:remove, :my_item_1}, new_crdt_pc)

    # TODO understand and fix this
    {:ok, _new_new_crdt_pc} =
      :antidote_crdt.update(:antidote_crdt_set_aw, effect_pc_2, new_crdt_pc)

    # What order must the effects arrive at laptop 1?
    {:ok, new_crdt_laptop} =
      :antidote_crdt.update(:antidote_crdt_set_aw, effect_pc_1, crdt_laptop)

    {:ok, new_new_crdt_laptop} =
      :antidote_crdt.update(:antidote_crdt_set_aw, effect_pc_2, new_crdt_laptop)

    {:ok, new_new_new_crdt_laptop} =
      :antidote_crdt.update(:antidote_crdt_set_aw, effect_laptop_1, new_new_crdt_laptop)

    IO.inspect("Final value:")
    IO.inspect(:antidote_crdt.value(:antidote_crdt_set_aw, new_new_new_crdt_laptop))
  end

  test "multi-valued register: ..." do
    IO.inspect("crdt value of crdt mvr:")
    mycrdt1 = :antidote_crdt.new(:antidote_crdt_register_mv)
    mycrdt2 = :antidote_crdt.new(:antidote_crdt_register_mv)
    # supports assign, reset (check source)

    # compute concurrent changes
    {:ok, effect1} = :antidote_crdt.downstream(:antidote_crdt_register_mv, {:assign, 7}, mycrdt2)
    {:ok, effect2} = :antidote_crdt.downstream(:antidote_crdt_register_mv, {:assign, 3}, mycrdt1)

    # apply changes (on one node)
    {:ok, new_mycrdt1} = :antidote_crdt.update(:antidote_crdt_register_mv, effect1, mycrdt1)

    {:ok, new_new_mycrdt1} =
      :antidote_crdt.update(:antidote_crdt_register_mv, effect2, new_mycrdt1)

    # value @ node1
    IO.inspect(:antidote_crdt.value(:antidote_crdt_register_mv, new_new_mycrdt1))

    # CONFLICT RESOLUTION vvvv SERVER/USER PICKS
    {:ok, effect3} =
      :antidote_crdt.downstream(:antidote_crdt_register_mv, {:assign, 3}, new_new_mycrdt1)

    {:ok, new_new_new_mycrdt1} =
      :antidote_crdt.update(:antidote_crdt_register_mv, effect3, new_new_mycrdt1)

    # value @ node1
    IO.inspect(:antidote_crdt.value(:antidote_crdt_register_mv, new_new_new_mycrdt1))

    true
  end
end
