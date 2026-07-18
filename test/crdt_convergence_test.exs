defmodule CrdtSim do
  @moduledoc """
  A tiny multi-replica CRDT simulator, modelled on Antidote's
  `crdt_properties.erl` (`apps/antidote_crdt/test`).

  Three replicas each hold a CRDT state plus a vector clock, the list of
  operations they originated, and the effects they produced. A test is a list of
  steps:

    * `{:exec, replica, op}`: run `downstream/3` + `update/3` locally and record
      the operation and its effect, stamped with the replica's (incremented) clock;
    * `{:pull, source, target}`: deliver from `source` to `target` the next
      effect that is not yet delivered and whose causal dependencies are already
      present at `target` (causal delivery).

  """
  alias Minidote.VectorClock, as: VC

  @replicas [:dc1, :dc2, :dc3]

  def replicas, do: @replicas

  def init(type) do
    Map.new(@replicas, fn r ->
      {r, %{state: :antidote_crdt.new(type), clock: VC.new(), ops: [], effects: []}}
    end)
  end

  def run(type, steps), do: Enum.reduce(steps, init(type), &step(type, &1, &2))

  defp step(type, {:exec, replica, op}, state) do
    rs = state[replica]
    {:ok, effect} = :antidote_crdt.downstream(type, op, rs.state)
    {:ok, new_crdt} = :antidote_crdt.update(type, effect, rs.state)
    clock = VC.increment(rs.clock, replica)

    Map.put(state, replica, %{
      rs
      | state: new_crdt,
        clock: clock,
        ops: rs.ops ++ [{clock, op}],
        effects: rs.effects ++ [{clock, effect}]
    })
  end

  defp step(type, {:pull, source, target}, state) do
    src = state[source]
    tgt = state[target]

    ready =
      Enum.filter(src.effects, fn {clock, _eff} ->
        # not already delivered, but all dependencies (other than source's own) are
        not VC.leq(clock, tgt.clock) and VC.leq(Map.put(clock, source, 0), tgt.clock)
      end)

    case ready do
      [] ->
        state

      [{clock, effect} | _] ->
        {:ok, new_crdt} = :antidote_crdt.update(type, effect, tgt.state)

        Map.put(state, target, %{
          tgt
          | state: new_crdt,
            clock: Map.put(tgt.clock, source, VC.get(clock, source))
        })
    end
  end

  @doc "Deliver every pending effect to every replica (fixpoint of pulls)."
  def deliver_all(state, type) do
    pairs = for s <- @replicas, t <- @replicas, s != t, do: {s, t}

    Enum.reduce_while(1..10_000, state, fn _, st ->
      st2 = Enum.reduce(pairs, st, fn {s, t}, acc -> step(type, {:pull, s, t}, acc) end)
      if st2 == st, do: {:halt, st2}, else: {:cont, st2}
    end)
  end

  @doc "The value each replica currently shows (lists sorted for comparison)."
  def values(type, state),
    do: Enum.map(@replicas, fn r -> norm(:antidote_crdt.value(type, state[r].state)) end)

  @doc "Operations visible at `replica` (clock ≤ replica clock)"
  def visible_ops(state, replica) do
    rclock = state[replica].clock

    for r <- @replicas, {clock, op} <- state[r].ops, VC.leq(clock, rclock), do: {clock, op}
  end

  def norm(v) when is_list(v), do: Enum.sort(v)
  def norm(v), do: v
end

defmodule CrdtConvergenceTest do
  @moduledoc "Convergence / spec-conformance tests, in the style of Antidote's crdt_properties."
  use ExUnit.Case, async: true

  alias Minidote.VectorClock, as: VC

  # reference specs 

  defp spec_counter_pn(ops) do
    Enum.reduce(ops, 0, fn
      {_c, {:increment, x}}, acc -> acc + x
      {_c, {:decrement, x}}, acc -> acc - x
    end)
  end

  # add-wins: x is present iff some add(x) has no remove(x) that causally follows it
  defp spec_set_aw(ops) do
    for {add_c, {:add, x}} <- ops,
        not Enum.any?(ops, fn {rem_c, op} -> op == {:remove, x} and VC.leq(add_c, rem_c) end),
        uniq: true,
        do: x
  end

  defp assert_spec(type, spec_fun, state) do
    for r <- CrdtSim.replicas() do
      expected = CrdtSim.norm(spec_fun.(CrdtSim.visible_ops(state, r)))
      actual = CrdtSim.norm(:antidote_crdt.value(type, state[r].state))
      assert actual == expected, "replica #{r}: expected #{inspect(expected)}, got #{inspect(actual)}"
    end
  end

  defp assert_converged(type, state) do
    [v | _] = vals = CrdtSim.values(type, state)
    assert Enum.all?(vals, &(&1 == v)), "replicas diverged: #{inspect(vals)}"
  end

  test "PN-counter: concurrent inc/dec on three replicas converge to the sum and match spec" do
    type = :antidote_crdt_counter_pn

    steps = [
      {:exec, :dc1, {:increment, 10}},
      {:exec, :dc2, {:decrement, 3}},
      {:exec, :dc3, {:increment, 5}},
      {:exec, :dc1, {:increment, 1}}
    ]

    state = CrdtSim.run(type, steps)
    assert_spec(type, &spec_counter_pn/1, state)

    converged = CrdtSim.deliver_all(state, type)
    assert_converged(type, converged)
    assert CrdtSim.values(type, converged) |> hd() == 13
    assert_spec(type, &spec_counter_pn/1, converged)
  end

  test "add-wins set: a concurrent re-add survives a remove (add wins) and converges" do
    type = :antidote_crdt_set_aw

    steps = [
      {:exec, :dc1, {:add, "a"}},
      {:pull, :dc1, :dc2},
      # dc2 removes the "a" it observed; dc1 concurrently re-adds "a"
      {:exec, :dc2, {:remove, "a"}},
      {:exec, :dc1, {:add, "a"}}
    ]

    state = CrdtSim.run(type, steps)
    assert_spec(type, &spec_set_aw/1, state)

    converged = CrdtSim.deliver_all(state, type)
    assert_converged(type, converged)
    # add wins: "a" is still present everywhere
    assert CrdtSim.values(type, converged) |> hd() == ["a"]
    assert_spec(type, &spec_set_aw/1, converged)
  end

  test "add-wins set: a remove that causally follows the only add wins" do
    type = :antidote_crdt_set_aw

    steps = [
      {:exec, :dc1, {:add, "x"}},
      {:pull, :dc1, :dc2},
      {:exec, :dc2, {:remove, "x"}}
    ]

    converged = CrdtSim.run(type, steps) |> CrdtSim.deliver_all(type)
    assert_converged(type, converged)
    assert CrdtSim.values(type, converged) |> hd() == []
    assert_spec(type, &spec_set_aw/1, converged)
  end

  test "multi-value register: concurrent assigns keep both values, then converge" do
    type = :antidote_crdt_register_mv

    steps = [
      {:exec, :dc1, {:assign, :a}},
      {:exec, :dc2, {:assign, :b}}
    ]

    converged = CrdtSim.run(type, steps) |> CrdtSim.deliver_all(type)
    assert_converged(type, converged)
    assert CrdtSim.values(type, converged) |> hd() == [:a, :b]
  end

  test "enable-wins flag: concurrent enable beats disable, then converge" do
    type = :antidote_crdt_flag_ew

    steps = [
      {:exec, :dc1, {:enable, {}}},
      {:pull, :dc1, :dc2},
      {:exec, :dc2, {:disable, {}}},
      {:exec, :dc1, {:enable, {}}}
    ]

    converged = CrdtSim.run(type, steps) |> CrdtSim.deliver_all(type)
    assert_converged(type, converged)
    assert CrdtSim.values(type, converged) |> hd() == true
  end
end
