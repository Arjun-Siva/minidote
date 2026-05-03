defmodule VectorclockTest do
  use ExUnit.Case

  test "monotonic increase" do
    vc1 = Vectorclock.new()
    vc2 = Vectorclock.new()

    vc1 = Vectorclock.increment(vc1, :p1)
    vc1 = Vectorclock.increment(vc1, :p1)
    vc1 = Vectorclock.increment(vc1, :p1)
    vc1 = Vectorclock.increment(vc1, :p2)
    vc1 = Vectorclock.increment(vc1, :p2)
    # [3, 2]

    vc2 = Vectorclock.increment(vc2, :p1)
    vc2 = Vectorclock.increment(vc2, :p2)
    vc2 = Vectorclock.increment(vc2, :p2)
    # [1, 2]

    assert Vectorclock.leq?(vc1, Vectorclock.increment(vc1, :p2)) === true

    # [3, 2] <= [1, 2]
    assert Vectorclock.merge(vc1, vc2)
           |> Vectorclock.leq?(vc2) === false
  end

  test "commutativity of merge" do
    vc1 = %{p1: 2}
    vc2 = %{}
    vc3 = %{p2: 2, p3: 1}

    assert Vectorclock.merge(vc1, vc2)
           |> Vectorclock.equal?(Vectorclock.merge(vc2, vc1)) === true

    assert Vectorclock.merge(vc1, vc3)
           |> Vectorclock.equal?(Vectorclock.merge(vc3, vc1)) === true
  end

  test "new clocks are equal" do
    vc1 = Vectorclock.new()
    vc2 = Vectorclock.new()
    vc3 = Vectorclock.new()

    assert Vectorclock.equal?(vc1, vc2) == true
    assert Vectorclock.equal?(vc3, vc2) == true
  end
end
