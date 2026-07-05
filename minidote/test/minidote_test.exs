defmodule MinidoteTest do
  use ExUnit.Case
  doctest Minidote

  test "greets the world" do
    assert Minidote.hello() == :world
  end
end
