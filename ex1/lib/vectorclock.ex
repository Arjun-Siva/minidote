defmodule Vectorclock do
  def new() do
    %{}
  end

  def increment(vc, p) do
    Map.update(vc, p, 1, fn existing_value -> existing_value + 1 end)
  end

  def get(vc, p) do
    Map.get(vc, p, 0)
  end

  def leq?(vc1, vc2) do
    (Map.keys(vc1) ++ Map.keys(vc2))
    |> Enum.uniq()
    |> Enum.all?(fn k -> get(vc1, k) <= get(vc2, k) end)
  end

  def merge(vc1, vc2) do
    Map.merge(vc1, vc2, fn _k, v1, v2 -> max(v1, v2) end)
  end

  def equal?(vc1, vc2) do
    (Map.keys(vc1) ++ Map.keys(vc2))
    |> Enum.uniq()
    |> Enum.all?(fn k -> get(vc1, k) === get(vc2, k) end)
  end
end
