defmodule Warmup do
  def add(x, y) do
    x + y
  end

  def minimum(x, y) do
    cond do
      x < y -> x
      true -> y
    end
  end

  def swap({x, y}) do
    {y, x}
  end

  def swap(tuple) do
    # this is ugly, use pipes
    head = elem(tuple, 0)
    tail = elem(tuple, tuple_size(tuple) - 1)
    headless = Tuple.delete_at(tuple, 0)
    tailless = Tuple.delete_at(headless, tuple_size(headless) - 1)

    with_tail = Tuple.insert_at(tailless, tuple_size(tailless), head)
    Tuple.insert_at(with_tail, 0, tail)
  end

  def only_integers?(list) do
    not_ints =
      for x <- list, !is_integer(x) do
        x
      end

    length(not_ints) == 0
  end

  def delete(key_to_delete, list_of_pairs) do
    delete_pairs(key_to_delete, list_of_pairs, [], false)
  end

  defp delete_pairs(_key, [], acc, true) do
    {:ok, Enum.reverse(acc)}
  end

  defp delete_pairs(_key, [], _acc, false) do
    :noop
  end

  defp delete_pairs(key, [{k, v} | rem], acc, deleted?) do
    if k == key do
      delete_pairs(key, rem, acc, true)
    else
      delete_pairs(key, rem, [{k, v} | acc], deleted?)
    end
  end

  # Higher order functions
  def positive(list) do
    Enum.filter(list, fn x -> x >= 0 end)
  end

  def all_positive?(list) do
    Enum.all?(list, fn x -> x >= 0 end)
  end

  def values(list) do
    Enum.map(list, fn {_k, v} -> v end)
  end

  def list_min(list) do
    List.foldl(list, :infinity, fn x, acc -> minimum(x, acc) end)
  end
end
