defmodule Minidote.VectorClock do
  @moduledoc """
  A minimal vector clock used as the `clock()` returned by the Minidote API.

  A vector clock maps an *actor* (here: a replica id) to a monotonically
  increasing counter. It captures the causal past of an event: `vc[a] = n`
  means "n updates originating at replica `a` are reflected in this state".

  For the **single-node** solution the vector clock is almost trivial — there is
  only one actor — but we still use it so that the API shape (`{:ok, value,
  clock}` / `{:ok, clock}`) and the session-guarantee bookkeeping already match
  what the distributed final project needs. The interesting use (`leq/2` to
  decide whether a request's dependencies are satisfied, `merge/2` on delivery)
  is exercised by the causal-broadcast layer you build in the project.
  """

  @type actor :: term()
  @type t :: %{optional(actor()) => non_neg_integer()}

  @spec new() :: t()
  def new(), do: %{}

  @doc "Counter for `actor` (0 if the actor is absent)."
  @spec get(t(), actor()) :: non_neg_integer()
  def get(vc, actor), do: Map.get(vc, actor, 0)

  @doc "Increment the counter for `actor` by one."
  @spec increment(t(), actor()) :: t()
  def increment(vc, actor), do: Map.update(vc, actor, 1, &(&1 + 1))

  @doc """
  Pointwise `<=`: true iff every component of `vc1` is `<=` the corresponding
  component of `vc2`. This is the "happened-before-or-equal" test on clocks.
  """
  @spec leq(t(), t()) :: boolean()
  def leq(vc1, vc2) do
    Enum.all?(vc1, fn {actor, n} -> n <= get(vc2, actor) end)
  end

  @doc "Pointwise maximum — the join of two clocks (used when delivering remote updates)."
  @spec merge(t(), t()) :: t()
  def merge(vc1, vc2) do
    Map.merge(vc1, vc2, fn _actor, n1, n2 -> max(n1, n2) end)
  end

  @doc """
  Compare two clocks: `:eq`, `:lt`, `:gt`, or `:concurrent`.
  Handy for tests and for reasoning about concurrency.
  """
  @spec compare(t(), t()) :: :eq | :lt | :gt | :concurrent
  def compare(vc1, vc2) do
    case {leq(vc1, vc2), leq(vc2, vc1)} do
      {true, true} -> :eq
      {true, false} -> :lt
      {false, true} -> :gt
      {false, false} -> :concurrent
    end
  end
end
