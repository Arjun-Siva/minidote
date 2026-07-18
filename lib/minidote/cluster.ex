defmodule Minidote.Cluster do
  @moduledoc """
  Automatic `Node.connect/1` via `MINIDOTE_NODES` environment variable,
  retrying until every peer is reachable.

  Assumes `:pg`-based `LinkLayer`

  `MINIDOTE_NODES` is a comma-separated list of node names, e.g.

      MINIDOTE_NODES=minidote2@127.0.0.1,minidote3@127.0.0.1
  """
  require Logger

  @initial_backoff 500
  @max_backoff 5_000

  @spec connect() :: :ok
  def connect do
    cond do
      node() == :nonode@nohost ->
        Logger.warning(
          "Minidote.Cluster: distribution is not started (node is :nonode@nohost). " <>
            "Start the VM with --name/--sname and --cookie to form a cluster."
        )

      true ->
        case peers() do
          [] ->
            Logger.notice("#{node()}: MINIDOTE_NODES is empty, running as a single node")

          peers ->
            Logger.notice("#{node()}: connecting to peers #{inspect(peers)}")
            try_connect(peers, @initial_backoff)
        end
    end

    :ok
  end

  @spec peers() :: [node()]
  def peers do
    (System.get_env("MINIDOTE_NODES") || "")
    |> String.split(",", trim: true)
    |> Enum.map(&(&1 |> String.trim() |> String.to_atom()))
    |> Enum.reject(&(&1 == node()))
  end

  @spec connected() :: [node()]
  def connected, do: Node.list()

  defp try_connect([], __backoff), do: :ok

  defp try_connect(pending, backoff) do
    {connected, remaining} = Enum.split_with(pending, &(Node.connect(&1) == true))
    for peer <- connected, do: Logger.notice("#{node()}: connected to #{peer}")

    case remaining do
      [] ->
        Logger.notice("#{node()}: connected to all configured peers")

      _ ->
        # Logger.notice(
        #   "#{node()}: waiting for #{length(remaining)} peer(s): #{inspect(remaining)}"
        # )

        Process.sleep(backoff)
        try_connect(remaining, min(2 * backoff, @max_backoff))
    end
  end
end
