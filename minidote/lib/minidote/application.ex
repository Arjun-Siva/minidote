defmodule Minidote.Application do
  @moduledoc false
  use Application
  require Logger

  @impl true
  def start(_type, _args) do
    Logger.notice("#{node()}: starting minidote (single-node)")

    children = [
      # The default store used by the top-level `Minidote` API.
      {Minidote.Server, name: Minidote.Server, replica_id: node()}
    ]

    Supervisor.start_link(children, strategy: :one_for_one, name: Minidote.Supervisor)
  end
end
