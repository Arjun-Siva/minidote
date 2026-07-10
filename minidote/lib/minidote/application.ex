defmodule Minidote.Application do
  @moduledoc false
  use Application
  require Logger

  @impl true
  def start(_type, _args) do
    Persistence.open()
    Logger.notice("#{node()}: starting minidote (multi-node)")

    children = [
      # Local process discovery registry
      {Registry, keys: :unique, name: Minidote.ReplicaRegistry},

      # Shared link layer
      Minidote.LinkLayer,

      # Dynamic supervisor for replica stacks
      Minidote.ReplicaSupervisor
    ]

    opts = [strategy: :one_for_one, name: Minidote.Supervisor]
    {:ok, sup_pid} = Supervisor.start_link(children, opts)

    # Boot initial default replicas if configured (defaults to [:default_node])
    initial_replicas = Application.get_env(:minidote, :initial_replicas, [:default_node])
    Enum.each(initial_replicas, &Minidote.start_replica/1)

    {:ok, sup_pid}
  end

  @impl true
  def stop(_state) do
    Persistence.close()
    :ok
  end
end
