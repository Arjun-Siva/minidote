defmodule Minidote.Application do
  @moduledoc """
  Top-level application supervisor for a single Minidote node.
  In this architecture, 1 OS Process (Erlang VM) = 1 Replica Node.
  """
  use Application
  require Logger

  @impl true
  def start(_type, _args) do
    # The replica ID is literally the Erlang node's network name (e.g., :node1@127.0.0.1)
    my_replica_id = node()

    Logger.info("==================================================")
    Logger.info("Starting Minidote Replica Node: #{my_replica_id}")
    Logger.info("==================================================")

    # Shared references passed down to static workers
    shared_opts = [
      replica_id: my_replica_id,
      link_layer_pid: Minidote.LinkLayer,
      server_pid: Minidote.MultinodeServer
    ]

    children = [
      # 1. Network routing and :pg group management
      {Minidote.LinkLayer, name: Minidote.LinkLayer},

      # 2. Storage Engine (Boots first to open DETS tables)
      {Minidote.StorageEngine, [replica_id: my_replica_id]},

      # 3. Multinode Server (Hydrates memory state from StorageEngine)
      {Minidote.MultinodeServer, [replica_id: my_replica_id]},

      # 4. Broadcast Layer (Adopts VC, registers process name, monitors kernel nodes)
      {Minidote.Broadcast, shared_opts},

      # 5. Background bootstrapper (DIALS OUT LAST: safe because all receivers are live)
      %{
        id: Minidote.Cluster,
        start: {Task, :start_link, [fn -> Minidote.Cluster.connect() end]},
        restart: :temporary
      }
    ]

    opts = [strategy: :rest_for_one, name: Minidote.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
