defmodule Minidote.LinkLayer do
  @moduledoc """
  Linklayer sits at the bottom of the network stack
  Wraps Erlang's `:pg` and manages membership
  """
  use GenServer

  @default_group :minidote_replicas

  @type state :: %{
          group: atom()
        }

  @doc """
  Starts the LinkLayer GenServer.

  Options:
    * `:name` - Registered name (defaults to `Minidote.LinkLayer`)
    * `:group` - The :pg group name to join (defaults to `:minidote_replicas`)
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @doc """
  Registers a local Broadcast process into the distributed :pg group
  """
  @spec register(GenServer.server()) :: :ok
  def register(ll) do
    GenServer.call(ll, {:register, self()})
  end

  @doc """
  Transmits an envelope to a remote Broadcast process
  """
  @spec send(GenServer.server(), any(), pid()) :: :ok
  def send(ll, data, target) do
    GenServer.call(ll, {:send, data, target})
  end

  @doc """
  Sends a protocol control message (like sync pings/pongs) to a specific target replica's broadcast layer
  """
  def send_async_protocol_msg(ll, msg, target_replica_id) do
    GenServer.cast(ll, {:send_protocol, msg, target_replica_id})
  end

  @doc """
  Returns all member Broadcast PIDs currently registered across the cluster
  """
  @spec all_nodes(GenServer.server()) :: [pid()]
  def all_nodes(ll) do
    GenServer.call(ll, :all_nodes)
  end

  @doc """
  Returns all member Broadcast PIDs except the local registered receiver
  """
  @spec other_nodes(GenServer.server()) :: [pid()]
  def other_nodes(ll) do
    GenServer.call(ll, {:other_nodes, self()})
  end

  ## GenServer Callbacks

  @impl true
  def init(opts) do
    group = Keyword.get(opts, :group, @default_group)
    _ = :pg.start_link()
    {:ok, %{group: group}}
  end

  @impl true
  def handle_call({:register, receiver}, _from, state) do
    :ok = :pg.join(state.group, receiver)
    {:reply, :ok, state}
  end

  @impl true
  def handle_call({:send, data, target}, _from, state) do
    # Dispatches the envelope to the target Broadcast process mailbox
    # send(target, {:link_layer_msg, data})
    Minidote.Broadcast.deliver(target, data)
    {:reply, :ok, state}
  end

  @impl true
  def handle_call(:all_nodes, _from, state) do
    {:reply, :pg.get_members(state.group), state}
  end

  @impl true
  def handle_call({:other_nodes, caller_broadcast_pid}, _from, state) do
    peers =
      :pg.get_members(state.group)
      |> Enum.reject(&(&1 == caller_broadcast_pid))

    {:reply, peers, state}
  end

  @impl true
  def handle_cast({:send_protocol, msg, target_replica_id}, state) do
    # Look up the target's Broadcast PID via the Registry
    case Registry.lookup(Minidote.ReplicaRegistry, {:broadcast, target_replica_id}) do
      [{target_pid, _}] ->
        # Send the control message directly to the target's GenServer mailbox
        Minidote.Broadcast.deliver_protocol_msg(target_pid, msg)

      [] ->
        # Node might be offline, drop the message (simulating network reality!)
        :ok
    end

    {:noreply, state}
  end
end
