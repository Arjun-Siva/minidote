defmodule Minidote.LinkLayer do
  @moduledoc """
  Linklayer sits at the bottom of the network stack
  Wraps Erlang's `:pg` and manages membership
  """
  use GenServer

  @default_group :minidote_replicas

  @type state :: %{
          group: atom(),
          status: atom()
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

  ## Test helpers to simulate delay

  @doc "Pauses outbound network traffic, buffering all outgoing envelopes."
  def pause(ll) do
    GenServer.call(ll, :pause)
  end

  @doc "Resumes network traffic and immediately delivers all buffered envelopes."
  def resume(ll) do
    GenServer.call(ll, :resume)
  end

  ## GenServer Callbacks

  @impl true
  def init(opts) do
    group = Keyword.get(opts, :group, @default_group)
    _ = :pg.start_link()
    {:ok, %{group: group, status: :active, buffer: []}}
  end

  @impl true
  def handle_call({:register, receiver}, _from, state) do
    :ok = :pg.join(state.group, receiver)
    {:reply, :ok, state}
  end

  # --- Add Pause / Resume Callbacks ---
  @impl true
  def handle_call(:pause, _from, state) do
    {:reply, :ok, %{state | status: :paused}}
  end

  @impl true
  def handle_call(:resume, _from, state) do
    # Flush all buffered messages to their intended targets
    Enum.each(Enum.reverse(state.buffer), fn {data, target} ->
      Minidote.Broadcast.deliver(target, data)
    end)

    {:reply, :ok, %{state | status: :active, buffer: []}}
  end

  @impl true
  def handle_call({:send, data, target}, _from, state) do
    # Dispatches the envelope to the target Broadcast process mailbox
    case state.status do
      :active ->
        Minidote.Broadcast.deliver(target, data)
        {:reply, :ok, state}

      :paused ->
        # Queue the transmission for later release
        {:reply, :ok, %{state | buffer: [{data, target} | state.buffer]}}
    end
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
    # In BEAM distribution, {process_name, node_name} automatically routes
    # over the TCP/IP network to the named GenServer on that specific machine.
    remote_target = {Minidote.Broadcast, target_replica_id}

    # We use GenServer.cast directly to the remote tuple
    GenServer.cast(remote_target, msg)

    {:noreply, state}
  end
end
