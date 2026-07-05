defmodule Minidote do
  @moduledoc """
  Public API of the Minidote key-CRDT store.

  An object is addressed by a `{key, type, bucket}` triple, 
  where `type` is an `antidote_crdt` type (e.g. `:antidote_crdt_counter_pn`). 
  These functions talk to the default store started by `Minidote.Application`
  """

  @type key :: {binary(), :antidote_crdt.typ(), binary()}
  @type clock :: Minidote.Server.clock()

  @doc "The default store registered by the application."
  @spec default_server() :: GenServer.server()
  def default_server(), do: Minidote.Server

  @spec read_objects([key()], clock() | :ignore) ::
          {:ok, [{key(), any()}], clock()} | {:error, any()}
  def read_objects(objects, clock \\ :ignore) do
    Minidote.Server.read_objects(default_server(), objects, clock)
  end

  @spec update_objects([{key(), atom(), any()}], clock() | :ignore) ::
          {:ok, clock()} | {:error, any()}
  def update_objects(updates, clock \\ :ignore) do
    Minidote.Server.update_objects(default_server(), updates, clock)
  end
end
