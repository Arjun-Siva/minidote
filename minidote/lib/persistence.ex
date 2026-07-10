defmodule Persistence do
  @moduledoc """
  A plain persistence module combining :dets and :disk_log.
  Provides simple read(key) and write(key, object) methods.
  """

  @dets_table :minidote_dets
  @disk_log_name :minidote_wal

  @dets_path ~c"data/storage.dets"
  @disk_log_path ~c"data/storage.wal"

  @doc """
  Initializes both storage engines. Call this on application startup.
  """
  def open do
    File.mkdir_p!("data")

    # 1. Open DETS for structured key-value lookups
    {:ok, _dets} =
      :dets.open_file(
        @dets_table,
        type: :set,
        file: @dets_path
      )

    # 2. Open disk_log for fast, safe sequential append-only writes
    log_result =
      :disk_log.open(
        name: @disk_log_name,
        file: @disk_log_path,
        # Writes to a single file until explicitly wrapped or closed
        type: :halt
      )

    case log_result do
      {:ok, _log} ->
        :ok

      # if it was repaired successfully, should be ok
      {
        :repaired,
        :minidote_wal,
        {:recovered, 0},
        {:badbytes, 0}
      } ->
        :ok

      other ->
        raise other
    end
  end

  @doc """
  Safely flushes and closes both engines.
  """
  def close do
    :disk_log.close(@disk_log_name)
    :dets.close(@dets_table)
  end

  @doc """
  Writes ANY object to persistence.
  Appends to the disk_log first, then updates the DETS index.
  """
  def write(key, object) do
    # serialize for storage
    binary_data = :erlang.term_to_binary(object)
    log_entry = {key, binary_data}

    # disk_log = fast append
    log_result = :disk_log.log(@disk_log_name, log_entry)

    case log_result do
      :ok ->
        # instantly queriable after
        dets_result = :dets.insert(@dets_table, log_entry)

        case dets_result do
          :ok -> :ok
          {:error, reason} -> {:error, reason}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  def delete(key) do
    tombstone = {key, :deleted}

    case :disk_log.log(@disk_log_name, tombstone) do
      :ok ->
        case :dets.delete(@dets_table, key) do
          :ok -> :ok
          {:error, reason} -> {:error, reason}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Reads an object from persistence using its key. Looks straight into DETS.
  """
  def read(key) do
    result = :dets.lookup(@dets_table, key)

    case result do
      [{^key, binary_data}] ->
        deserialized_elixir_object = :erlang.binary_to_term(binary_data)
        {:ok, deserialized_elixir_object}

      [] ->
        {:error, :not_found}

      {:error, reason} ->
        {:error, reason}
    end
  end
end
