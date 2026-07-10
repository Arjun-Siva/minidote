defmodule PersistenceTest do
  @moduledoc """
  Verifies persistence operation of writing, deleting and updating.
  """

  use ExUnit.Case, async: true

  test "write then read" do
    key = "persistence_write_test_key"
    data = [{"Apple"}]
    Persistence.delete(key)

    assert Persistence.read(key) == {:error, :not_found},
           "starting state already has expected object"

    Persistence.write(key, data)
    {:ok, output} = Persistence.read(key)
    assert output == data, "unexpected readout: " <> inspect(output)
  end

  test "delete works" do
    key = "persistence_delete_test_key"
    data = [{"Apple"}]

    assert Persistence.read(key) == {:error, :not_found},
           "starting state already has expected object"

    Persistence.write(key, data)

    assert Persistence.read(key) == {:ok, data},
           "write failed"

    Persistence.delete(key)

    assert Persistence.read(key) == {:error, :not_found},
           "delete failed"
  end
end
