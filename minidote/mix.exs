defmodule Minidote.MixProject do
  use Mix.Project

  def project do
    [
      app: :minidote,
      version: "0.1.0",
      elixir: "~> 1.17",
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  def application do
    [
      extra_applications: [:logger],
      mod: {Minidote.Application, []}
    ]
  end

  defp deps do
    [
      # The CRDT library (Erlang). We use it as a black box: new/1, value/2,
      # downstream/3, update/3. See https://github.com/AntidoteDB/antidote_crdt
      {:antidote_crdt, "~> 0.1.3"},
      {:mix_test_watch, "~> 1.0", only: [:dev, :test], runtime: false}
    ]
  end
end
