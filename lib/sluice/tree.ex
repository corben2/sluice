defmodule Sluice.Tree do
  @moduledoc false
  # Sluice's supervision tree: the registry of running workflows and the
  # supervisor they run under. Started by adding `Sluice` to an
  # application's children.

  use Supervisor

  def start_link(opts \\ []), do: Supervisor.start_link(__MODULE__, opts, name: __MODULE__)

  @impl true
  def init(_opts) do
    children = [
      {Registry, keys: :unique, name: Sluice.Registry},
      {Sluice.Supervisor, name: Sluice.Supervisor}
    ]

    Supervisor.init(children, strategy: :rest_for_one)
  end
end
