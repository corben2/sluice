defmodule Sluice.Test.MemoryJournal do
  @moduledoc false
  # A journal in ETS, for tests. Config is the table, made with `new/0`.

  @behaviour Sluice.Journal

  def new, do: :ets.new(__MODULE__, [:public, :ordered_set])

  # What a journal holds, for assertions and for faking crashed runs.
  def events(table, id), do: elem(load(table, id), 1)

  def put(table, id, events),
    do: Enum.each(events, fn {seq, e} -> :ets.insert(table, {{id, seq}, e}) end)

  @impl true
  def append(table, id, seq, event) do
    if :ets.insert_new(table, {{id, seq}, event}), do: :ok, else: {:error, :conflict}
  end

  @impl true
  def load(table, id) do
    events =
      table
      |> :ets.match_object({{id, :_}, :_})
      |> Enum.map(fn {{_id, seq}, event} -> {seq, event} end)
      |> Enum.sort_by(&elem(&1, 0))

    {:ok, events}
  end

  @impl true
  def incomplete(table) do
    all = :ets.tab2list(table)
    stopped = for {{id, _}, {:stopped, _}} <- all, into: MapSet.new(), do: id

    workflows =
      for {{id, 0}, {:started, module, _arg, parent}} <- all,
          id not in stopped,
          do: %{id: id, module: module, parent: parent}

    {:ok, workflows}
  end
end
