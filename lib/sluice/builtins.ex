defmodule Sluice.Builtins do
  @moduledoc false
  # Functions that back the actions built by `Sluice.parallel/3` and
  # `Sluice.sub/3`. They run inside an action's task.

  @doc false
  def run_parallel(calls, opts) do
    {names, mfas} = Enum.unzip(calls)

    results =
      mfas
      |> Task.async_stream(&safe_apply/1,
        max_concurrency: Keyword.get(opts, :max_concurrency, max(length(mfas), 1)),
        timeout: Keyword.get(opts, :timeout, :infinity),
        on_timeout: :kill_task,
        ordered: true
      )
      |> Enum.map(fn
        {:ok, result} -> result
        {:exit, :timeout} -> {:exception, :timeout}
        {:exit, reason} -> {:exception, reason}
      end)

    names |> Enum.zip(results) |> Map.new()
  end

  @doc false
  def run_sub(module, init_arg) do
    # This task is the owner: if the parent workflow stops, the task is shut
    # down and the sub-sluice stops with it. The parent's id and pid come
    # from the task's process dictionary, set when the action started.
    opts =
      case Process.get(Sluice.Server.parent_key()) do
        nil -> [owner: self()]
        {parent, parent_pid} -> [owner: self(), parent: parent, parent_pid: parent_pid]
      end

    Sluice.run(module, init_arg, opts)
  end

  defp safe_apply({module, function, args}) do
    apply(module, function, args)
  rescue
    exception -> {:exception, {exception, __STACKTRACE__}}
  catch
    :exit, reason -> {:exception, reason}
    :throw, value -> {:exception, {:nocatch, value}}
  end
end
