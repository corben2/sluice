defmodule Sluice.Builtins do
  @moduledoc false
  # Functions that back the actions built by `Sluice.parallel/3` and
  # `Sluice.sub/3`. They run inside an action's task.

  @doc false
  def run_parallel(calls, opts) do
    {names, _mfas} = Enum.unzip(calls)
    context = Process.get(Sluice.Server.parent_key())

    results =
      calls
      |> Task.async_stream(&run_named(&1, context),
        max_concurrency: Keyword.get(opts, :max_concurrency, max(length(calls), 1)),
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

  # Each call in a parallel group runs in its own process, so it gets the
  # action's context with its name added, to keep its `Sluice.action_id/0`
  # (and any sub-sluice's id) distinct and stable.
  defp run_named({_name, mfa}, nil), do: safe_apply(mfa)

  defp run_named({name, mfa}, context) do
    Process.put(Sluice.Server.parent_key(), %{context | path: context.path ++ [name]})
    safe_apply(mfa)
  end

  @doc false
  def run_sub(module, init_arg) do
    # This task is the owner: if the parent workflow stops, the task is shut
    # down and the sub-sluice stops with it. The child's id comes from the
    # action, so a resumed parent that runs this action again resumes the
    # same child rather than starting a new one.
    opts =
      case Process.get(Sluice.Server.parent_key()) do
        nil ->
          [owner: self()]

        context ->
          [
            owner: self(),
            id: Sluice.action_id(),
            parent: context.id,
            parent_pid: context.pid,
            journal: context.journal
          ]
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
