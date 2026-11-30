defmodule Sluice do
  @moduledoc """
  Public entry point for running a Sluice workflow.

  Call `run/2` with your `Sluice` module and an initial argument.
  The workflow runs in an independent process by default.

  ## Actions

  An action is a `{tag, {module, function, args}}` tuple. Sluice runs the call
  in a supervised task and passes `{tag, output}` to `c:handle_output/2`. If the
  call crashes, the output is `{:exception, reason}`.

  Two helpers build common actions:

    * `parallel/3` runs several calls at once and delivers all their outputs
      together, as one output.
    * `sub/3` runs another Sluice workflow as an action (a "sub-sluice").
  """

  @type id() :: String.t() | any()
  @type tag() :: any()
  @type call() :: {module(), atom(), [any()]}
  @type action() :: {tag(), call()}

  @callback init(init_arg :: any()) ::
              {:next, action(), state :: any()}
              | {:next, [action()], state :: any()}
              | {:stop, reason :: any()}

  @callback handle_output(output :: any(), state :: any()) ::
              {:next, action(), state :: any()}
              | {:next, [action()], state :: any()}
              | :stop
              | {:stop, result :: any()}
              | {:wait, state :: any()}

  @doc """
  Starts Sluice's supervision tree: a registry of running workflows and a
  supervisor for them. Add it to your application's children to use
  `start/3`, `subscribe/1`, `status/1`, `list/0`, `children/1`, `cancel/1`
  and `await/2`:

      children = [Sluice]

  `run/3` works without it.
  """
  def child_spec(opts), do: Sluice.Tree.child_spec(opts)

  @doc """
  Runs a Sluice workflow and waits for it to finish.

  Returns `:ok` when the workflow returns `:stop`, `{:ok, result}` when it
  returns `{:stop, result}`, and `{:error, reason}` if it fails or is
  cancelled. When Sluice's tree is running, the workflow is supervised and
  registered like one from `start/3`, so it shows up in `list/0`.

  ## Options

    * `:id` - the workflow's id. Defaults to a generated one.
    * `:owner` - a pid the workflow belongs to. If that process exits, the
      workflow stops along with its running actions. `sub/3` sets this so a
      sub-sluice never outlives the workflow that started it.
    * `:parent` - the id of the workflow this one runs under. It's listed by
      `children/1` and in `status/1`, the parent's subscribers get
      `{:child_started, id, module}`, and cancelling the parent cancels it.
      `sub/3` sets it. To start a workflow under the current one from inside
      an action, pass `parent: Sluice.workflow_id()`, and
      `id: Sluice.action_id()` so a resumed parent doesn't start it twice.
    * `:journal` - `{adapter, config}` to make the workflow durable (see
      `Sluice.Journal`), or `nil` for none. Defaults to
      `config :sluice, :journal`.

  ## Durability

  With a journal, running an id that already has events resumes it, from
  the recorded `init_arg` (the one passed is ignored), and running one that
  finished returns its recorded result without running anything.
  """
  @spec run(module(), any(), keyword()) ::
          :ok | {:ok, result :: any()} | {:error, any()}
  def run(module, init_arg, opts \\ []) do
    id = Keyword.get_lazy(opts, :id, &generate_id/0)
    journal = Sluice.Journal.resolve(opts)

    case prepare(module, id, journal) do
      {:finished, result} ->
        result

      {:start, extra} ->
        opts =
          Keyword.merge(
            opts,
            [id: id, journal: journal, subscribers: [{self(), :result}]] ++ extra
          )

        started =
          if running?() do
            DynamicSupervisor.start_child(
              Sluice.Supervisor,
              {Sluice.Server, {module, init_arg, opts}}
            )
          else
            Sluice.Server.start({module, init_arg, opts})
          end

        case started do
          {:ok, pid} -> wait(id, Process.monitor(pid), :infinity)
          {:error, {:already_started, _pid}} -> {:error, :already_started}
          {:error, reason} -> {:error, reason}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  # With a journal, an id that already has events is resumed rather than
  # started, and one that finished returns its recorded result.
  defp prepare(_module, _id, nil), do: {:start, []}

  defp prepare(module, id, journal) do
    case Sluice.Journal.load(journal, id) do
      {:ok, []} ->
        {:start, []}

      {:ok, [{0, {:started, ^module, _arg, _parent}} | _] = events} ->
        case List.last(events) do
          {_seq, {:stopped, result}} -> {:finished, result}
          _ -> {:start, events: events}
        end

      {:ok, [{0, {:started, other, _arg, _parent}} | _]} ->
        {:error, {:module_mismatch, other}}

      {:ok, _events} ->
        {:error, {:journal, :corrupt}}

      {:error, reason} ->
        {:error, {:journal, reason}}
    end
  end

  @doc """
  Starts a workflow in the background, under Sluice's supervisor, and
  returns its id. Needs `Sluice` in your supervision tree.

  The workflow runs until it stops or is cancelled. It isn't tied to the
  caller unless you pass `:owner`.

  With a journal, starting an id that already has events resumes it (see
  `resume/2`), and starting one that finished returns
  `{:error, {:already_finished, result}}`.

  ## Options

  Takes `run/3`'s options, plus:

    * `:subscribe` - subscribe the caller as the workflow starts, so it
      can't miss anything: `:all` for every event (see `subscribe/1`), or
      `:result` for just the final `{:sluice, id, {:stopped, result}}`. Use
      `:result` when you'll call `await/2` later, since a workflow that
      finishes before you call `await/2` is otherwise gone.
  """
  @spec start(module(), any(), keyword()) :: {:ok, id()} | {:error, any()}
  def start(module, init_arg, opts \\ []) do
    ensure_running!()
    id = Keyword.get_lazy(opts, :id, &generate_id/0)
    journal = Sluice.Journal.resolve(opts)

    case prepare(module, id, journal) do
      {:finished, result} ->
        {:error, {:already_finished, result}}

      {:start, extra} ->
        start_supervised(module, init_arg, id, Keyword.merge(opts, [journal: journal] ++ extra))

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp start_supervised(module, init_arg, id, opts) do
    subscribers =
      case Keyword.get(opts, :subscribe, false) do
        false -> []
        filter when filter in [:all, :result] -> [{self(), filter}]
      end

    opts =
      opts
      |> Keyword.drop([:subscribe])
      |> Keyword.merge(id: id, subscribers: subscribers)

    case DynamicSupervisor.start_child(
           Sluice.Supervisor,
           {Sluice.Server, {module, init_arg, opts}}
         ) do
      {:ok, _pid} -> {:ok, id}
      {:error, {:already_started, _pid}} -> {:error, :already_started}
      {:error, reason} -> {:error, reason}
    end
  end

  @doc """
  Subscribes the caller to a running workflow's events. Each one arrives as
  `{:sluice, id, event}`:

    * `{:started, module}`
    * `{:action_started, tag, {module, function, arity}}`
    * `{:action_finished, tag, output}`
    * `{:child_started, child_id, module}` - a sub-sluice started
    * `{:stopped, result}` - the workflow finished; `result` is what `run/3`
      would return

  The subscription ends when the workflow stops or the caller exits.
  """
  @spec subscribe(id()) :: :ok | {:error, :not_found}
  def subscribe(id) do
    with reply when reply in [:new, :existing] <- call(id, {:subscribe, :all}), do: :ok
  end

  @doc "Stops sending the caller a workflow's events."
  @spec unsubscribe(id()) :: :ok | {:error, :not_found}
  def unsubscribe(id), do: call(id, :unsubscribe)

  @doc """
  Waits for a running workflow to finish and returns its result, as
  `run/3` would.

  If the caller is subscribed (with `subscribe/1`, or `start/3`'s
  `:subscribe` option) and the result has already arrived, `await/2` returns
  it. For a workflow that has already finished, it returns the result
  recorded in the default journal if there is one, and `{:error, :not_found}`
  otherwise. It returns `{:error, :timeout}` if the workflow doesn't finish
  in time (it keeps running).
  """
  @spec await(id(), timeout()) :: :ok | {:ok, any()} | {:error, any()}
  def await(id, timeout \\ :infinity) do
    ensure_running!()

    receive do
      {:sluice, ^id, {:stopped, result}} -> result
    after
      0 -> await_running(id, timeout)
    end
  end

  defp await_running(id, timeout) do
    case GenServer.whereis(Sluice.Server.via(id)) do
      nil ->
        # A workflow that just finished may have sent the caller its result
        # after the first check but before leaving the registry.
        receive do
          {:sluice, ^id, {:stopped, result}} -> result
        after
          0 -> recorded_result(id)
        end

      pid ->
        ref = Process.monitor(pid)

        subscription =
          try do
            GenServer.call(pid, {:subscribe, :result})
          catch
            # It stopped before we subscribed; the monitor reports how.
            :exit, _reason -> :gone
          end

        with {:error, :timeout} = timeout <- wait(id, ref, timeout) do
          Process.demonitor(ref, [:flush])
          # Leave a subscription the caller made itself in place.
          if subscription == :new, do: _ = unsubscribe(id)
          timeout
        end
    end
  end

  @doc """
  A running workflow's status: its id, module, parent, whether actions are
  running (`:running`) or it's waiting on nothing (`:waiting`), the tags of
  running actions, how many actions it has started, when it started, and
  its current state.
  """
  @spec status(id()) :: {:ok, map()} | {:error, :not_found}
  def status(id) do
    with %{} = status <- call(id, :status), do: {:ok, status}
  end

  @doc "Every running workflow registered with Sluice."
  @spec list() :: [%{id: id(), pid: pid(), module: module(), parent: id() | nil}]
  def list do
    ensure_running!()

    Sluice.Registry
    |> Registry.select([{{:"$1", :"$2", :"$3"}, [], [{{:"$1", :"$2", :"$3"}}]}])
    |> Enum.map(fn {id, pid, value} -> Map.merge(value, %{id: id, pid: pid}) end)
    |> Enum.sort_by(& &1.id)
  end

  @doc "The running sub-sluices started by workflow `id`."
  @spec children(id()) :: [%{id: id(), pid: pid(), module: module(), parent: id()}]
  def children(id), do: Enum.filter(list(), &(&1.parent == id))

  @doc """
  Cancels a running workflow and every workflow registered under it (see
  `:parent`), deepest first. Its running actions stop with it. Anyone
  awaiting one of them gets `{:error, :cancelled}`.
  """
  @spec cancel(id()) :: :ok | {:error, :not_found}
  def cancel(id), do: call(id, :cancel)

  @doc """
  Resumes a durable workflow from its journal, under Sluice's supervisor.

  Sluice replays the recorded outputs through the workflow to rebuild its
  state, re-runs actions that started but never finished, and carries on.
  Re-run actions may have run before, so actions with side effects should be
  idempotent; `action_id/0` gives them a key that's the same on every run.

  Returns `{:error, :not_found}` for an id with no journal, and
  `{:error, {:already_finished, result}}` for one that finished.
  """
  @spec resume(id(), keyword()) :: {:ok, id()} | {:error, any()}
  def resume(id, opts \\ []) do
    ensure_running!()

    case Sluice.Journal.resolve(opts) do
      nil ->
        {:error, :no_journal}

      journal ->
        case Sluice.Journal.load(journal, id) do
          {:ok, []} ->
            {:error, :not_found}

          {:ok, [{0, {:started, module, arg, _parent}} | _]} ->
            start(module, arg, Keyword.merge(opts, id: id, journal: journal))

          {:ok, _events} ->
            {:error, {:journal, :corrupt}}

          {:error, reason} ->
            {:error, {:journal, reason}}
        end
    end
  end

  @doc """
  Resumes every unfinished top-level workflow in the journal, for example
  when your application boots. Sub-sluices resume through their parents.

  Returns each id with what `resume/2` returned for it.
  """
  @spec resume_all(keyword()) :: [{id(), {:ok, id()} | {:error, any()}}]
  def resume_all(opts \\ []) do
    ensure_running!()

    with journal when journal != nil <- Sluice.Journal.resolve(opts),
         {:ok, workflows} <- Sluice.Journal.incomplete(journal) do
      for %{id: id, parent: nil} <- workflows,
          do: {id, resume(id, Keyword.put(opts, :journal, journal))}
    else
      nil -> []
      {:error, reason} -> [{nil, {:error, {:journal, reason}}}]
    end
  end

  @doc """
  Inside a running action, a key for it that stays the same when the action
  is re-run after a resume: the workflow's id, the action's place in it and,
  for calls in `parallel/3`, the call's name. Use it as an idempotency key
  for side effects. Returns `nil` outside an action.
  """
  @spec action_id() :: String.t() | nil
  def action_id do
    case Process.get(Sluice.Server.parent_key()) do
      nil -> nil
      %{id: id, seq: seq, path: path} -> Enum.map_join([id, seq | path], ":", &id_part/1)
    end
  end

  @doc """
  Inside a running action, the id of the workflow it belongs to. Returns
  `nil` outside an action.
  """
  @spec workflow_id() :: id() | nil
  def workflow_id do
    case Process.get(Sluice.Server.parent_key()) do
      nil -> nil
      %{id: id} -> id
    end
  end

  defp id_part(part) when is_binary(part) or is_atom(part) or is_integer(part),
    do: to_string(part)

  defp id_part(part), do: inspect(part)

  @doc false
  def generate_id do
    "sl_" <> Base.url_encode64(:rand.bytes(12), padding: false)
  end

  @doc false
  # Turns a workflow process's exit reason into what `run/3` returns.
  def result({:shutdown, :ok}), do: :ok
  def result({:shutdown, {:ok, result}}), do: {:ok, result}
  def result({:shutdown, {:error, _reason} = error}), do: error
  def result({:shutdown, reason}), do: {:error, reason}
  def result(:shutdown), do: {:error, :shutdown}
  def result(:noproc), do: {:error, :not_found}
  def result(reason), do: {:error, reason}

  defp recorded_result(id) do
    with journal when journal != nil <- Sluice.Journal.resolve([]),
         {:ok, [_ | _] = events} <- Sluice.Journal.load(journal, id),
         {_seq, {:stopped, result}} <- List.last(events) do
      result
    else
      _ -> {:error, :not_found}
    end
  end

  defp wait(id, ref, timeout) do
    receive do
      {:sluice, ^id, {:stopped, result}} ->
        Process.demonitor(ref, [:flush])
        result

      {:DOWN, ^ref, :process, _pid, reason} ->
        result(reason)
    after
      timeout -> {:error, :timeout}
    end
  end

  defp call(id, message) do
    ensure_running!()

    case GenServer.whereis(Sluice.Server.via(id)) do
      nil ->
        {:error, :not_found}

      pid ->
        try do
          GenServer.call(pid, message)
        catch
          :exit, _reason -> {:error, :not_found}
        end
    end
  end

  defp running?, do: Process.whereis(Sluice.Registry) != nil

  defp ensure_running! do
    unless running?() do
      raise ArgumentError,
            "Sluice isn't running. Add `Sluice` to your application's supervision tree."
    end
  end

  @doc """
  Builds an action that runs `calls` concurrently and delivers their outputs
  together.

  `calls` is a map or keyword list of `name => {module, function, args}`. The
  workflow receives one output, `{tag, results}`, once every call has finished.
  `results` maps each name to that call's return value, or to
  `{:exception, reason}` if it crashed or timed out. Calls that crash don't
  affect the others.

      def handle_output({:fetch, %{weather: weather, news: news}}, state) do
        ...
      end

      {:next,
       Sluice.parallel(:fetch,
         weather: {Weather, :today, [city]},
         news: {News, :headlines, []}
       ), state}

  A call can be a sub-sluice: use `sub/2` to build it.

  ## Options

    * `:max_concurrency` - how many calls run at once. Defaults to all of them.
    * `:timeout` - milliseconds each call may take before it's killed and
      reported as `{:exception, :timeout}`. Defaults to `:infinity`.
  """
  @spec parallel(tag(), %{optional(any()) => call()} | [{any(), call()}], keyword()) :: action()
  def parallel(tag, calls, opts \\ []) do
    {tag, {Sluice.Builtins, :run_parallel, [Enum.to_list(calls), opts]}}
  end

  @doc """
  Builds an action that runs another Sluice workflow, `module`, with `init_arg`.

  The workflow receives `{tag, output}`, where `output` is what `run/2` returns
  for the sub-sluice: `:ok`, `{:ok, result}` or `{:error, reason}`.

  The sub-sluice is tied to the workflow that starts it: if the parent stops
  or crashes, the sub-sluice and everything it's running stop too.
  """
  @spec sub(tag(), module(), any()) :: action()
  def sub(tag, module, init_arg), do: {tag, sub(module, init_arg)}

  @doc """
  Builds the call for a sub-sluice without a tag, for use inside `parallel/3`.

      Sluice.parallel(:reviews,
        security: Sluice.sub(SecurityReview, diff),
        style: Sluice.sub(StyleReview, diff)
      )
  """
  @spec sub(module(), any()) :: call()
  def sub(module, init_arg), do: {Sluice.Builtins, :run_sub, [module, init_arg]}
end
