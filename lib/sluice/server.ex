defmodule Sluice.Server do
  @moduledoc false
  # The process that runs one workflow. Use the functions in `Sluice` rather
  # than calling this module directly.

  use GenServer, restart: :temporary

  @opaque state :: %__MODULE__{
            id: Sluice.id(),
            parent: Sluice.id() | nil,
            sluice: module(),
            action_sup: pid(),
            user_state: any(),
            monitored: %{reference() => {Sluice.tag(), {module(), atom(), non_neg_integer()}}},
            running_tags: %{Sluice.tag() => reference()},
            owner_ref: reference() | nil,
            subscribers: %{reference() => {pid(), :all | :result}},
            started_at: DateTime.t(),
            actions_started: non_neg_integer(),
            journal: Sluice.Journal.t() | nil,
            seq: non_neg_integer(),
            seqs: %{Sluice.tag() => non_neg_integer()}
          }

  defstruct [
    :id,
    :parent,
    :sluice,
    :action_sup,
    :user_state,
    :monitored,
    :running_tags,
    :owner_ref,
    :subscribers,
    :started_at,
    :actions_started,
    :journal,
    :seq,
    :seqs
  ]

  # Process dictionary key holding, inside an action's task, the workflow it
  # belongs to: `%{id, pid, journal, seq, path}`. Sub-sluices use it to find
  # their parent, and `Sluice.action_id/0` to build a stable key.
  @parent_key :"$sluice_id"

  @doc false
  def parent_key, do: @parent_key

  @doc false
  def via(id), do: {:via, Registry, {Sluice.Registry, id}}

  def start_link({sluice, init_arg}), do: start_link({sluice, init_arg, []})

  def start_link({sluice, _init_arg, opts} = args) do
    case Keyword.fetch(opts, :id) do
      {:ok, id} ->
        value = %{module: sluice, parent: Keyword.get(opts, :parent)}

        GenServer.start_link(__MODULE__, args,
          name: {:via, Registry, {Sluice.Registry, id, value}}
        )

      :error ->
        GenServer.start_link(__MODULE__, args)
    end
  end

  def start(args, opts \\ []) do
    GenServer.start(__MODULE__, args, opts)
  end

  @impl true
  def init({sluice, init_arg}), do: init({sluice, init_arg, []})

  def init({sluice, init_arg, opts}) do
    case Keyword.get(opts, :events) do
      nil -> fresh(sluice, init_arg, opts)
      events -> resume(sluice, events, opts)
    end
  end

  defp fresh(sluice, init_arg, opts) do
    case sluice.init(init_arg) do
      {:next, actions, user_state} when is_list(actions) ->
        case validate_action_tags(actions, %{}) do
          :ok -> started(sluice, init_arg, user_state, opts, actions)
          {:error, reason} -> {:stop, reason}
        end

      {:next, action, user_state} ->
        started(sluice, init_arg, user_state, opts, [action])

      other ->
        other
    end
  end

  defp started(sluice, init_arg, user_state, opts, actions) do
    state = new_state(sluice, user_state, opts)

    case append(state, {:started, sluice, init_arg, state.parent}) do
      {:ok, state} ->
        emit(state, {:started, sluice})
        notify_parent(state, opts)
        {:ok, state, {:continue, {:run, actions}}}

      {:error, reason} ->
        {:stop, {:journal, reason}}
    end
  end

  # Rebuilds the state from the journal: init/1 again, then every recorded
  # output through handle_output/2, checking that each decision matches what
  # was recorded. Actions that started but never finished are run again, and
  # actions decided but never started are started.
  defp resume(sluice, [{0, {:started, _module, init_arg, _parent}} | events], opts) do
    with {:ok, actions, user_state} <- replay_init(sluice, init_arg),
         {:ok, replayed} <-
           replay(sluice, events, %{
             queue: actions,
             running: %{},
             user_state: user_state,
             done: nil
           }) do
      {last_seq, _event} = List.last([{0, nil} | events])
      state = %{new_state(sluice, replayed.user_state, opts) | seq: last_seq + 1}
      emit(state, {:resumed, sluice})
      notify_parent(state, opts)

      case replayed.done do
        nil -> {:ok, state, {:continue, {:resume, replayed.running, replayed.queue}}}
        done -> {:ok, state, {:continue, {:finish, done}}}
      end
    else
      {:error, reason} -> {:stop, reason}
    end
  end

  defp replay_init(sluice, init_arg) do
    case sluice.init(init_arg) do
      {:next, actions, user_state} -> {:ok, List.wrap(actions), user_state}
      other -> {:error, {:nondeterministic, {:init, other}}}
    end
  end

  defp replay(_sluice, [], acc), do: {:ok, acc}

  defp replay(sluice, [{seq, {:action_started, tag, call}} | events], acc) do
    case acc.queue do
      [{^tag, ^call} | queue] ->
        running = Map.put(acc.running, tag, {call, seq})
        replay(sluice, events, %{acc | queue: queue, running: running})

      queue ->
        {:error, {:nondeterministic, {:expected, List.first(queue), :recorded, {tag, call}, seq}}}
    end
  end

  defp replay(sluice, [{seq, {:action_finished, tag, output}} | events], acc) do
    case Map.pop(acc.running, tag) do
      {nil, _running} ->
        {:error, {:nondeterministic, {:finished_without_start, tag, seq}}}

      {_started, running} ->
        acc = %{acc | running: running}

        case sluice.handle_output({tag, output}, acc.user_state) do
          {:next, actions, user_state} ->
            replay(sluice, events, %{
              acc
              | queue: acc.queue ++ List.wrap(actions),
                user_state: user_state
            })

          {:wait, user_state} ->
            replay(sluice, events, %{acc | user_state: user_state})

          :stop ->
            replay(sluice, events, %{acc | done: :ok})

          {:stop, result} ->
            replay(sluice, events, %{acc | done: {:ok, result}})
        end
    end
  end

  defp replay(sluice, [{_seq, {:stopped, _result}} | events], acc),
    do: replay(sluice, events, acc)

  defp new_state(sluice, user_state, opts) do
    {:ok, action_sup} = Task.Supervisor.start_link(strategy: :one_for_one)

    owner_ref =
      case Keyword.get(opts, :owner) do
        nil -> nil
        owner -> Process.monitor(owner)
      end

    # Callers of `Sluice.run/3` subscribe at start, before anything can
    # happen, so they can't miss the result.
    subscribers =
      opts
      |> Keyword.get(:subscribers, [])
      |> Enum.uniq()
      |> Map.new(fn {pid, filter} -> {Process.monitor(pid), {pid, filter}} end)

    %__MODULE__{
      id: Keyword.get_lazy(opts, :id, &Sluice.generate_id/0),
      parent: Keyword.get(opts, :parent),
      sluice: sluice,
      action_sup: action_sup,
      user_state: user_state,
      monitored: %{},
      running_tags: %{},
      owner_ref: owner_ref,
      subscribers: subscribers,
      started_at: DateTime.utc_now(),
      actions_started: 0,
      journal: Keyword.get(opts, :journal),
      seq: 0,
      seqs: %{}
    }
  end

  # `sub/3` passes the parent's pid along with its id. A workflow started
  # with only a `:parent` id finds the parent through the registry, which
  # is running whenever the parent can be looked up by id at all.
  defp notify_parent(%{parent: nil}, _opts), do: :ok

  defp notify_parent(state, opts) do
    pid =
      Keyword.get_lazy(opts, :parent_pid, fn ->
        if Process.whereis(Sluice.Registry), do: GenServer.whereis(via(state.parent))
      end)

    if pid, do: GenServer.cast(pid, {:child_started, state.id, state.sluice})
    :ok
  end

  @impl true
  def handle_continue({:run, actions}, state), do: run_actions(actions, state)

  def handle_continue({:resume, running, queue}, state) do
    state =
      running
      |> Enum.sort_by(fn {_tag, {_call, seq}} -> seq end)
      |> Enum.reduce(state, fn {tag, {call, seq}}, state ->
        spawn_action(state, tag, call, seq)
      end)

    run_actions(queue, state)
  end

  def handle_continue({:finish, :ok}, state), do: {:stop, {:shutdown, :ok}, state}

  def handle_continue({:finish, {:ok, result}}, state),
    do: {:stop, {:shutdown, {:ok, result}}, state}

  @impl true
  # Replies :new or :existing, so `Sluice.await/2` knows whether it may
  # remove the subscription again. A process is subscribed at most once; a
  # second subscription can widen `:result` to `:all`, never narrow it.
  def handle_call({:subscribe, filter}, {pid, _tag}, state) do
    case Enum.find(state.subscribers, fn {_ref, {sub, _filter}} -> sub == pid end) do
      nil ->
        ref = Process.monitor(pid)
        {:reply, :new, %{state | subscribers: Map.put(state.subscribers, ref, {pid, filter})}}

      {ref, {^pid, current}} ->
        filter = if :all in [current, filter], do: :all, else: :result

        {:reply, :existing,
         %{state | subscribers: Map.put(state.subscribers, ref, {pid, filter})}}
    end
  end

  def handle_call(:unsubscribe, {pid, _tag}, state) do
    {refs, subscribers} =
      Enum.split_with(state.subscribers, fn {_ref, {sub, _filter}} -> sub == pid end)

    Enum.each(refs, fn {ref, _pid} -> Process.demonitor(ref, [:flush]) end)
    {:reply, :ok, %{state | subscribers: Map.new(subscribers)}}
  end

  def handle_call(:status, _from, state) do
    status = %{
      id: state.id,
      module: state.sluice,
      parent: state.parent,
      status: if(map_size(state.running_tags) == 0, do: :waiting, else: :running),
      running: Map.keys(state.running_tags),
      actions_started: state.actions_started,
      started_at: state.started_at,
      state: state.user_state
    }

    {:reply, status, state}
  end

  # Cancels the workflows registered under this one first, from inside this
  # call, so this workflow stops without reacting to their results. Each
  # child does the same for its own children.
  def handle_call(:cancel, _from, state) do
    if Process.whereis(Sluice.Registry) do
      for %{id: child} <- Sluice.children(state.id), do: Sluice.cancel(child)
    end

    {:stop, {:shutdown, :cancelled}, :ok, state}
  end

  @impl true
  def handle_cast({:child_started, child_id, module}, state) do
    emit(state, {:child_started, child_id, module})
    {:noreply, state}
  end

  @impl true
  def handle_info({ref, output}, state) when is_reference(ref) do
    Process.demonitor(ref)

    case pop_in(state.monitored[ref]) do
      {nil, new_state} ->
        {:noreply, new_state}

      {action, new_state} ->
        {tag, {module, function, arity}} = action
        new_state = untrack_action(new_state, ref, tag)

        emit_telemetry([:sluice, :action, :output], %{
          sluice: state.sluice,
          tag: tag,
          output: output,
          call: {module, function, arity}
        })

        finished(new_state, tag, output)
    end
  end

  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{owner_ref: ref} = state) do
    # The process this sluice belongs to is gone, so nobody can use the
    # result. Stop, which also shuts down any running actions (and, through
    # them, any sub-sluices they started).
    {:stop, {:shutdown, :owner_down}, state}
  end

  def handle_info({:DOWN, ref, :process, _pid, _reason}, state)
      when is_map_key(state.subscribers, ref) do
    {:noreply, %{state | subscribers: Map.delete(state.subscribers, ref)}}
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, state) do
    Process.demonitor(ref)

    case pop_in(state.monitored[ref]) do
      {nil, new_state} ->
        {:noreply, new_state}

      {action, new_state} ->
        {tag, {module, function, arity}} = action
        new_state = untrack_action(new_state, ref, tag)

        emit_telemetry([:sluice, :action, :exception], %{
          sluice: state.sluice,
          tag: tag,
          call: {module, function, arity},
          reason: reason
        })

        finished(new_state, tag, {:exception, reason})
    end
  end

  @impl true
  def terminate(reason, state) do
    result = Sluice.result(reason)
    if final?(reason), do: _ = append(state, {:stopped, result})
    emit(state, {:stopped, result})
  end

  # A workflow that stopped because its owner died or the system is shutting
  # down isn't finished: leave its journal open so it can be resumed. So is
  # one whose journal failed, since writing to it again would fail too.
  defp final?(:shutdown), do: false
  defp final?({:shutdown, :owner_down}), do: false
  defp final?({:shutdown, {:journal, _reason}}), do: false
  defp final?(:killed), do: false
  defp final?(_reason), do: true

  defp finished(state, tag, output) do
    case append(state, {:action_finished, tag, output}) do
      {:ok, state} ->
        emit(state, {:action_finished, tag, output})
        handle_output({tag, output}, %{state | seqs: Map.delete(state.seqs, tag)})

      {:error, reason} ->
        {:stop, {:shutdown, {:journal, reason}}, state}
    end
  end

  # The sequence advances with or without a journal, so action ids are the
  # same either way.
  defp append(%{journal: nil} = state, _event), do: {:ok, %{state | seq: state.seq + 1}}

  defp append(state, event) do
    case Sluice.Journal.append(state.journal, state.id, state.seq, event) do
      :ok -> {:ok, %{state | seq: state.seq + 1}}
      {:error, reason} -> {:error, reason}
    end
  end

  defp handle_output(output, state) do
    case state.sluice.handle_output(output, state.user_state) do
      :stop ->
        {:stop, {:shutdown, :ok}, state}

      {:stop, result} ->
        {:stop, {:shutdown, {:ok, result}}, state}

      {:wait, user_state} ->
        {:noreply, %{state | user_state: user_state}}

      {:next, actions, user_state} when is_list(actions) ->
        validate_and_run_actions(actions, %{state | user_state: user_state})

      {:next, action, user_state} ->
        validate_and_run_actions([action], %{state | user_state: user_state})
    end
  end

  defp validate_and_run_actions(actions, state) do
    case validate_action_tags(actions, state.running_tags) do
      :ok -> run_actions(actions, state)
      error -> {:stop, {:shutdown, error}, state}
    end
  end

  defp validate_action_tags(actions, running_tags) do
    duped =
      actions
      |> Enum.map(&elem(&1, 0))
      |> Kernel.++(Map.keys(running_tags))
      |> Enum.frequencies()
      |> Enum.find(fn {_tag, count} -> count > 1 end)

    case duped do
      nil ->
        :ok

      {tag, _count} ->
        {:error, {:duplicate_running_action_tag, tag}}
    end
  end

  defp run_actions(actions, state) do
    start_result =
      Enum.reduce_while(actions, state, fn action, state ->
        case start_action(action, state) do
          {:ok, state} -> {:cont, state}
          error -> {:halt, {error, state}}
        end
      end)

    case start_result do
      {{:error, {:journal, reason}}, state} ->
        {:stop, {:shutdown, {:journal, reason}}, state}

      {{:error, _reason} = error, state} ->
        {:stop, {:shutdown, error}, state}

      state ->
        {:noreply, state}
    end
  end

  defp start_action({tag, {_module, _function, _args}}, %{running_tags: running_tags})
       when is_map_key(running_tags, tag), do: {:error, {:duplicate_running_action_tag, tag}}

  defp start_action({tag, call}, state) do
    seq = state.seq

    case append(state, {:action_started, tag, call}) do
      {:ok, state} -> {:ok, spawn_action(state, tag, call, seq)}
      {:error, reason} -> {:error, {:journal, reason}}
    end
  end

  # Runs an action's call in a task. `seq` is the action's place in the
  # journal; a resumed action keeps the one it had.
  defp spawn_action(state, tag, {module, function, args} = call, seq) do
    arity = length(args)

    emit_telemetry([:sluice, :action, :start], %{
      sluice: state.sluice,
      tag: tag,
      call: {module, function, arity}
    })

    emit(state, {:action_started, tag, {module, function, arity}})

    context = %{id: state.id, pid: self(), journal: state.journal, seq: seq, path: []}

    task =
      Task.Supervisor.async_nolink(state.action_sup, fn ->
        Process.put(@parent_key, context)
        apply(module, function, args)
      end)

    state = track_action(state, task.ref, tag, call)
    %{state | seqs: Map.put(state.seqs, tag, seq)}
  end

  defp emit(state, event) do
    for {_ref, {pid, filter}} <- state.subscribers, wants?(filter, event) do
      send(pid, {:sluice, state.id, event})
    end

    :ok
  end

  defp wants?(:all, _event), do: true
  defp wants?(:result, {:stopped, _result}), do: true
  defp wants?(:result, _event), do: false

  defp emit_telemetry(event, metadata) do
    if Code.ensure_loaded?(:telemetry) do
      :telemetry.execute(event, %{}, metadata)
    end
  end

  defp track_action(state, ref, tag, call) do
    {module, function, args} = call

    %{
      state
      | monitored: Map.put(state.monitored, ref, {tag, {module, function, length(args)}}),
        running_tags: Map.put(state.running_tags, tag, ref),
        actions_started: state.actions_started + 1
    }
  end

  defp untrack_action(state, ref, tag) do
    %{
      state
      | monitored: Map.delete(state.monitored, ref),
        running_tags: Map.delete(state.running_tags, tag)
    }
  end
end
