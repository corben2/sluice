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
            actions_started: non_neg_integer()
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
    :actions_started
  ]

  # Process dictionary key holding `{id, pid}` of the workflow an action
  # belongs to, so a sub-sluice started from the action knows its parent.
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
    case sluice.init(init_arg) do
      {:next, actions, user_state} when is_list(actions) ->
        case validate_action_tags(actions, %{}) do
          :ok -> started(sluice, user_state, opts, actions)
          {:error, reason} -> {:stop, reason}
        end

      {:next, action, user_state} ->
        started(sluice, user_state, opts, action)

      other ->
        other
    end
  end

  defp started(sluice, user_state, opts, next) do
    state = new_state(sluice, user_state, opts)
    emit(state, {:started, sluice})
    notify_parent(state, opts)
    {:ok, state, {:continue, next}}
  end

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
      actions_started: 0
    }
  end

  # `sub/3` passes the parent's pid along with its id, so the child can tell
  # the parent it started without looking it up.
  defp notify_parent(state, opts) do
    case Keyword.get(opts, :parent_pid) do
      nil -> :ok
      pid -> GenServer.cast(pid, {:child_started, state.id, state.sluice})
    end
  end

  @impl true
  def handle_continue(actions, state) when is_list(actions) do
    run_actions(actions, state)
  end

  def handle_continue(action, state) do
    run_action(action, state)
  end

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

  def handle_call(:cancel, _from, state) do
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

        emit(state, {:action_finished, tag, output})
        handle_output({tag, output}, new_state)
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

        output = {:exception, reason}
        emit(state, {:action_finished, tag, output})
        handle_output({tag, output}, new_state)
    end
  end

  @impl true
  def terminate(reason, state) do
    emit(state, {:stopped, Sluice.result(reason)})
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
        run_action(action, %{state | user_state: user_state})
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
      {{:error, _reason} = error, state} ->
        {:stop, {:shutdown, error}, state}

      state ->
        {:noreply, state}
    end
  end

  defp run_action(action, state) do
    case start_action(action, state) do
      {:ok, state} -> {:noreply, state}
      error -> {:stop, {:shutdown, error}, state}
    end
  end

  defp start_action({tag, {_module, _function, _args}}, %{running_tags: running_tags})
       when is_map_key(running_tags, tag), do: {:error, {:duplicate_running_action_tag, tag}}

  defp start_action(action, state) do
    {tag, {module, function, args} = call} = action
    arity = length(args)

    emit_telemetry([:sluice, :action, :start], %{
      sluice: state.sluice,
      tag: tag,
      call: {module, function, arity}
    })

    emit(state, {:action_started, tag, {module, function, arity}})

    parent = {state.id, self()}

    task =
      Task.Supervisor.async_nolink(state.action_sup, fn ->
        Process.put(@parent_key, parent)
        apply(module, function, args)
      end)

    {:ok, track_action(state, task.ref, tag, call)}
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
