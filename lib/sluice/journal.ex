defmodule Sluice.Journal do
  @moduledoc """
  Where durable workflows record what happened to them, so they can be
  resumed after a crash or restart.

  A journal holds an ordered list of events per workflow id. Sluice writes
  each event before acting on it:

    * `{:started, module, init_arg, parent_id}`
    * `{:action_started, tag, {module, function, args}}`
    * `{:action_finished, tag, output}`
    * `{:stopped, result}`

  These are the workflow's inputs, not its state. To resume, Sluice calls
  `init/1` again and feeds each recorded output back through
  `handle_output/2`, which rebuilds the state, then re-runs any action that
  started but never finished. This needs `init/1` and `handle_output/2` to be
  deterministic: given the same inputs, they must make the same decisions.
  Sluice checks this as it replays and stops with
  `{:error, {:nondeterministic, details}}` if a decision doesn't match the
  journal.

  Everything recorded (init args, calls, outputs and results) must survive
  being stored, so keep pids, refs and functions out of them.

  ## Using a journal

  Pass `journal: {Adapter, config}` to `Sluice.run/3` or `Sluice.start/3`, or
  set a default for every workflow:

      config :sluice, journal: {Sluice.Ecto.Journal, repo: MyApp.Repo}

  Sub-sluices use their parent's journal.

  ## Writing an adapter

  Implement the callbacks below. `config` is whatever the user put after the
  adapter module. `append/4` must refuse a `seq` the workflow already has,
  so two processes can never both write the same workflow.
  """

  @type config() :: any()
  @type seq() :: non_neg_integer()

  @type event() ::
          {:started, module(), any(), Sluice.id() | nil}
          | {:action_started, Sluice.tag(), Sluice.call()}
          | {:action_finished, Sluice.tag(), any()}
          | {:stopped, any()}

  @type t() :: {module(), config()}

  @doc "Records `event` as number `seq` of workflow `id`."
  @callback append(config(), Sluice.id(), seq(), event()) :: :ok | {:error, any()}

  @doc "Every event recorded for `id`, in order. An unknown id has none."
  @callback load(config(), Sluice.id()) :: {:ok, [{seq(), event()}]} | {:error, any()}

  @doc "Workflows that started but haven't stopped."
  @callback incomplete(config()) ::
              {:ok, [%{id: Sluice.id(), module: module(), parent: Sluice.id() | nil}]}
              | {:error, any()}

  @doc false
  def resolve(opts) do
    case Keyword.fetch(opts, :journal) do
      {:ok, journal} -> normalize(journal)
      :error -> normalize(Application.get_env(:sluice, :journal))
    end
  end

  defp normalize(nil), do: nil
  defp normalize({module, config}) when is_atom(module), do: {module, config}
  defp normalize(module) when is_atom(module), do: {module, []}

  @doc false
  def append({module, config}, id, seq, event), do: module.append(config, id, seq, event)

  @doc false
  def load({module, config}, id), do: module.load(config, id)

  @doc false
  def incomplete({module, config}), do: module.incomplete(config)
end
