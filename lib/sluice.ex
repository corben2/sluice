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
  Runs a Sluice workflow and waits for it to finish.

  Returns `:ok` when the workflow returns `:stop`, `{:ok, result}` when it
  returns `{:stop, result}`, and `{:error, reason}` if it fails.

  ## Options

    * `:owner` - a pid the workflow belongs to. If that process exits, the
      workflow stops along with its running actions. `sub/3` sets this so a
      sub-sluice never outlives the workflow that started it.
  """
  @spec run(module(), any(), keyword()) ::
          :ok | {:ok, result :: any()} | {:error, any()}
  def run(module, init_arg, opts \\ []) do
    case Sluice.Server.start({module, init_arg, opts}) do
      {:ok, server} ->
        ref = Process.monitor(server)

        receive do
          {:DOWN, ^ref, :process, ^server, :shutdown} ->
            :ok

          {:DOWN, ^ref, :process, ^server, {:shutdown, :owner_down}} ->
            {:error, :owner_down}

          {:DOWN, ^ref, :process, ^server, {:shutdown, result}} ->
            result

          {:DOWN, ^ref, :process, ^server, reason} ->
            {:error, reason}
        end

      {:error, reason} ->
        {:error, reason}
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
