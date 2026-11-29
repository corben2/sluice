defmodule SluiceTest do
  use ExUnit.Case

  setup do
    {:ok, _started} = Application.ensure_all_started(:telemetry)
    :ok
  end

  defp attach_telemetry(event) do
    test_pid = self()
    handler_id = {__MODULE__, event, make_ref()}

    :ok =
      :telemetry.attach(
        handler_id,
        event,
        fn received_event, measurements, metadata, _config ->
          send(test_pid, {:telemetry, received_event, measurements, metadata})
        end,
        nil
      )

    on_exit(fn -> :telemetry.detach(handler_id) end)
  end

  # Test sluice: runs a single action that sends a message to the test process
  defmodule SendAction do
    def run(parent) do
      send(parent, {:action_ran, self()})
      {:done, parent}
    end
  end

  defmodule SingleActionSluice do
    @behaviour Sluice

    @impl Sluice
    def init(parent) do
      {:next, {:single, {SendAction, :run, [parent]}}, %{parent: parent}}
    end

    @impl Sluice
    def handle_output({:single, {:done, parent}}, _state) do
      send(parent, {:sluice_complete, self()})
      :stop
    end
  end

  # Test sluice: multiple actions
  defmodule FirstAction do
    def run(parent) do
      send(parent, {:first_action, self()})
      {:first_action_done, parent}
    end
  end

  defmodule SecondAction do
    def run(parent) do
      send(parent, {:second_action, self()})
      {:second_action_done, parent}
    end
  end

  defmodule MultiActionSluice do
    @behaviour Sluice

    @impl Sluice
    def init(parent) do
      {:next, {:first, {FirstAction, :run, [parent]}}, %{parent: parent}}
    end

    @impl Sluice
    def handle_output({:first, {:first_action_done, parent}}, state) do
      {:next, {:second, {SecondAction, :run, [parent]}}, state}
    end

    def handle_output({:second, {:second_action_done, parent}}, _state) do
      send(parent, {:sluice_complete, self()})
      :stop
    end
  end

  # Test sluice: init failure
  defmodule FailInitSluice do
    @behaviour Sluice

    @impl Sluice
    def init(_) do
      {:stop, :init_failed}
    end

    # Never called, but required by behaviour
    @impl Sluice
    def handle_output(_output, _state) do
      :stop
    end
  end

  # Test sluice: returns a result
  defmodule ResultAction do
    def run(n) do
      {:done, n * 2}
    end
  end

  defmodule ResultSluice do
    @behaviour Sluice

    @impl Sluice
    def init(n) do
      {:next, {:result, {ResultAction, :run, [n]}}, %{}}
    end

    @impl Sluice
    def handle_output({:result, {:done, result}}, _state) do
      {:stop, result}
    end
  end

  # Test sluice: parallel actions from init
  defmodule ActionA do
    def run(parent) do
      send(parent, {:action_a_ran, self()})
      {:a_done, parent}
    end
  end

  defmodule ActionB do
    def run(parent) do
      send(parent, {:action_b_ran, self()})
      {:b_done, parent}
    end
  end

  defmodule ParallelInitSluice do
    @behaviour Sluice

    @impl Sluice
    def init(parent) do
      {:next, [{:action_a, {ActionA, :run, [parent]}}, {:action_b, {ActionB, :run, [parent]}}],
       %{parent: parent, results: []}}
    end

    @impl Sluice
    def handle_output(output, %{results: results} = state) do
      results = [output | results]

      if length(results) == 2 do
        send(state.parent, {:parallel_complete, self()})
        :stop
      else
        {:wait, %{state | results: results}}
      end
    end
  end

  # Test sluice: action crash
  defmodule CrashAction do
    def run(_) do
      raise "action crashed"
    end
  end

  defmodule CrashSluice do
    @behaviour Sluice

    @impl Sluice
    def init(parent) do
      {:next, {:crash, {CrashAction, :run, [parent]}}, %{parent: parent}}
    end

    @impl Sluice
    def handle_output({:crash, {:exception, reason}}, state) do
      send(state.parent, {:crashed, reason})
      :stop
    end
  end

  defmodule DuplicateTagSluice do
    @behaviour Sluice

    @impl Sluice
    def init(parent) do
      {:next,
       [
         {:duplicate, {ActionA, :run, [parent]}},
         {:duplicate, {ActionB, :run, [parent]}}
       ], %{parent: parent}}
    end

    @impl Sluice
    def handle_output(_output, _state) do
      :stop
    end
  end

  # Helpers for parallel/3 and sub/3
  defmodule Calls do
    def double(n), do: n * 2
    def crash(_), do: raise("boom")
    def sleep(ms), do: Process.sleep(ms)

    def block(parent) do
      send(parent, {:blocking, self()})
      Process.sleep(:infinity)
    end
  end

  defmodule ParallelSluice do
    @behaviour Sluice

    @impl Sluice
    def init({calls, opts}), do: {:next, Sluice.parallel(:all, calls, opts), %{}}

    @impl Sluice
    def handle_output({:all, results}, _state), do: {:stop, results}
  end

  defmodule DoubleSluice do
    @behaviour Sluice

    @impl Sluice
    def init(n), do: {:next, {:double, {Calls, :double, [n]}}, %{}}

    @impl Sluice
    def handle_output({:double, result}, _state), do: {:stop, result}
  end

  defmodule ParentSluice do
    @behaviour Sluice

    @impl Sluice
    def init(n), do: {:next, Sluice.sub(:child, DoubleSluice, n), %{}}

    @impl Sluice
    def handle_output({:child, {:ok, result}}, _state), do: {:stop, {:child_said, result}}
  end

  # Runs forever, reporting its server pid so tests can watch it.
  defmodule BlockingSluice do
    @behaviour Sluice

    @impl Sluice
    def init(parent) do
      send(parent, {:child_server, self()})
      {:next, {:block, {Calls, :block, [parent]}}, %{}}
    end

    @impl Sluice
    def handle_output(_output, _state), do: :stop
  end

  # Starts a blocking sub-sluice, then stops as soon as a short action finishes.
  defmodule AbandoningParentSluice do
    @behaviour Sluice

    @impl Sluice
    def init(parent) do
      {:next, [Sluice.sub(:child, BlockingSluice, parent), {:quick, {Calls, :sleep, [50]}}], %{}}
    end

    @impl Sluice
    def handle_output({:quick, _}, _state), do: :stop
  end

  describe "run/2" do
    test "runs a single action to completion" do
      assert :ok = Sluice.run(SingleActionSluice, self())
      assert_receive {:action_ran, _runner_pid}
      assert_receive {:sluice_complete, _server_pid}
    end

    test "runs multiple actions to completion" do
      assert :ok = Sluice.run(MultiActionSluice, self())
      assert_receive {:first_action, _}
      assert_receive {:second_action, _}
      assert_receive {:sluice_complete, _}
    end

    test "runs parallel actions from init" do
      assert :ok = Sluice.run(ParallelInitSluice, self())
      assert_receive {:action_a_ran, _}
      assert_receive {:action_b_ran, _}
      assert_receive {:parallel_complete, _}
    end

    test "returns {:error, reason} when init fails" do
      assert {:error, :init_failed} = Sluice.run(FailInitSluice, self())
    end

    test "handles action crashes via handle_output" do
      assert :ok = Sluice.run(CrashSluice, self())
      assert_receive {:crashed, reason}
      assert {%RuntimeError{}, _stacktrace} = reason
    end

    test "rejects duplicate tags among running actions" do
      parent = self()

      assert {:error, {:duplicate_running_action_tag, :duplicate}} =
               Sluice.run(DuplicateTagSluice, parent)
    end

    test "rejects duplicate initial actions during server startup" do
      assert {:error, {:duplicate_running_action_tag, :duplicate}} =
               Sluice.Server.start({DuplicateTagSluice, self()})
    end

    test "returns a result from sluice" do
      assert {:ok, 42} = Sluice.run(ResultSluice, 21)
    end
  end

  describe "parallel/3" do
    test "delivers every result together, keyed by name" do
      calls = [a: {Calls, :double, [1]}, b: {Calls, :double, [2]}, c: {Calls, :double, [3]}]

      assert {:ok, %{a: 2, b: 4, c: 6}} = Sluice.run(ParallelSluice, {calls, []})
    end

    test "accepts a map of calls" do
      calls = %{"x" => {Calls, :double, [5]}}

      assert {:ok, %{"x" => 10}} = Sluice.run(ParallelSluice, {calls, []})
    end

    test "a crashing call doesn't affect the others" do
      calls = [ok: {Calls, :double, [4]}, bad: {Calls, :crash, [nil]}]

      assert {:ok, %{ok: 8, bad: {:exception, {%RuntimeError{message: "boom"}, _}}}} =
               Sluice.run(ParallelSluice, {calls, []})
    end

    test "reports calls that time out" do
      calls = [fast: {Calls, :double, [1]}, slow: {Calls, :sleep, [1_000]}]

      assert {:ok, %{fast: 2, slow: {:exception, :timeout}}} =
               Sluice.run(ParallelSluice, {calls, timeout: 50})
    end

    test "runs calls concurrently" do
      calls = for i <- 1..10, do: {i, {Calls, :sleep, [100]}}

      {micros, {:ok, results}} = :timer.tc(fn -> Sluice.run(ParallelSluice, {calls, []}) end)

      assert map_size(results) == 10
      assert micros < 500_000
    end

    test "handles an empty set of calls" do
      assert {:ok, %{}} = Sluice.run(ParallelSluice, {[], []})
    end
  end

  describe "sub/3" do
    test "runs another sluice as an action" do
      assert {:ok, {:child_said, 42}} = Sluice.run(ParentSluice, 21)
    end

    test "sub-sluices can run in parallel" do
      calls = [one: Sluice.sub(DoubleSluice, 1), two: Sluice.sub(DoubleSluice, 2)]

      assert {:ok, %{one: {:ok, 2}, two: {:ok, 4}}} = Sluice.run(ParallelSluice, {calls, []})
    end

    test "a sub-sluice stops when its parent stops" do
      test = self()
      parent = Task.async(fn -> Sluice.run(AbandoningParentSluice, test) end)

      # Watch the child while the parent is still running (it stops after
      # its 50ms action).
      assert_receive {:child_server, child}
      ref = Process.monitor(child)

      assert :ok = Task.await(parent)
      assert_receive {:DOWN, ^ref, :process, ^child, {:shutdown, :owner_down}}
    end
  end

  describe "run/3 :owner" do
    test "stops the sluice when the owner exits" do
      parent = self()
      owner = spawn(fn -> Process.sleep(:infinity) end)

      runner =
        spawn(fn -> send(parent, {:result, Sluice.run(BlockingSluice, parent, owner: owner)}) end)

      assert_receive {:child_server, server}
      ref = Process.monitor(server)
      Process.exit(owner, :kill)

      assert_receive {:DOWN, ^ref, :process, ^server, {:shutdown, :owner_down}}
      assert_receive {:result, {:error, :owner_down}}
      refute Process.alive?(runner)
    end
  end

  describe "without Sluice's supervision tree" do
    test "the supervised API explains what's missing" do
      assert_raise ArgumentError, ~r/supervision tree/, fn -> Sluice.start(DoubleSluice, 1) end
      assert_raise ArgumentError, ~r/supervision tree/, fn -> Sluice.list() end
    end
  end

  describe "telemetry" do
    test "emits an action start event" do
      event = [:sluice, :action, :start]
      attach_telemetry(event)

      assert :ok = Sluice.run(SingleActionSluice, self())
      assert_receive {:telemetry, ^event, %{}, metadata}

      assert metadata == %{
               sluice: SingleActionSluice,
               tag: :single,
               call: {SendAction, :run, 1}
             }
    end

    test "emits an action output event" do
      event = [:sluice, :action, :output]
      attach_telemetry(event)

      parent = self()
      run = Task.async(fn -> Sluice.run(SingleActionSluice, parent) end)

      assert_receive {:telemetry, ^event, %{}, metadata}
      Task.await(run)

      assert metadata == %{
               sluice: SingleActionSluice,
               tag: :single,
               output: {:done, parent},
               call: {SendAction, :run, 1}
             }
    end

    test "emits an action exception event" do
      event = [:sluice, :action, :exception]
      attach_telemetry(event)

      assert :ok = Sluice.run(CrashSluice, self())
      assert_receive {:telemetry, ^event, %{}, metadata}

      assert metadata.sluice == CrashSluice
      assert metadata.tag == :crash
      assert metadata.call == {CrashAction, :run, 1}
      assert {%RuntimeError{}, _stacktrace} = metadata.reason
    end
  end

  describe "concurrent instances" do
    test "two sluices run independently" do
      parent = self()

      task1 = Task.async(fn -> Sluice.run(SingleActionSluice, parent) end)
      task2 = Task.async(fn -> Sluice.run(SingleActionSluice, parent) end)

      assert :ok = Task.await(task1)
      assert :ok = Task.await(task2)
    end
  end
end
