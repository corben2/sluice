defmodule Sluice.SupervisedTest do
  use ExUnit.Case, async: false

  setup do
    start_supervised!(Sluice)
    :ok
  end

  # An action that reports its pid, then waits to be let through.
  defmodule Gate do
    def wait(test) do
      send(test, {:gate, self()})

      receive do
        :open -> :opened
      end
    end
  end

  defmodule GateSluice do
    @behaviour Sluice

    @impl Sluice
    def init(test), do: {:next, {:gate, {Gate, :wait, [test]}}, %{phase: :gated}}

    @impl Sluice
    def handle_output({:gate, :opened}, _state), do: {:stop, :finished}
  end

  defmodule TreeParent do
    @behaviour Sluice

    @impl Sluice
    def init(test), do: {:next, Sluice.sub(:child, GateSluice, test), %{}}

    @impl Sluice
    def handle_output({:child, result}, _state), do: {:stop, {:child, result}}
  end

  defp eventually(fun, tries \\ 50) do
    cond do
      fun.() -> true
      tries == 0 -> false
      true -> Process.sleep(5) && eventually(fun, tries - 1)
    end
  end

  defp open_gate do
    assert_receive {:gate, gate}
    send(gate, :open)
  end

  test "start/3 runs a workflow in the background; await/2 gets its result" do
    assert {:ok, id} = Sluice.start(GateSluice, self(), subscribe: :result)
    assert is_binary(id)

    open_gate()
    assert {:ok, :finished} = Sluice.await(id)
  end

  test "start/3 takes an id, and refuses a duplicate" do
    assert {:ok, "job-1"} = Sluice.start(GateSluice, self(), id: "job-1", subscribe: :result)
    assert {:error, :already_started} = Sluice.start(GateSluice, self(), id: "job-1")

    open_gate()
    assert {:ok, :finished} = Sluice.await("job-1")
  end

  test "start/3 reports init failures" do
    defmodule BadInit do
      @behaviour Sluice
      @impl Sluice
      def init(_), do: {:stop, :nope}
      @impl Sluice
      def handle_output(_, _), do: :stop
    end

    assert {:error, :nope} = Sluice.start(BadInit, nil)
  end

  test "subscribers get each event, ending with the result" do
    {:ok, id} = Sluice.start(GateSluice, self())
    :ok = Sluice.subscribe(id)

    open_gate()

    assert_receive {:sluice, ^id, {:action_finished, :gate, :opened}}
    assert_receive {:sluice, ^id, {:stopped, {:ok, :finished}}}
  end

  test "subscribers see actions start" do
    defmodule TwoStep do
      @behaviour Sluice
      @impl Sluice
      def init(test), do: {:next, {:first, {Gate, :wait, [test]}}, test}
      @impl Sluice
      def handle_output({:first, _}, test), do: {:next, {:second, {Gate, :wait, [test]}}, test}
      def handle_output({:second, _}, _test), do: :stop
    end

    {:ok, id} = Sluice.start(TwoStep, self())
    :ok = Sluice.subscribe(id)

    open_gate()
    assert_receive {:sluice, ^id, {:action_finished, :first, :opened}}
    assert_receive {:sluice, ^id, {:action_started, :second, {Gate, :wait, 1}}}

    open_gate()
    assert_receive {:sluice, ^id, {:stopped, :ok}}
  end

  test "status/1 shows a running workflow" do
    {:ok, id} = Sluice.start(GateSluice, self(), subscribe: :result)
    assert_receive {:gate, gate}

    assert {:ok, status} = Sluice.status(id)
    assert %{id: ^id, module: GateSluice, parent: nil, status: :running} = status
    assert status.running == [:gate]
    assert status.actions_started == 1
    assert status.state == %{phase: :gated}
    assert %DateTime{} = status.started_at

    send(gate, :open)
    assert {:ok, :finished} = Sluice.await(id)
    assert {:error, :not_found} = Sluice.status(id)
  end

  test "sub-sluices are registered under their parent" do
    {:ok, parent} = Sluice.start(TreeParent, self())
    :ok = Sluice.subscribe(parent)
    assert_receive {:gate, _gate}

    assert_receive {:sluice, ^parent, {:child_started, child, GateSluice}}
    assert [%{id: ^child, module: GateSluice, parent: ^parent}] = Sluice.children(parent)

    ids = Enum.map(Sluice.list(), & &1.id)
    assert parent in ids
    assert child in ids

    assert {:ok, %{parent: ^parent}} = Sluice.status(child)
  end

  test "a finished sub-sluice's result reaches the parent" do
    {:ok, parent} = Sluice.start(TreeParent, self(), subscribe: :result)
    open_gate()

    assert {:ok, {:child, {:ok, :finished}}} = Sluice.await(parent)
  end

  test "cancel/1 stops a workflow and everything under it" do
    {:ok, parent} = Sluice.start(TreeParent, self())
    assert_receive {:gate, gate}
    [%{pid: child}] = Sluice.children(parent)

    gate_ref = Process.monitor(gate)
    child_ref = Process.monitor(child)
    awaiting = Task.async(fn -> Sluice.await(parent) end)
    # Let the task subscribe before cancelling.
    Process.sleep(20)

    assert :ok = Sluice.cancel(parent)

    assert {:error, :cancelled} = Task.await(awaiting)
    # The child is cancelled too (not just stopped because its owner went away),
    # so it's recorded as finished.
    assert_receive {:DOWN, ^child_ref, :process, ^child, {:shutdown, :cancelled}}
    assert_receive {:DOWN, ^gate_ref, :process, ^gate, _}
    # The registry drops stopped workflows a moment after they exit.
    assert eventually(fn -> Sluice.list() == [] end)
  end

  test "await/2 times out without stopping the workflow" do
    {:ok, id} = Sluice.start(GateSluice, self(), subscribe: :result)

    assert {:error, :timeout} = Sluice.await(id, 20)
    assert {:ok, %{status: :running}} = Sluice.status(id)

    open_gate()
    assert {:ok, :finished} = Sluice.await(id)
  end

  test "start/3 can subscribe the caller to every event" do
    {:ok, id} = Sluice.start(GateSluice, self(), subscribe: :all)

    assert_receive {:sluice, ^id, {:started, GateSluice}}
    assert_receive {:sluice, ^id, {:action_started, :gate, {Gate, :wait, 1}}}
    open_gate()
    assert_receive {:sluice, ^id, {:stopped, {:ok, :finished}}}
  end

  test "without a subscription, awaiting a finished workflow returns :not_found" do
    {:ok, id} = Sluice.start(GateSluice, self())
    :ok = Sluice.subscribe(id)
    open_gate()
    assert_receive {:sluice, ^id, {:stopped, _}}

    assert {:error, :not_found} = Sluice.await(id)
  end

  # From inside an action, starts a GateSluice in the background under the
  # current workflow, then waits at its own gate.
  defmodule Launcher do
    def launch(test) do
      Sluice.start(Sluice.SupervisedTest.GateSluice, test,
        id: Sluice.action_id(),
        parent: Sluice.workflow_id()
      )
    end
  end

  defmodule LaunchingSluice do
    @behaviour Sluice
    @impl Sluice
    def init(test), do: {:next, {:launch, {Launcher, :launch, [test]}}, test}
    @impl Sluice
    def handle_output({:launch, {:ok, _child}}, test),
      do: {:next, {:gate, {Sluice.SupervisedTest.Gate, :wait, [test]}}, test}

    def handle_output({:gate, _}, _), do: :stop
  end

  test "a workflow started with :parent joins the parent's tree" do
    {:ok, parent} = Sluice.start(LaunchingSluice, self(), id: "launcher", subscribe: :all)

    assert_receive {:sluice, "launcher", {:child_started, "launcher:1", GateSluice}}
    assert [%{id: "launcher:1", parent: "launcher"}] = Sluice.children(parent)
    assert {:ok, %{parent: "launcher"}} = Sluice.status("launcher:1")
  end

  test "cancelling a workflow cancels the ones started under it" do
    {:ok, _} = Sluice.start(LaunchingSluice, self(), id: "launcher")
    # Both gates: the child's and the launcher's own.
    assert_receive {:gate, _}
    assert_receive {:gate, _}
    child = Enum.find_value(Sluice.list(), &(&1.id == "launcher:1" && &1.pid))
    ref = Process.monitor(child)

    assert :ok = Sluice.cancel("launcher")

    assert_receive {:DOWN, ^ref, :process, ^child, {:shutdown, :cancelled}}
    assert eventually(fn -> Sluice.list() == [] end)
  end

  test "lookups on unknown ids return :not_found" do
    assert {:error, :not_found} = Sluice.await("nope")
    assert {:error, :not_found} = Sluice.status("nope")
    assert {:error, :not_found} = Sluice.subscribe("nope")
    assert {:error, :not_found} = Sluice.cancel("nope")
  end

  test "run/3 registers the workflow while it runs" do
    test = self()
    runner = Task.async(fn -> Sluice.run(GateSluice, test, id: "visible") end)

    assert_receive {:gate, gate}
    assert [%{id: "visible", module: GateSluice}] = Sluice.list()

    send(gate, :open)
    assert {:ok, :finished} = Task.await(runner)
  end

  test "a subscriber that exits is dropped" do
    {:ok, id} = Sluice.start(GateSluice, self(), subscribe: :result)
    subscriber = spawn(fn -> Sluice.subscribe(id) end)
    ref = Process.monitor(subscriber)
    assert_receive {:DOWN, ^ref, :process, ^subscriber, _}

    open_gate()
    assert {:ok, :finished} = Sluice.await(id)
  end
end
