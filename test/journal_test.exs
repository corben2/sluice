defmodule Sluice.JournalTest do
  use ExUnit.Case, async: false

  alias Sluice.Test.MemoryJournal

  setup do
    start_supervised!(Sluice)
    table = MemoryJournal.new()
    %{journal: {MemoryJournal, table}, table: table}
  end

  defmodule Steps do
    def step(test, name) do
      send(test, {:ran, name, Sluice.action_id()})
      name
    end

    def gate(test) do
      send(test, {:gate, self(), Sluice.action_id()})

      receive do
        :open -> :opened
      end
    end

    def id, do: Sluice.action_id()
  end

  # a, then a gate the test opens, then c.
  defmodule ThreeSteps do
    @behaviour Sluice

    @impl Sluice
    def init(test), do: {:next, {:a, {Steps, :step, [test, :a]}}, %{test: test, done: []}}

    @impl Sluice
    def handle_output({:a, :a}, state),
      do: {:next, {:b, {Steps, :gate, [state.test]}}, %{state | done: [:a | state.done]}}

    def handle_output({:b, :opened}, state),
      do: {:next, {:c, {Steps, :step, [state.test, :c]}}, %{state | done: [:b | state.done]}}

    def handle_output({:c, :c}, state), do: {:stop, Enum.reverse([:c | state.done])}
  end

  defmodule Parent do
    @behaviour Sluice

    @impl Sluice
    def init(test), do: {:next, Sluice.sub(:child, ThreeSteps, test), nil}

    @impl Sluice
    def handle_output({:child, result}, _), do: {:stop, {:child, result}}
  end

  defmodule Other do
    @behaviour Sluice
    @impl Sluice
    def init(_), do: {:next, [], nil}
    @impl Sluice
    def handle_output(_, _), do: :stop
  end

  defp pid_of(id), do: Enum.find_value(Sluice.list(), &(&1.id == id && &1.pid))

  defp crash(id) do
    pid = pid_of(id)
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}
  end

  defp open_gate do
    assert_receive {:gate, gate, _action_id}
    send(gate, :open)
  end

  test "records a run's events in order", %{journal: journal, table: table} do
    test = self()
    runner = Task.async(fn -> Sluice.run(ThreeSteps, test, id: "w", journal: journal) end)
    open_gate()
    assert {:ok, [:a, :b, :c]} = Task.await(runner)

    assert [
             {0, {:started, ThreeSteps, ^test, nil}},
             {1, {:action_started, :a, {Steps, :step, [^test, :a]}}},
             {2, {:action_finished, :a, :a}},
             {3, {:action_started, :b, {Steps, :gate, [^test]}}},
             {4, {:action_finished, :b, :opened}},
             {5, {:action_started, :c, _}},
             {6, {:action_finished, :c, :c}},
             {7, {:stopped, {:ok, [:a, :b, :c]}}}
           ] = MemoryJournal.events(table, "w")
  end

  test "running a finished id returns its result without running again", %{journal: journal} do
    test = self()
    runner = Task.async(fn -> Sluice.run(ThreeSteps, test, id: "w", journal: journal) end)
    open_gate()
    assert {:ok, [:a, :b, :c]} = Task.await(runner)
    assert_received {:ran, :a, _}
    assert_received {:ran, :c, _}

    assert {:ok, [:a, :b, :c]} = Sluice.run(ThreeSteps, test, id: "w", journal: journal)
    refute_received {:ran, _, _}

    assert {:error, {:already_finished, {:ok, [:a, :b, :c]}}} =
             Sluice.start(ThreeSteps, test, id: "w", journal: journal)
  end

  test "a crashed workflow resumes where it left off", %{journal: journal} do
    {:ok, "w"} = Sluice.start(ThreeSteps, self(), id: "w", journal: journal)
    assert_receive {:ran, :a, _}
    assert_receive {:gate, _gate, gate_id}

    crash("w")

    assert {:ok, "w"} = Sluice.resume("w", journal: journal, subscribe: :result)

    # a finished before the crash, so it isn't run again; the gate was still
    # running, so it is, with the same action id.
    refute_received {:ran, :a, _}
    assert_receive {:gate, gate, ^gate_id}
    send(gate, :open)

    assert {:ok, [:a, :b, :c]} = Sluice.await("w")
    assert_received {:ran, :c, _}
  end

  test "resume_all resumes top-level workflows, and children resume through them",
       %{journal: journal} do
    {:ok, "p"} = Sluice.start(Parent, self(), id: "p", journal: journal)
    assert_receive {:ran, :a, _}
    assert_receive {:gate, _gate, _}
    [%{id: child, pid: child_pid}] = Sluice.children("p")
    child_ref = Process.monitor(child_pid)

    crash("p")
    assert_receive {:DOWN, ^child_ref, :process, ^child_pid, {:shutdown, :owner_down}}

    assert [{"p", {:ok, "p"}}] = Sluice.resume_all(journal: journal)
    :ok = Sluice.subscribe("p")

    # The parent re-runs its sub-sluice action, which resumes the same child:
    # a finished before the crash, so only the gate runs again.
    assert_receive {:gate, gate, _}
    assert [%{id: ^child}] = Sluice.children("p")
    refute_received {:ran, :a, _}
    send(gate, :open)

    assert_receive {:sluice, "p", {:stopped, {:ok, {:child, {:ok, [:a, :b, :c]}}}}}
  end

  test "a cancelled workflow is finished and isn't resumed", %{journal: journal} do
    {:ok, "w"} = Sluice.start(ThreeSteps, self(), id: "w", journal: journal)
    assert_receive {:gate, _, _}
    :ok = Sluice.cancel("w")

    assert eventually(fn -> pid_of("w") == nil end)

    assert {:error, {:already_finished, {:error, :cancelled}}} =
             Sluice.resume("w", journal: journal)

    assert Sluice.resume_all(journal: journal) == []
  end

  test "resuming checks that the workflow makes the same decisions", %{
    journal: journal,
    table: table
  } do
    MemoryJournal.put(table, "w", [
      {0, {:started, ThreeSteps, self(), nil}},
      {1, {:action_started, :not_what_init_does, {Steps, :step, [self(), :x]}}}
    ])

    assert {:error, {:nondeterministic, _details}} = Sluice.resume("w", journal: journal)
  end

  test "an id can't be resumed as a different workflow", %{journal: journal, table: table} do
    MemoryJournal.put(table, "w", [{0, {:started, ThreeSteps, self(), nil}}])

    assert {:error, {:module_mismatch, ThreeSteps}} =
             Sluice.run(Other, nil, id: "w", journal: journal)
  end

  test "resume and resume_all report what they can't do", %{journal: journal} do
    assert {:error, :not_found} = Sluice.resume("nope", journal: journal)
    assert {:error, :no_journal} = Sluice.resume("nope", journal: nil)
    assert Sluice.resume_all(journal: nil) == []
  end

  test "await/2 reads a finished workflow's result from the default journal",
       %{journal: journal} do
    Application.put_env(:sluice, :journal, journal)
    on_exit(fn -> Application.delete_env(:sluice, :journal) end)

    test = self()
    runner = Task.async(fn -> Sluice.run(ThreeSteps, test, id: "w") end)
    open_gate()
    Task.await(runner)

    assert {:ok, [:a, :b, :c]} = Sluice.await("w")
  end

  test "action ids are stable and distinct within parallel calls" do
    defmodule ParallelIds do
      @behaviour Sluice
      @impl Sluice
      def init(_),
        do: {:next, Sluice.parallel(:ids, one: {Steps, :id, []}, two: {Steps, :id, []}), nil}

      @impl Sluice
      def handle_output({:ids, ids}, _), do: {:stop, ids}
    end

    assert {:ok, %{one: "x:1:one", two: "x:1:two"}} = Sluice.run(ParallelIds, nil, id: "x")
  end

  test "action_id/0 and workflow_id/0 are nil outside an action" do
    assert Sluice.action_id() == nil
    assert Sluice.workflow_id() == nil
  end

  test "workflow_id/0 names the workflow an action belongs to" do
    defmodule WhoAmI do
      @behaviour Sluice
      @impl Sluice
      def init(_), do: {:next, {:me, {Sluice, :workflow_id, []}}, nil}
      @impl Sluice
      def handle_output({:me, id}, _), do: {:stop, id}
    end

    assert {:ok, "me"} = Sluice.run(WhoAmI, nil, id: "me")
  end

  test "a journal that fails stops the workflow without marking it finished" do
    defmodule FullJournal do
      @behaviour Sluice.Journal
      @impl true
      def append(_config, _id, 0, _event), do: :ok
      def append(_config, _id, _seq, _event), do: {:error, :disk_full}
      @impl true
      def load(_config, _id), do: {:ok, []}
      @impl true
      def incomplete(_config), do: {:ok, []}
    end

    assert {:error, {:journal, :disk_full}} =
             Sluice.run(ThreeSteps, self(), journal: {FullJournal, nil})
  end

  defp eventually(fun, tries \\ 50) do
    cond do
      fun.() -> true
      tries == 0 -> false
      true -> Process.sleep(5) && eventually(fun, tries - 1)
    end
  end
end
