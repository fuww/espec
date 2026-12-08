defmodule RunnerPoolTest do
  # async: false because these tests share named agents and mutate global config.
  use ExUnit.Case, async: false

  alias ESpec.Runner

  # Async examples that rendezvous with the coordinator: each signals that it has
  # started, then blocks until released. Used to observe cross-file concurrency
  # deterministically (no wall-clock timing).
  defmodule PoolA do
    use ESpec, async: true

    it "a async" do
      send(Agent.get(:runner_pool_coordinator, & &1), {:started, self()})

      receive do
        :go -> :ok
      after
        5000 -> raise "PoolA example was never released"
      end
    end
  end

  defmodule PoolB do
    use ESpec, async: true

    it "b async" do
      send(Agent.get(:runner_pool_coordinator, & &1), {:started, self()})

      receive do
        :go -> :ok
      after
        5000 -> raise "PoolB example was never released"
      end
    end
  end

  # Modules that record their hook/example order into a named collector, used to
  # assert before_all/after_all bracketing.
  defmodule ModA do
    use ESpec, async: true

    before_all(do: Agent.update(:runner_pool_events, &[{:before_all, :a} | &1]))
    after_all(do: Agent.update(:runner_pool_events, &[{:after_all, :a} | &1]))

    it("a", do: Agent.update(:runner_pool_events, &[{:example, :a} | &1]))
  end

  defmodule ModB do
    use ESpec, async: true

    before_all(do: Agent.update(:runner_pool_events, &[{:before_all, :b} | &1]))
    after_all(do: Agent.update(:runner_pool_events, &[{:after_all, :b} | &1]))

    it("b", do: Agent.update(:runner_pool_events, &[{:example, :b} | &1]))
  end

  defmodule ModC do
    use ESpec, async: true

    it("c", do: Agent.update(:runner_pool_events, &[{:example, :c} | &1]))
  end

  defmodule MixedSpec do
    use ESpec

    it "async example", async: true do
      :async
    end

    it "sync example" do
      :sync
    end
  end

  defmodule PlainOnlySpec do
    use ESpec

    it("plain", do: :ok)
  end

  setup do
    test_pid = self()
    {:ok, _} = Agent.start(fn -> test_pid end, name: :runner_pool_coordinator)
    {:ok, _} = Agent.start(fn -> [] end, name: :runner_pool_events)

    on_exit(fn ->
      Agent.stop(:runner_pool_coordinator)
      Agent.stop(:runner_pool_events)
    end)

    :ok
  end

  test "pools async examples from different files and runs them concurrently" do
    # A limit >= 2 so the pool, not the concurrency cap, decides whether the two
    # files' examples can run together.
    on_exit(fn -> Application.delete_env(:espec, :async_cases) end)
    ESpec.Configuration.add(async_cases: 8)

    parent = self()
    spawn(fn -> send(parent, {:results, Runner.run_suites([PoolA, PoolB], [], false)}) end)

    # Both files' async examples start before either is released. If the files ran
    # one after another instead of sharing a pool, the second :started would never
    # arrive and this would fail.
    pids =
      for _ <- 1..2 do
        assert_receive {:started, pid}, 2000
        pid
      end

    assert length(Enum.uniq(pids)) == 2

    Enum.each(pids, &send(&1, :go))
    assert_receive {:results, results}, 2000
    assert length(results) == 2
    assert Enum.all?(results, &(&1.status == :success))
  end

  test "brackets each file's examples with its before_all and after_all" do
    Runner.run_suites([ModA, ModB], [], false)
    events = Agent.get(:runner_pool_events, &Enum.reverse/1)

    for mod <- [:a, :b] do
      assert Enum.count(events, &(&1 == {:before_all, mod})) == 1
      assert Enum.count(events, &(&1 == {:after_all, mod})) == 1

      before_idx = Enum.find_index(events, &(&1 == {:before_all, mod}))
      example_idx = Enum.find_index(events, &(&1 == {:example, mod}))
      after_idx = Enum.find_index(events, &(&1 == {:after_all, mod}))

      assert before_idx < example_idx
      assert example_idx < after_idx
    end
  end

  test "runs a file with before_all or after_all on its own" do
    Runner.run_suites([ModA, ModB, ModC], [], false)
    events = Agent.get(:runner_pool_events, &Enum.reverse/1)

    for mod <- [:a, :b] do
      between_hooks =
        events
        |> Enum.drop_while(&(&1 != {:before_all, mod}))
        |> Enum.take_while(&(&1 != {:after_all, mod}))
        |> Enum.drop(1)

      assert between_hooks == [{:example, mod}]
    end
  end

  test "runs both the async and sync examples of a mixed file" do
    results = Runner.run_suites([MixedSpec], [], false)

    assert length(results) == 2
    assert Enum.all?(results, &(&1.status == :success))
  end

  test "keeps working when there are no async examples to pool" do
    results = Runner.run_suites([PlainOnlySpec], [], false)

    assert length(results) == 1
    assert Enum.all?(results, &(&1.status == :success))
  end
end
