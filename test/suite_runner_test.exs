defmodule SuiteRunnerTest do
  # async: false because the barrier tests use a shared named coordinator and some
  # tests mutate global config.
  use ExUnit.Case, async: false

  alias ESpec.SuiteRunner

  # Each example signals the coordinator that it has started, then blocks until it is
  # released. This lets a test observe how many examples run *at the same time*
  # without relying on wall-clock timing.
  defmodule BarrierSpec do
    use ESpec, async: true

    defp rendezvous do
      send(Agent.get(:suite_runner_coordinator, & &1), {:started, self()})

      receive do
        :go -> :ok
      after
        5000 -> raise "example was never released"
      end
    end

    it("barrier 1", do: rendezvous())
    it("barrier 2", do: rendezvous())
    it("barrier 3", do: rendezvous())
    it("barrier 4", do: rendezvous())
  end

  defmodule PlainSpec do
    use ESpec

    it("a", do: :ok)
    it("b", do: :ok)
  end

  setup do
    test_pid = self()
    {:ok, _} = Agent.start(fn -> test_pid end, name: :suite_runner_coordinator)
    on_exit(fn -> Agent.stop(:suite_runner_coordinator) end)
    :ok
  end

  test "run_async/2 runs the examples concurrently" do
    examples = BarrierSpec.examples()
    parent = self()
    spawn(fn -> send(parent, {:results, SuiteRunner.run_async(examples, 4)}) end)

    # All four examples start before any is released - only possible if they run at
    # the same time.
    pids =
      for _ <- 1..4 do
        assert_receive {:started, pid}, 2000
        pid
      end

    assert length(Enum.uniq(pids)) == 4

    Enum.each(pids, &send(&1, :go))
    assert_receive {:results, results}, 2000
    assert length(results) == 4
    assert Enum.all?(results, &(&1.status == :success))
  end

  test "run_async/2 never runs more than max_concurrency examples at once" do
    examples = BarrierSpec.examples()
    parent = self()
    spawn(fn -> send(parent, {:results, SuiteRunner.run_async(examples, 2)}) end)

    # Only two examples may run at once.
    assert_receive {:started, p1}, 2000
    assert_receive {:started, p2}, 2000
    # No third example starts while the first two are still blocked.
    refute_receive {:started, _}, 200

    # Releasing the first two frees both slots for the remaining examples.
    send(p1, :go)
    send(p2, :go)
    assert_receive {:started, p3}, 2000
    assert_receive {:started, p4}, 2000
    refute_receive {:started, _}, 100
    send(p3, :go)
    send(p4, :go)

    assert_receive {:results, results}, 2000
    assert length(results) == 4
    assert Enum.all?(results, &(&1.status == :success))
  end

  test "run_sync/1 runs the examples sequentially and returns their results" do
    results = SuiteRunner.run_sync(PlainSpec.examples())

    assert length(results) == 2
    assert Enum.all?(results, &(&1.status == :success))
  end

  test "async_max_concurrency/0 defaults to the online scheduler count" do
    assert SuiteRunner.async_max_concurrency() == System.schedulers_online()
  end

  test "async_max_concurrency/0 respects the :async_cases config" do
    on_exit(fn -> Application.delete_env(:espec, :async_cases) end)
    ESpec.Configuration.add(async_cases: 3)

    assert SuiteRunner.async_max_concurrency() == 3
  end

  test "examples_to_run/3 returns the module's runnable examples without running them" do
    examples = SuiteRunner.examples_to_run(PlainSpec, [], false)

    assert length(examples) == 2
    assert Enum.all?(examples, &(&1.status == :new))
  end
end
