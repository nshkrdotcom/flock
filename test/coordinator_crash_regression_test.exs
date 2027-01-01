defmodule Flock.CoordinatorCrashRegressionTest do
  use ExUnit.Case
  @behaviour Flock.Checkpoint

  alias Flock.Session
  alias FlockLab.{Gate, Worker}

  @moduletag capture_log: true

  setup do
    start_supervised!({Flock, repo: FlockLab, interval: 25})
    assert :ready = Flock.status()
    :ok
  end

  test "a blocked init cannot outlive coordinator death and replacement publication" do
    start_supervised!(Flock.singleton({Gate, {self(), :job}}, key: :job))
    assert_receive {:initializing, original}, 500

    try do
      Process.exit(Process.whereis(Flock), :kill)
      assert_receive {:initializing, replacement}, 750
      send(replacement, :open)
      assert FlockLab.eventually(fn -> Flock.whereis(:job) == replacement end)
      refute Process.alive?(original)
      refute_received {:initializing, _}
    after
      send(original, :open)
    end
  end

  test "a checkpoint read finishing after coordinator death cannot launch another worker" do
    key = {:load, self()}

    start_supervised!(
      Flock.singleton({Worker, self()},
        key: key,
        handoff_timeout: 1500,
        checkpoint: [adapter: __MODULE__]
      )
    )

    assert_receive {:loading, original}, 500
    coordinator = Process.whereis(Flock)
    lock_id = Session.id(FlockLab, key)
    runner = :sys.get_state(coordinator).active[lock_id].runner
    monitor = Process.monitor(runner)
    Process.exit(coordinator, :kill)
    assert_receive {:loading, current}, 750
    send(current, :finish)
    assert_receive {:started, replacement}, 500
    assert FlockLab.eventually(fn -> Flock.whereis(key) == replacement end)
    # Release the old read only once the replacement is visible and the lock is held.
    probe = start_supervised!({Session, FlockLab.config()})
    assert {:ok, false} = Session.try_lock(probe, lock_id, 500)
    send(original, :finish)
    assert_receive {:DOWN, ^monitor, :process, ^runner, _}, 500
    assert :pong = GenServer.call(replacement, :ping)
    refute_receive {:started, _}, 50
  end

  @impl true
  def load({FlockLab, {:load, parent}}) do
    send(parent, {:loading, self()})

    receive do
      :finish -> :not_found
    end
  end

  @impl true
  def save(_, _), do: :ok
end
