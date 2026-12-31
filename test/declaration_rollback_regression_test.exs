defmodule Flock.DeclarationRollbackRegressionTest do
  use ExUnit.Case, async: true

  alias Flock.DynamicSupervisor, as: Pool
  alias Flock.Session
  alias FlockLab.Worker

  @primary __MODULE__.Primary
  @standby __MODULE__.Standby
  @pool __MODULE__.Pool
  @other_pool __MODULE__.OtherPool

  test "a failed broadcast cannot withdraw a concurrent successful declaration" do
    on_exit(fn ->
      :persistent_term.erase({Flock, @primary})
      :persistent_term.erase({Flock, @standby})
    end)

    key = :worker
    lock_id = Session.id(__MODULE__, key)
    probe = start_supervised!({Session, FlockLab.config()})
    assert {:ok, true} = Session.try_lock(probe, lock_id, 500)

    start_coordinator(@primary)
    start_coordinator(@standby)
    local = start_supervised!({Pool, name: @pool, flock: @primary})
    other = start_supervised!({Pool, name: @other_pool, flock: @standby})
    group = {__MODULE__, :pool, @pool}
    :ok = :pg.join(Flock.Groups, group, other)
    assert Enum.sort(:pg.get_members(Flock.Groups, group)) == [local, other]

    # The second pool's preflight succeeds, but its coordinator rejects the key.
    start_supervised!(Flock.singleton({Agent, &Map.new/0}, flock: @standby, key: key))
    assert :ready = Flock.status(@standby)
    :ok = :sys.suspend(@standby)

    {request, worker} =
      try do
        assert {:ok, true} = Session.unlock(probe, lock_id, 500)
        assert 1 = :erlang.trace(other, true, [:receive])
        child = {Worker, self()}
        request = Task.async(fn -> Pool.ensure_child(@pool, child, key: key) end)

        assert_receive {:trace, ^other, :receive, {:"$gen_call", _, {:add, ^key, _}}}, 500
        assert_receive {:started, worker}, 500
        assert :ready = Flock.status(@primary)
        assert Flock.whereis(key, @primary) == worker

        # Model a membership change while the first broadcast is in flight.
        # The first caller retains its target snapshot; the second sees only local.
        :ok = :pg.leave(Flock.Groups, group, other)
        assert {:ok, ^worker} = Pool.ensure_child(@pool, child, key: key, timeout: 500)
        {request, worker}
      after
        :erlang.trace(other, false, [:receive])
        :ok = :sys.resume(@standby)
      end

    assert {:error, :conflict} = Task.await(request, 500)
    assert :ready = Flock.status(@primary)
    assert Flock.whereis(key, @primary) == worker
    assert :pong = GenServer.call(worker, :ping)
  end

  defp start_coordinator(server) do
    start_supervised!(
      {Flock,
       name: server, namespace: __MODULE__, connection: FlockLab.config(), interval: 5_000},
      id: server
    )

    assert :ready = Flock.status(server)
  end
end
