defmodule Flock.CommittedHandoffRegressionTest do
  use ExUnit.Case, async: true

  alias Flock.Handoff.Context
  alias Flock.Session
  alias FlockLab.Resumable

  @behaviour Flock.Checkpoint

  @receiver Flock.CommittedHandoffRegressionTest.Receiver
  @standby Flock.CommittedHandoffRegressionTest.Standby

  test "a rejected committed snapshot cannot strand a key with a valid checkpoint" do
    on_exit(fn ->
      :persistent_term.erase({Flock, @receiver})
      :persistent_term.erase({Flock, @standby})
    end)

    :ets.new(__MODULE__, [:named_table, :public])

    namespace = __MODULE__
    key = :video
    lock_id = Session.id(namespace, key)
    checkpoint = {%Context{reason: :checkpoint, key: key, version: 1}, 42}
    assert :ok = save({namespace, key}, checkpoint)

    probe = start_supervised!({Session, FlockLab.config()})
    assert {:ok, true} = Session.try_lock(probe, lock_id, 500)
    start_candidate(@receiver, namespace, key)

    token = make_ref()
    snapshot = {%Context{reason: :manual, key: key, version: 1}, :invalid}
    assert :ok = GenServer.call(@receiver, {:stage, lock_id, token, snapshot})
    start_candidate(@standby, namespace, key)
    assert Flock.whereis(key, @standby) == nil

    assert {:ok, true} = Session.unlock(probe, lock_id, 500)
    send(@receiver, {:commit, lock_id, token})
    assert :ready = Flock.status(@receiver)
    assert_receive {:restore, rejected, %Context{reason: :manual}, :invalid}, 500
    refute Process.alive?(rejected)
    assert Flock.whereis(key, @receiver) == nil

    # The rejected restore released the real database lock.
    assert {:ok, true} = Session.try_lock(probe, lock_id, 500)
    assert {:ok, true} = Session.unlock(probe, lock_id, 500)

    # Deliver the original offer's expiry and advance one reconciliation round.
    send(@receiver, {:expire, lock_id, token})
    assert :ready = Flock.status(@receiver)
    send(@standby, :tick)
    assert :ready = Flock.status(@standby)

    recovered = Flock.whereis(key, @standby)
    receiving = :pg.get_members(Flock.Groups, {namespace, :receiving, lock_id})

    assert is_pid(recovered),
           "no recovery despite a free lock and a valid checkpoint; receiving=#{inspect(receiving)}"

    assert GenServer.call(recovered, :read) == 42
  end

  @impl Flock.Checkpoint
  def save(key, snapshot) do
    true = :ets.insert(__MODULE__, {key, snapshot})
    :ok
  end

  @impl Flock.Checkpoint
  def load(key) do
    case :ets.lookup(__MODULE__, key) do
      [{^key, snapshot}] -> {:ok, snapshot}
      [] -> :not_found
    end
  end

  defp start_candidate(server, namespace, key) do
    options = [
      name: server,
      namespace: namespace,
      connection: FlockLab.config(),
      interval: 5_000
    ]

    start_supervised!({Flock, options}, id: server)
    assert :ready = Flock.status(server)

    start_supervised!(
      Flock.singleton({Resumable, self()},
        flock: server,
        key: key,
        handoff: true,
        checkpoint: [adapter: __MODULE__]
      )
    )

    assert :ready = Flock.status(server)
  end
end
