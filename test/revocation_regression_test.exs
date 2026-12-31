defmodule Flock.RevocationRegressionTest do
  use ExUnit.Case, async: true

  alias Flock.Session
  alias FlockLab.Worker

  @server Flock.RevocationRegressionTest.Server
  @moduletag capture_log: true

  test "session loss revokes a running worker while an unrelated init is blocked" do
    on_exit(fn -> :persistent_term.erase({Flock, @server}) end)

    start_supervised!(
      {Flock,
       name: @server, namespace: __MODULE__, connection: FlockLab.config(), interval: 5_000}
    )

    assert :ready = Flock.status(@server)
    start_supervised!(Flock.singleton({Worker, self()}, flock: @server, key: :healthy))
    assert_receive {:started, worker}, 500
    assert :ready = Flock.status(@server)
    assert :pong = GenServer.call(worker, :ping)

    session = :sys.get_state(@server).session
    assert {:ok, backend} = Session.heartbeat(session, 500)
    lock_id = Session.id(__MODULE__, :healthy)
    observer = start_supervised!({Postgrex, FlockLab.config()})

    assert [[false]] =
             Postgrex.query!(observer, "SELECT pg_try_advisory_lock($1::bigint)", [lock_id]).rows

    worker_ref = Process.monitor(worker)
    session_ref = Process.monitor(session)
    parent = self()
    gate = make_ref()

    start_supervised!(
      Flock.singleton({Agent, fn -> await_release(parent, gate) end},
        flock: @server,
        key: :blocked
      )
    )

    assert_receive {:initializing, ^gate, blocked}, 500

    try do
      assert [[true]] =
               Postgrex.query!(observer, "SELECT pg_terminate_backend($1, $2)", [backend, 500]).rows

      # The observer can acquire the real lock before the old init is released.
      assert [[true]] =
               Postgrex.query!(observer, "SELECT pg_try_advisory_lock($1::bigint)", [lock_id]).rows

      # Drive session failure detection directly, independent of coordinator progress.
      assert :error = Session.heartbeat(session, 500)
      assert_receive {:DOWN, ^session_ref, :process, ^session, _}, 500

      # Revocation must not depend on an unrelated worker completing init.
      assert_receive {:DOWN, ^worker_ref, :process, ^worker, _}, 500
    after
      send(blocked, {:release, gate})
    end
  end

  defp await_release(parent, gate) do
    ref = Process.monitor(parent)
    send(parent, {:initializing, gate, self()})

    receive do
      {:release, ^gate} ->
        Process.demonitor(ref, [:flush])
        :ok

      {:DOWN, ^ref, :process, ^parent, _} ->
        exit(:shutdown)
    end
  end
end
