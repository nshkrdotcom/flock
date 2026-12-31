defmodule Flock.NamespaceRegressionTest do
  use ExUnit.Case, async: true

  alias FlockLab.Worker

  @server Flock.NamespaceRegressionTest.Server

  test "a rejected coordinator start cannot change the live coordinator's registry" do
    on_exit(fn -> :persistent_term.erase({Flock, @server}) end)

    options = [
      name: @server,
      namespace: __MODULE__,
      connection: FlockLab.config(),
      interval: 5_000
    ]

    start_supervised!({Flock, options})
    assert :ready = Flock.status(@server)
    start_supervised!(Flock.singleton({Worker, self()}, flock: @server, key: :worker))
    assert_receive {:started, worker}, 500
    assert :ready = Flock.status(@server)
    assert Flock.whereis(:worker, @server) == worker
    coordinator = Process.whereis(@server)

    conflicting = Keyword.put(options, :namespace, {__MODULE__, :other})
    assert {:error, _} = start_supervised({Flock, conflicting}, id: :conflicting)

    assert Process.whereis(@server) == coordinator
    assert :ready = Flock.status(@server)
    assert :pong = GenServer.call(worker, :ping)
    assert Flock.whereis(:worker, @server) == worker
  end
end
