defmodule Flock.GroupRestartRegressionTest do
  use ExUnit.Case, async: true

  @moduletag capture_log: true

  setup do
    options = %{
      name: :peer.random_name(),
      host: ~c"127.0.0.1",
      longnames: true,
      connection: :standard_io,
      args: [~c"+S", ~c"2", ~c"-setcookie", Atom.to_charlist(Node.get_cookie())]
    }

    {:ok, peer, remote} = :peer.start(options)
    on_exit(fn -> if Process.alive?(peer), do: :peer.stop(peer) end)
    :ok = :peer.call(peer, :code, :add_paths, [:code.get_path()])
    {:ok, _} = :peer.call(peer, Application, :ensure_all_started, [:flock_otp])

    for file <- ~w(peer worker) do
      :peer.call(peer, Code, :require_file, [Path.join(__DIR__, "support/#{file}.exs")])
    end

    assert Node.connect(remote)
    %{peer: peer}
  end

  test "a process-group restart does not disrupt a healthy locked worker", %{peer: peer} do
    children = [
      {Flock, namespace: __MODULE__, connection: FlockLab.config(), interval: 5_000},
      Flock.singleton({FlockLab.Worker, self()}, key: :worker)
    ]

    assert {:ok, _} = :peer.call(peer, FlockLab.Peer, :start, [children])
    assert_receive {:started, worker}, 500
    coordinator = :peer.call(peer, Process, :whereis, [Flock])
    assert :ready = Flock.status(coordinator)
    assert ^worker = :peer.call(peer, Flock, :whereis, [:worker])
    assert :pong = GenServer.call(worker, :ping)

    # Restart the real scope only in this disposable VM, not the shared test VM.
    scope = :peer.call(peer, Process, :whereis, [Flock.Groups])
    assert {:links, [supervisor]} = :peer.call(peer, Process, :info, [scope, :links])
    assert {Flock.Groups, scope, :worker, [:pg]} in Supervisor.which_children(supervisor)
    assert :ok = Supervisor.terminate_child(supervisor, Flock.Groups)
    assert {:ok, replacement} = Supervisor.restart_child(supervisor, Flock.Groups)
    refute replacement == scope
    assert :pong = GenServer.call(worker, :ping)

    # A reconciliation round should restore visibility without discarding ownership.
    send(coordinator, :tick)
    assert :ready = Flock.status(coordinator)
    assert ^worker = :peer.call(peer, Flock, :whereis, [:worker])
    assert :pong = GenServer.call(worker, :ping)
  end
end
