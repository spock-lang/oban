defmodule Oban.TimerMultiplicationLeakReproTest do
  use ExUnit.Case, async: false

  alias Oban.{Config, Peers.Global, Sonar}

  setup_all do
    {:ok, _} = Application.ensure_all_started(:oban)
    :ok
  end

  defp start_conf_and_notifier(prefix) do
    name = :"#{prefix}_#{System.unique_integer([:positive])}"

    conf = %Config{
      name: name,
      node: "#{prefix}@node1",
      engine: Oban.Engines.Basic,
      notifier: {Oban.Notifiers.Isolated, []},
      peer: false,
      repo: nil,
      prefix: "public",
      testing: :disabled
    }

    {:ok, _} = Registry.register(Oban.Registry, name, conf)

    {:ok, notifier} =
      Oban.Notifiers.Isolated.start_link(
        conf: conf,
        name: Oban.Registry.via(name, Oban.Notifier)
      )

    on_exit(fn ->
      try do
        if Process.alive?(notifier), do: GenServer.stop(notifier, :normal, 1_000)
      catch
        :exit, _ -> :ok
      end

      Registry.unregister(Oban.Registry, name)
    end)

    conf
  end

  test "Oban.Sonar cancels existing timer when :ping is called so timers do not multiply" do
    conf = start_conf_and_notifier(:sonar_repro)
    {:ok, sonar} = Sonar.start_link(conf: conf, min_interval: 5_000, max_interval: 60_000)

    on_exit(fn ->
      try do
        if Process.alive?(sonar), do: GenServer.stop(sonar, :normal, 1_000)
      catch
        :exit, _ -> :ok
      end
    end)

    t1 = :sys.get_state(sonar).timer
    assert is_reference(t1)
    assert Process.read_timer(t1) != false

    :ok = GenServer.call(sonar, :ping)
    t2 = :sys.get_state(sonar).timer
    assert is_reference(t2)
    assert t2 != t1

    assert Process.read_timer(t1) == false,
           "Previous Sonar timer #{inspect(t1)} remained armed after :ping (timer leak / multiplication)!"
  end

  test "Oban.Peers.Global cancels existing election timer on leader down notification" do
    conf = start_conf_and_notifier(:global_peer_repro)
    {:ok, peer} = Global.start_link(conf: conf, interval: 60_000)

    on_exit(fn ->
      try do
        if Process.alive?(peer), do: GenServer.stop(peer, :normal, 1_000)
      catch
        :exit, _ -> :ok
      end
    end)

    t1 = :sys.get_state(peer).timer
    assert is_reference(t1)
    assert Process.read_timer(t1) != false

    send(peer, {:notification, :leader, %{"down" => inspect(conf.name)}})
    t2 = :sys.get_state(peer).timer
    assert is_reference(t2)
    assert t2 != t1

    assert Process.read_timer(t1) == false,
           "Previous Global peer election timer #{inspect(t1)} remained armed after leader down notification!"
  end
end
