defmodule Oban.Queues.ProducerShutdownResumeReproTest do
  use ExUnit.Case, async: false

  alias Oban.Job
  alias Oban.Queues.Producer

  defmodule InMemEngine do
    @behaviour Oban.Engine
    alias Oban.Engines.Basic

    @impl true
    def init(conf, opts), do: Basic.init(conf, opts)
    @impl true
    def put_meta(conf, meta, key, value), do: Basic.put_meta(conf, meta, key, value)
    @impl true
    def check_meta(conf, meta, running), do: Basic.check_meta(conf, meta, running)
    @impl true
    def refresh(conf, meta), do: Basic.refresh(conf, meta)
    @impl true
    def shutdown(conf, meta), do: Basic.shutdown(conf, meta)

    @impl true
    def fetch_jobs(_conf, %{paused: true} = meta, _running), do: {:ok, {meta, []}}
    def fetch_jobs(_conf, %{limit: limit} = meta, running) when map_size(running) >= limit, do: {:ok, {meta, []}}

    def fetch_jobs(conf, meta, running) do
      tab = conf.name
      demand = meta.limit - map_size(running)

      jobs =
        :ets.tab2list(tab)
        |> Enum.filter(fn
          {:ack_delay_ms, _} -> false
          {_id, j} -> j.state == "available" and j.queue == meta.queue
        end)
        |> Enum.sort_by(fn {id, _} -> id end)
        |> Enum.take(demand)
        |> Enum.map(fn {id, j} ->
          j2 = %{j | state: "executing", attempt: j.attempt + 1, attempted_at: DateTime.utc_now(), scheduled_at: DateTime.utc_now()}
          :ets.insert(tab, {id, j2})
          j2
        end)

      {:ok, {meta, jobs}}
    end

    defp finish(conf, job, state) do
      case :ets.lookup(conf.name, :ack_delay_ms) do
        [{:ack_delay_ms, ms}] when ms > 0 -> Process.sleep(ms)
        _ -> :ok
      end

      case :ets.lookup(conf.name, job.id) do
        [{id, j}] -> :ets.insert(conf.name, {id, %{j | state: state}})
        _ -> :ok
      end

      :ok
    end

    @impl true
    def complete_job(conf, job), do: finish(conf, job, "completed")
    @impl true
    def discard_job(conf, job), do: finish(conf, job, "discarded")
    @impl true
    def error_job(conf, job, _sec), do: finish(conf, job, "retryable")
    @impl true
    def snooze_job(conf, job, _sec), do: finish(conf, job, "scheduled")
    @impl true
    def cancel_job(conf, job), do: finish(conf, job, "cancelled")
    @impl true
    def insert_job(_conf, _cs, _opts), do: {:error, :unimplemented}
    @impl true
    def insert_all_jobs(_conf, _cs, _opts), do: []
    @impl true
    def stage_jobs(_conf, _q, _opts), do: {:ok, []}
    @impl true
    def prune_jobs(_conf, _q, _opts), do: {:ok, []}
    @impl true
    def retry_job(_conf, _job), do: :ok
    @impl true
    def retry_all_jobs(_conf, _q), do: {:ok, []}
    @impl true
    def cancel_all_jobs(_conf, _q), do: {:ok, []}
    @impl true
    def delete_job(_conf, _job), do: :ok
    @impl true
    def delete_all_jobs(_conf, _q), do: {:ok, []}
    @impl true
    def check_available(_conf), do: {:ok, []}
  end

  defmodule TestWorker do
    use Oban.Worker

    @impl Oban.Worker
    def perform(%Oban.Job{args: %{"mode" => "crash"}}) do
      Process.exit(self(), :boom)
    end

    def perform(%Oban.Job{args: %{"mode" => "block", "test_pid" => pid}}) do
      send(pid, {:started, self()})

      receive do
        :finish -> :ok
      after
        2_000 -> :ok
      end
    end
  end

  setup_all do
    {:ok, _} = Application.ensure_all_started(:oban)
    :ok
  end

  defp start_producer(ack_delay_ms \\ 0) do
    tab = :ets.new(:oban_repro_jobs, [:set, :public])
    :ets.insert(tab, {:ack_delay_ms, ack_delay_ms})

    conf = %Oban.Config{
      name: tab,
      node: "repro@node1",
      engine: InMemEngine,
      notifier: {Oban.Notifiers.Isolated, []},
      peer: false,
      repo: nil,
      prefix: "public",
      testing: :disabled
    }

    {:ok, _} = Registry.register(Oban.Registry, tab, conf)

    {:ok, notifier} =
      Oban.Notifiers.Isolated.start_link(
        conf: conf,
        name: Oban.Registry.via(tab, Oban.Notifier)
      )

    {:ok, foreman} = Task.Supervisor.start_link()

    {:ok, producer} =
      Oban.Queues.Producer.start_link(
        conf: conf,
        foreman: foreman,
        queue: "default",
        limit: 2,
        dispatch_cooldown: 1
      )

    _ = Oban.Queues.Producer.check(producer)

    on_exit(fn ->
      for pid <- [producer, foreman, notifier] do
        try do
          if Process.alive?(pid), do: GenServer.stop(pid, :normal, 1_000)
        catch
          :exit, _ -> :ok
        end
      end

      Registry.unregister(Oban.Registry, tab)
      if :ets.info(tab) != :undefined, do: :ets.delete(tab)
    end)

    %{tab: tab, conf: conf, foreman: foreman, producer: producer}
  end

  test "Producer ignores cluster resume signal while shutting down" do
    %{tab: tab, producer: producer} = start_producer()

    job1 = %Job{
      id: 1,
      queue: "default",
      worker: to_string(TestWorker),
      args: %{"mode" => "block", "test_pid" => self()},
      state: "available",
      attempt: 0,
      max_attempts: 3,
      meta: %{},
      errors: [],
      tags: []
    }

    :ets.insert(tab, {1, job1})
    send(producer, :dispatch)
    assert_receive {:started, job1_pid}, 500

    :ok = Producer.shutdown(producer)
    assert Producer.check(producer).paused == true

    job2 = %{job1 | id: 2}
    :ets.insert(tab, {2, job2})
    send(producer, {:notification, :signal, %{"action" => "resume", "queue" => "*"}})
    send(producer, :dispatch)
    _ = Producer.check(producer)

    [{2, job2_after}] = :ets.lookup(tab, 2)

    assert job2_after.state == "available",
           "Producer fetched Job 2 (state=#{job2_after.state}) after Producer.shutdown/1!"

    assert Producer.check(producer).running == [1]

    send(job1_pid, :finish)
    assert_receive {:drained, "default"}, 500
  end
end
