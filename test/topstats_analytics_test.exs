defmodule TopstatsAnalyticsTest do
  use ExUnit.Case, async: true

  alias TopstatsAnalytics.Error

  @api_key "ts_test_fake_key_for_unit_tests_only"
  @flags_body ~s({"flags":{"new-checkout":{"value":true,"variant":"true","reason":"rollout"}}})

  # The test seam: an Agent records every request and replays scripted
  # responses in order, repeating the last one when the script runs out. A
  # :network_error step simulates a network failure. Nothing here ever opens
  # a socket, and sleeps are recorded instead of waited.
  defp scripted_transport(script) do
    {:ok, recorder} = Agent.start_link(fn -> %{requests: [], sleeps: [], script: script} end)

    poster = fn url, body ->
      Agent.get_and_update(recorder, fn state ->
        step =
          case state.script do
            [only] -> only
            [head | _rest] -> head
          end

        rest =
          case state.script do
            [only] -> [only]
            [_head | tail] -> tail
          end

        response =
          case step do
            :network_error -> {:error, "connection refused (fake)"}
            %{} = scripted -> {:ok, scripted}
          end

        {response, %{state | requests: state.requests ++ [{url, body}], script: rest}}
      end)
    end

    sleeper = fn delay_ms ->
      Agent.update(recorder, fn state -> %{state | sleeps: state.sleeps ++ [delay_ms]} end)
    end

    {recorder, poster, sleeper}
  end

  defp requests(recorder), do: Agent.get(recorder, & &1.requests)
  defp sleeps(recorder), do: Agent.get(recorder, & &1.sleeps)

  defp accepted, do: %{status: 202, body: ~s({"accepted":1}), retry_after: nil}

  defp status(code) do
    %{
      status: code,
      body: ~s({"statusCode":#{code},"error":"err","message":"scripted"}),
      retry_after: nil
    }
  end

  defp start_client(poster, sleeper, errors_pid, overrides \\ []) do
    defaults = [
      api_key: @api_key,
      flush_at: 1_000,
      flush_interval_ms: 3_600_000,
      transport: poster,
      sleeper: sleeper,
      on_error: fn error -> send(errors_pid, {:topstats_error, error}) end
    ]

    {:ok, client} = TopstatsAnalytics.start_link(Keyword.merge(defaults, overrides))
    client
  end

  defp collect_errors do
    receive do
      {:topstats_error, error} -> [error | collect_errors()]
    after
      0 -> []
    end
  end

  defp events(body), do: JSON.decode!(body)["events"]

  test "capture sends the batch shape with context mapped to underscore fields" do
    {recorder, poster, sleeper} = scripted_transport([accepted()])
    client = start_client(poster, sleeper, self())

    TopstatsAnalytics.capture(client, "purchase", %{"mode" => "survival", "playtime" => 42}, %{
      actor: "user_123",
      actor_label: "Ada Lovelace",
      source: "eu-west-1",
      timestamp: ~U[2026-01-01 00:00:00Z]
    })

    TopstatsAnalytics.flush(client)

    assert [{url, body}] = requests(recorder)
    assert url == "https://topstats.gg/v1/events"

    assert [event] = events(body)
    assert event["name"] == "purchase"
    assert event["properties"]["playtime"] == 42
    assert event["_actor"] == "user_123"
    assert event["_actorLabel"] == "Ada Lovelace"
    assert event["_source"] == "eu-west-1"
    assert event["_timestamp"] == "2026-01-01T00:00:00.000Z"
    assert collect_errors() == []
  end

  test "unset optionals are omitted and a timestamp is stamped at capture time" do
    {recorder, poster, sleeper} = scripted_transport([accepted()])
    client = start_client(poster, sleeper, self())

    TopstatsAnalytics.capture(client, "bare")
    TopstatsAnalytics.flush(client)

    assert [{_url, body}] = requests(recorder)
    assert [event] = events(body)
    refute Map.has_key?(event, "_actor")
    refute Map.has_key?(event, "_actorLabel")
    refute Map.has_key?(event, "_source")
    refute Map.has_key?(event, "properties")
    assert Map.has_key?(event, "_timestamp")
  end

  test "default source applies and an explicit source wins" do
    {recorder, poster, sleeper} = scripted_transport([accepted()])
    client = start_client(poster, sleeper, self(), default_source: "shard-1")

    TopstatsAnalytics.capture(client, "first")
    TopstatsAnalytics.capture(client, "second", nil, %{source: "shard-2"})
    TopstatsAnalytics.flush(client)

    assert [{_url, body}] = requests(recorder)
    assert [first, second] = events(body)
    assert first["_source"] == "shard-1"
    assert second["_source"] == "shard-2"
  end

  test "batches split at the event count cap" do
    {recorder, poster, sleeper} = scripted_transport([accepted()])
    client = start_client(poster, sleeper, self())

    for _index <- 1..501, do: TopstatsAnalytics.capture(client, "tick")
    TopstatsAnalytics.flush(client)

    assert [{_url1, first}, {_url2, second}] = requests(recorder)
    assert length(events(first)) == 500
    assert length(events(second)) == 1
  end

  test "batches split at the body byte limit" do
    {recorder, poster, sleeper} = scripted_transport([accepted()])
    client = start_client(poster, sleeper, self())

    # Forty events of ~60KB each stay under the per-event cap but sum to
    # ~2.4MB, which cannot share one 2 MiB body.
    payload = String.duplicate("x", 60_000)

    for _index <- 1..40 do
      TopstatsAnalytics.capture(client, "big", %{"blob" => payload})
    end

    TopstatsAnalytics.flush(client)

    recorded = requests(recorder)
    assert length(recorded) >= 2

    for {_url, body} <- recorded do
      assert byte_size(body) <= 2_097_152
    end

    assert collect_errors() == []
  end

  test "an oversized event is dropped and reported, never sent" do
    {recorder, poster, sleeper} = scripted_transport([accepted()])
    client = start_client(poster, sleeper, self())

    TopstatsAnalytics.capture(client, "huge", %{"blob" => String.duplicate("x", 70_000)})
    TopstatsAnalytics.flush(client)

    assert requests(recorder) == []
    assert [%Error{kind: :event_too_large} = error] = collect_errors()
    assert error.message =~ "huge"
  end

  test "capture never crashes the client on bad input" do
    {recorder, poster, sleeper} = scripted_transport([accepted()])
    client = start_client(poster, sleeper, self())

    TopstatsAnalytics.capture(client, "")
    TopstatsAnalytics.capture(client, String.duplicate("n", 200))
    TopstatsAnalytics.capture(client, "event", nil, %{actor: String.duplicate("a", 300)})
    TopstatsAnalytics.capture(client, "event", %{"" => 1})
    TopstatsAnalytics.capture(client, "event", nil, %{timestamp: "not a datetime"})
    TopstatsAnalytics.flush(client)

    assert Process.alive?(client)
    assert requests(recorder) == []
    assert length(collect_errors()) == 5
  end

  test "queue overflow drops the oldest and reports" do
    {recorder, poster, sleeper} = scripted_transport([accepted()])
    client = start_client(poster, sleeper, self(), max_queue_size: 2)

    TopstatsAnalytics.capture(client, "first")
    TopstatsAnalytics.capture(client, "second")
    TopstatsAnalytics.capture(client, "third")
    TopstatsAnalytics.flush(client)

    assert [{_url, body}] = requests(recorder)
    refute body =~ ~s("first")
    assert body =~ ~s("second")
    assert body =~ ~s("third")
    assert Enum.any?(collect_errors(), &(&1.kind == :queue_overflow))
  end

  test "retries transient failures and never retries permanent statuses" do
    {recorder, poster, sleeper} = scripted_transport([status(429), :network_error, accepted()])
    client = start_client(poster, sleeper, self())

    TopstatsAnalytics.capture(client, "event")
    TopstatsAnalytics.flush(client)

    assert length(requests(recorder)) == 3
    assert collect_errors() == []

    for code <- [400, 401, 402, 413] do
      {permanent_recorder, permanent_poster, permanent_sleeper} =
        scripted_transport([status(code), accepted()])

      permanent_client = start_client(permanent_poster, permanent_sleeper, self())

      TopstatsAnalytics.capture(permanent_client, "event")
      TopstatsAnalytics.flush(permanent_client)

      assert length(requests(permanent_recorder)) == 1, "status #{code} must not retry"
      assert sleeps(permanent_recorder) == []
      assert [%Error{kind: :api, status: ^code, message: "scripted"}] = collect_errors()
    end
  end

  test "honours retry-after and gives up after max retries" do
    {recorder, poster, sleeper} =
      scripted_transport([%{status: 429, body: "{}", retry_after: "7"}, accepted()])

    client = start_client(poster, sleeper, self())

    TopstatsAnalytics.capture(client, "event")
    TopstatsAnalytics.flush(client)

    assert sleeps(recorder) == [7_000]
    assert collect_errors() == []

    {exhausted_recorder, exhausted_poster, exhausted_sleeper} =
      scripted_transport([status(503)])

    exhausted = start_client(exhausted_poster, exhausted_sleeper, self())

    TopstatsAnalytics.capture(exhausted, "event")
    TopstatsAnalytics.flush(exhausted)

    # 1 initial + 3 default retries.
    assert length(requests(exhausted_recorder)) == 4
    assert [%Error{kind: :api, status: 503}] = collect_errors()
  end

  test "evaluate sends camelCase fields and parses the response" do
    {recorder, poster, sleeper} =
      scripted_transport([%{status: 200, body: @flags_body, retry_after: nil}])

    client = start_client(poster, sleeper, self())

    assert {:ok, flags} =
             TopstatsAnalytics.evaluate(client, %{
               actor_key: "  user_123  ",
               group_key: "team_9",
               keys: ["billing:v2", "new checkout"],
               log_exposure: false
             })

    assert flags["new-checkout"].value
    assert flags["new-checkout"].reason == "rollout"

    assert [{url, body}] = requests(recorder)
    assert url == "https://topstats.gg/v1/flags/evaluate"

    parsed = JSON.decode!(body)
    # actorKey is trimmed exactly like the API trims it; keys with colons and
    # spaces are sent, never rejected - the API has no charset rule.
    assert parsed["actorKey"] == "user_123"
    assert parsed["groupKey"] == "team_9"
    assert parsed["keys"] == ["billing:v2", "new checkout"]
    assert parsed["logExposure"] == false
  end

  test "enabled? is false on any failure and for a missing flag" do
    {_recorder, failing_poster, failing_sleeper} = scripted_transport([:network_error])
    failing = start_client(failing_poster, failing_sleeper, self())

    refute TopstatsAnalytics.enabled?(failing, "anything")

    {_recorder2, empty_poster, empty_sleeper} =
      scripted_transport([%{status: 200, body: ~s({"flags":{}}), retry_after: nil}])

    empty = start_client(empty_poster, empty_sleeper, self())

    refute TopstatsAnalytics.enabled?(empty, "unknown")
  end

  test "evaluate rejects over 200 keys client side" do
    {recorder, poster, sleeper} = scripted_transport([accepted()])
    client = start_client(poster, sleeper, self())

    keys = for index <- 0..200, do: "flag-#{index}"

    assert {:error, %Error{kind: :validation}} =
             TopstatsAnalytics.evaluate(client, %{keys: keys})

    assert requests(recorder) == []
  end

  test "shutdown flushes the buffer and is safe to repeat" do
    {recorder, poster, sleeper} = scripted_transport([accepted()])
    client = start_client(poster, sleeper, self())

    TopstatsAnalytics.capture(client, "event")
    assert TopstatsAnalytics.shutdown(client) == :ok
    assert TopstatsAnalytics.shutdown(client) == :ok

    assert [{_url, body}] = requests(recorder)
    assert [%{"name" => "event"}] = events(body)
  end

  test "the flush_at threshold triggers a send without an explicit flush" do
    {recorder, poster, sleeper} = scripted_transport([accepted()])
    client = start_client(poster, sleeper, self(), flush_at: 2)

    TopstatsAnalytics.capture(client, "one")
    TopstatsAnalytics.capture(client, "two")

    # Casts are async; a sync call after them proves the threshold send
    # already happened without flush contributing a drain of its own.
    deadline = System.monotonic_time(:millisecond) + 5_000

    wait = fn wait ->
      if requests(recorder) == [] and System.monotonic_time(:millisecond) < deadline do
        Process.sleep(10)
        wait.(wait)
      end
    end

    wait.(wait)

    refute requests(recorder) == []
  end

  test "a blank explicit host falls back to the default and a blank key refuses to start" do
    {recorder, poster, sleeper} = scripted_transport([accepted()])
    client = start_client(poster, sleeper, self(), host: "   ")

    TopstatsAnalytics.capture(client, "event")
    TopstatsAnalytics.flush(client)

    assert [{"https://topstats.gg/v1/events", _body}] = requests(recorder)

    Process.flag(:trap_exit, true)
    assert {:error, :api_key_required} = TopstatsAnalytics.start_link(api_key: "   ")
  end

  test "the api key never appears in error output" do
    {_recorder, poster, sleeper} = scripted_transport([:network_error])
    client = start_client(poster, sleeper, self())

    TopstatsAnalytics.capture(client, "event")
    TopstatsAnalytics.flush(client)

    errors = collect_errors()
    refute errors == []

    for error <- errors do
      refute error.message =~ @api_key
    end
  end
end
