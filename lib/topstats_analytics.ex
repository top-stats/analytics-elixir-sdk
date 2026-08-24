defmodule TopstatsAnalytics do
  @moduledoc """
  The TopStats Analytics client. A GenServer buffers events in memory,
  flushes them in batches on a timer or a threshold, and never raises
  failures into caller code from `capture/3` - they surface through the
  on_error handler instead.

  ## Quick start

      {:ok, client} = TopstatsAnalytics.start_link(api_key: System.fetch_env!("TOPSTATS_KEY"))

      TopstatsAnalytics.capture(client, "player_join", %{"mode" => "survival", "playtime" => 42})

      # Events are buffered and sent in batches; stop the client to flush the
      # tail before your application exits.
      TopstatsAnalytics.shutdown(client)
  """

  use GenServer

  alias TopstatsAnalytics.{Error, Serializer, Transport}

  @default_host "https://topstats.gg"
  @max_batch_size 500
  @max_body_bytes 2_097_152
  # {"events":[ plus ]} around the comma-joined events.
  @wrapper_bytes 13
  @max_flag_keys 200
  @max_flag_actor_length 200

  # -- Public API -------------------------------------------------------------

  @doc """
  Starts a client. Options:

    * `:api_key` (required)
    * `:host` - API origin; also the TOPSTATS_HOST env var, where a blank
      value is treated as unset; defaults to #{@default_host}
    * `:flush_at` - buffered events that trigger a send (default 20)
    * `:flush_interval_ms` - timer flush period (default 5000)
    * `:max_retries` - retries after the first attempt (default 3)
    * `:timeout_ms` - per-request HTTP timeout (default 10000)
    * `:on_error` - fun receiving every failure capture swallows
    * `:default_source` - _source applied to events that do not set their own
    * `:max_queue_size` - buffer bound, drop-oldest when full (default 10000)
  """
  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts)
  end

  @doc """
  Buffers one event. Never blocks on the network and never raises; anything
  wrong is reported through the on_error handler. Context keys: `:actor`,
  `:actor_label`, `:source`, `:timestamp` (a DateTime).
  """
  def capture(client, name, properties \\ nil, context \\ %{}) do
    GenServer.cast(client, {:capture, name, properties, context})
  end

  @doc "Sends everything buffered and returns when done."
  def flush(client) do
    GenServer.call(client, :flush, :infinity)
  end

  @doc "Flushes and stops the client. Safe to call on a stopped client."
  def shutdown(client) do
    GenServer.stop(client, :normal)
  catch
    :exit, _reason -> :ok
  end

  @doc """
  Evaluates feature flags. Unlike capture this is a direct request-response
  call: returns {:ok, flags} or {:error, %Error{}}. Input keys: `:actor_key`,
  `:group_key`, `:keys`, `:log_exposure`. Keys are only required to be
  non-empty strings - the API imposes no charset or length rule on them.
  """
  def evaluate(client, input \\ %{}) do
    GenServer.call(client, {:evaluate, input}, :infinity)
  end

  @doc """
  True only when the flag evaluates to enabled. Any failure - network, auth,
  unknown flag - is false, so this is always safe to branch on.
  """
  def enabled?(client, key, input \\ %{}) do
    case evaluate(client, Map.put(input, :keys, [key])) do
      {:ok, flags} ->
        match?(%{value: true}, Map.get(flags, key))

      {:error, _error} ->
        false
    end
  end

  # -- GenServer --------------------------------------------------------------

  @impl true
  def init(opts) do
    api_key = Keyword.fetch!(opts, :api_key)

    if not is_binary(api_key) or String.trim(api_key) == "" do
      {:stop, :api_key_required}
    else
      host = resolve_host(Keyword.get(opts, :host))
      timeout_ms = Keyword.get(opts, :timeout_ms, 10_000)

      state = %{
        events_url: host <> "/v1/events",
        flags_url: host <> "/v1/flags/evaluate",
        flush_at: max(Keyword.get(opts, :flush_at, 20), 1),
        flush_interval_ms: Keyword.get(opts, :flush_interval_ms, 5_000),
        max_retries: max(Keyword.get(opts, :max_retries, 3), 0),
        on_error: Keyword.get(opts, :on_error, &default_on_error/1),
        default_source: Keyword.get(opts, :default_source),
        max_queue_size: max(Keyword.get(opts, :max_queue_size, 10_000), 1),
        poster: Keyword.get(opts, :transport) || Transport.httpc_poster(api_key, timeout_ms),
        sleeper: Keyword.get(opts, :sleeper, &Process.sleep/1),
        buffer: :queue.new(),
        buffer_size: 0
      }

      schedule_flush(state)
      {:ok, state}
    end
  end

  @impl true
  def handle_cast({:capture, name, properties, context}, state) do
    case Serializer.serialise(name, properties, context, state.default_source) do
      {:error, error} ->
        state.on_error.(error)
        {:noreply, state}

      {:ok, serialised} ->
        {state, dropped} = push(state, serialised)

        if dropped > 0 do
          state.on_error.(%Error{
            kind: :queue_overflow,
            message: "queue full; dropped the oldest #{dropped} buffered event(s)"
          })
        end

        if state.buffer_size >= state.flush_at do
          {:noreply, drain_and_send(state)}
        else
          {:noreply, state}
        end
    end
  end

  @impl true
  def handle_call(:flush, _from, state) do
    {:reply, :ok, drain_and_send(state)}
  end

  def handle_call({:evaluate, input}, _from, state) do
    result =
      with {:ok, body} <- build_evaluate_body(input),
           {:ok, response} <-
             Transport.send_with_retries(
               state.poster,
               state.flags_url,
               body,
               state.max_retries,
               state.sleeper
             ) do
        parse_flags_response(response)
      end

    {:reply, result, state}
  end

  @impl true
  def handle_info(:scheduled_flush, state) do
    state = drain_and_send(state)
    schedule_flush(state)
    {:noreply, state}
  end

  @impl true
  def terminate(_reason, state) do
    drain_and_send(state)
    :ok
  end

  # -- Internals --------------------------------------------------------------

  defp default_on_error(error) do
    IO.warn("[topstats] #{error.kind}: #{error.message}", [])
  end

  defp schedule_flush(state) do
    Process.send_after(self(), :scheduled_flush, max(state.flush_interval_ms, 1))
  end

  defp push(state, serialised) do
    {buffer, size, dropped} =
      drop_until_room(state.buffer, state.buffer_size, state.max_queue_size, 0)

    {%{state | buffer: :queue.in(serialised, buffer), buffer_size: size + 1}, dropped}
  end

  defp drop_until_room(buffer, size, max_size, dropped) when size >= max_size do
    {_dropped_event, rest} = :queue.out(buffer)
    drop_until_room(rest, size - 1, max_size, dropped + 1)
  end

  defp drop_until_room(buffer, size, _max_size, dropped), do: {buffer, size, dropped}

  defp drain_and_send(state) do
    events = :queue.to_list(state.buffer)
    state = %{state | buffer: :queue.new(), buffer_size: 0}

    events
    |> build_batches()
    |> Enum.each(fn body ->
      case Transport.send_with_retries(
             state.poster,
             state.events_url,
             body,
             state.max_retries,
             state.sleeper
           ) do
        {:ok, _response} -> :ok
        {:error, error} -> state.on_error.(error)
      end
    end)

    state
  end

  # Splits into request bodies at the batch-size cap and the body byte limit,
  # whichever hits first. Byte accounting uses the real serialised sizes plus
  # the wrapper and comma overhead.
  defp build_batches(events) do
    {batches, current, _bytes} =
      Enum.reduce(events, {[], [], @wrapper_bytes}, fn {json, bytes}, {batches, current, current_bytes} ->
        separator = if current == [], do: 0, else: 1
        projected = current_bytes + separator + bytes

        {batches, current, current_bytes} =
          if current != [] and (length(current) >= @max_batch_size or projected > @max_body_bytes) do
            {[build_body(current) | batches], [], @wrapper_bytes}
          else
            {batches, current, current_bytes}
          end

        separator = if current == [], do: 0, else: 1
        {batches, [json | current], current_bytes + separator + bytes}
      end)

    batches =
      if current == [] do
        batches
      else
        [build_body(current) | batches]
      end

    Enum.reverse(batches)
  end

  defp build_body(reversed_events) do
    "{\"events\":[" <> Enum.join(Enum.reverse(reversed_events), ",") <> "]}"
  end

  # Explicit host wins, then a non-blank TOPSTATS_HOST, then the default. A
  # blank env var is what an unset variable looks like in most container
  # runtimes, so it must not be treated as a host.
  defp resolve_host(configured) do
    [configured, System.get_env("TOPSTATS_HOST"), @default_host]
    |> Enum.find_value(@default_host, fn candidate ->
      with true <- is_binary(candidate),
           trimmed <- String.trim(candidate),
           false <- trimmed == "" do
        String.trim_trailing(trimmed, "/")
      else
        _other -> nil
      end
    end)
  end

  defp build_evaluate_body(input) do
    with {:ok, body} <- put_normalised(%{}, "actorKey", Map.get(input, :actor_key)),
         {:ok, body} <- put_normalised(body, "groupKey", Map.get(input, :group_key)),
         {:ok, body} <- put_keys(body, Map.get(input, :keys)) do
      body =
        case Map.get(input, :log_exposure) do
          nil -> body
          log_exposure -> Map.put(body, "logExposure", log_exposure)
        end

      {:ok, JSON.encode!(body)}
    end
  end

  defp put_normalised(body, _field, nil), do: {:ok, body}

  defp put_normalised(body, field, raw) when is_binary(raw) do
    trimmed = String.trim(raw)

    if trimmed == "" or String.length(trimmed) > @max_flag_actor_length do
      {:error,
       %Error{
         kind: :validation,
         message: "#{field} must be 1 to #{@max_flag_actor_length} characters"
       }}
    else
      {:ok, Map.put(body, field, trimmed)}
    end
  end

  defp put_normalised(_body, field, _raw) do
    {:error, %Error{kind: :validation, message: "#{field} must be a string"}}
  end

  defp put_keys(body, nil), do: {:ok, body}

  defp put_keys(body, keys) when is_list(keys) do
    cond do
      length(keys) > @max_flag_keys ->
        {:error,
         %Error{kind: :validation, message: "keys may contain at most #{@max_flag_keys} entries"}}

      Enum.any?(keys, fn key -> not is_binary(key) or String.trim(key) == "" end) ->
        {:error, %Error{kind: :validation, message: "flag keys must be non-empty strings"}}

      true ->
        {:ok, Map.put(body, "keys", keys)}
    end
  end

  defp put_keys(_body, _keys) do
    {:error, %Error{kind: :validation, message: "keys must be a list of strings"}}
  end

  defp parse_flags_response(response) do
    case JSON.decode(response.body) do
      {:ok, %{"flags" => flags}} when is_map(flags) ->
        {:ok,
         Map.new(flags, fn {key, value} ->
           {key,
            %{
              value: Map.get(value, "value") == true,
              variant: to_string(Map.get(value, "variant", "false")),
              reason: to_string(Map.get(value, "reason", "not_found"))
            }}
         end)}

      _other ->
        {:error,
         %Error{kind: :api, message: "flag response did not parse", status: response.status}}
    end
  end
end
