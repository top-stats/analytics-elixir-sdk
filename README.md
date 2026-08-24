# TopStats Analytics for Elixir

The official Elixir client for [TopStats Analytics](https://topstats.gg). A
GenServer buffers your events in memory, flushes them in batches on a timer or
a threshold, retries transient failures, and never raises from `capture/3` -
failures surface through an error handler you control. Zero dependencies.

Not on Hex yet. Install from this repository:

```elixir
# mix.exs
def deps do
  [
    {:topstats_analytics, github: "top-stats/analytics-elixir-sdk"}
  ]
end
```

Requires Elixir 1.18 or later (the SDK uses the standard library JSON module).

## Quick start

```elixir
{:ok, client} = TopstatsAnalytics.start_link(api_key: System.fetch_env!("TOPSTATS_KEY"))

TopstatsAnalytics.capture(client, "player_join", %{
  "mode" => "survival",
  "playtime" => 42
})

# Events are buffered and sent in batches; stop the client to flush the tail
# before your application exits. In a supervision tree this happens on
# shutdown automatically.
TopstatsAnalytics.shutdown(client)
```

Send `playtime` as an unquoted number on purpose: properties are stored by
their JSON type, so `42` can be summed and averaged while `"42"` can only be
grouped.

In an application, put the client in your supervision tree:

```elixir
children = [
  {TopstatsAnalytics, api_key: System.fetch_env!("TOPSTATS_KEY")}
]
```

## Configuration

```elixir
TopstatsAnalytics.start_link(
  api_key: "ts_live_your_key",
  host: "https://topstats.gg",
  flush_at: 20,
  flush_interval_ms: 5_000,
  max_retries: 3,
  timeout_ms: 10_000,
  default_source: "shard-1",
  max_queue_size: 10_000,
  on_error: fn error -> IO.warn("topstats: #{error.kind}: #{error.message}") end
)
```

| Option | Default | What it does |
| --- | --- | --- |
| `:host` | `https://topstats.gg` | API origin. Also read from the `TOPSTATS_HOST` env var; a blank value is treated as unset. |
| `:flush_at` | 20 | Buffered events that trigger a send. |
| `:flush_interval_ms` | 5000 | Timer flush period regardless of volume. |
| `:max_retries` | 3 | Retries after the first attempt, for 429, 5xx, and network errors only. |
| `:timeout_ms` | 10000 | Per-request HTTP timeout. |
| `:default_source` | unset | `_source` applied to events that do not set their own. |
| `:max_queue_size` | 10000 | Buffer bound. When full, the oldest events are dropped and reported. |
| `:on_error` | logs a warning | Receives every failure `capture/3` swallows. |

## Events

```elixir
TopstatsAnalytics.capture(client, "purchase", nil, %{
  actor: "user_123",
  actor_label: "Ada Lovelace",
  source: "eu-west-1",
  timestamp: DateTime.utc_now()
})
```

- `:actor` attributes the event to a player, user, or server and powers the
  Actors view and retention. `:actor_label` is an optional display name.
- `:timestamp` takes any `DateTime`; the SDK formats it in the UTC form the
  API requires. Unset events are stamped at capture time.
- Unset fields are omitted from the payload entirely.

## Batching and errors

Events are serialised once at capture time and sent in batches capped at 500
events and 2 MiB per request, whichever comes first. A single event over
65536 bytes is dropped and reported, never sent. Failed sends retry with
jittered exponential backoff, honour `Retry-After`, and give up after
`:max_retries`; 400, 401, 402, and 413 are never retried. `capture/3` is a
cast, so it never blocks on the network and never raises.

## Feature flags

```elixir
if TopstatsAnalytics.enabled?(client, "new-checkout", %{actor_key: "user_123"}) do
  # the new path
end
```

`enabled?/3` returns `false` on any failure, so it is always safe to branch
on. `evaluate/2` returns `{:ok, flags}` with the full per-flag results, or
`{:error, error}`.

## Limits

| Limit | Value |
| --- | --- |
| Events per request | 500 |
| Bytes per event | 65536 |
| Bytes per request body | 2097152 |
| Requests per minute per address | 6000 |

Full product documentation: <https://docs.topstats.gg/docs/analytics>
