defmodule TopstatsAnalytics.Transport do
  @moduledoc """
  HTTP plus the retry policy. Tests provide a fun-based transport through the
  client's :transport option; nothing else in the SDK touches the network.
  """

  alias TopstatsAnalytics.Error

  @initial_retry_delay_ms 500
  @max_retry_delay_ms 30_000
  @max_retry_after_seconds 60.0

  @type response :: %{status: integer(), body: String.t(), retry_after: String.t() | nil}
  @type poster :: (String.t(), String.t() -> {:ok, response()} | {:error, String.t()})

  @doc "The real HTTP poster, built over :httpc."
  @spec httpc_poster(String.t(), timeout()) :: poster()
  def httpc_poster(api_key, timeout_ms) do
    fn url, body ->
      headers = [
        {~c"authorization", String.to_charlist("Bearer " <> api_key)}
      ]

      request = {String.to_charlist(url), headers, ~c"application/json", body}
      options = [timeout: timeout_ms, connect_timeout: timeout_ms]

      case :httpc.request(:post, request, options, body_format: :binary) do
        {:ok, {{_version, status, _reason}, response_headers, response_body}} ->
          retry_after =
            Enum.find_value(response_headers, fn {name, value} ->
              if List.to_string(name) |> String.downcase() == "retry-after" do
                List.to_string(value)
              end
            end)

          {:ok, %{status: status, body: response_body, retry_after: retry_after}}

        {:error, reason} ->
          # The reason can name the URL but never the Authorization header,
          # so the key cannot leak through it.
          {:error, inspect(reason)}
      end
    end
  end

  @doc """
  Sends one request with the retry policy: 429, 5xx, and network errors retry
  with jittered exponential backoff, honouring Retry-After; anything else
  surfaces immediately. The sleeper is injectable so tests observe backoff
  without waiting.
  """
  @spec send_with_retries(poster(), String.t(), String.t(), non_neg_integer(), (non_neg_integer() -> :ok)) ::
          {:ok, response()} | {:error, Error.t()}
  def send_with_retries(poster, url, body, max_retries, sleeper) do
    attempt(poster, url, body, max_retries, sleeper, 0)
  end

  defp attempt(poster, url, body, max_retries, sleeper, attempt_number) do
    outcome =
      case poster.(url, body) do
        {:ok, %{status: status} = response} when status < 400 ->
          {:done, response}

        {:ok, response} ->
          {:failed,
           %Error{
             kind: :api,
             message: response_message(response.body),
             status: response.status,
             retry_after_header: response.retry_after
           }}

        {:error, reason} ->
          {:failed, %Error{kind: :network, message: reason}}
      end

    case outcome do
      {:done, response} ->
        {:ok, response}

      {:failed, error} ->
        if Error.retryable?(error) and attempt_number < max_retries do
          sleeper.(retry_delay_ms(attempt_number, error))
          attempt(poster, url, body, max_retries, sleeper, attempt_number + 1)
        else
          {:error, error}
        end
    end
  end

  # Surfaces the body's message field when the usual error shape is present,
  # otherwise the truncated raw body.
  defp response_message(body) do
    case JSON.decode(body) do
      {:ok, %{"message" => message}} when is_binary(message) -> message
      _other -> truncate(body)
    end
  end

  defp truncate(body) do
    if String.length(body) > 500 do
      String.slice(body, 0, 500) <> "..."
    else
      body
    end
  end

  defp retry_delay_ms(attempt_number, %Error{retry_after_header: header}) do
    with true <- is_binary(header),
         {seconds, _rest} <- Float.parse(String.trim(header)),
         true <- seconds >= 0 do
      trunc(min(seconds, @max_retry_after_seconds) * 1000)
    else
      _other -> backoff_delay_ms(attempt_number)
    end
  end

  # Half the window is fixed and half is random. The rate limit is keyed on
  # the client address, so processes behind one egress IP hit the same 429
  # together; without jitter they would retry in lockstep and do it again.
  defp backoff_delay_ms(attempt_number) do
    ceiling =
      min(
        @initial_retry_delay_ms * Integer.pow(2, min(attempt_number, 16)),
        @max_retry_delay_ms
      )

    half = div(ceiling, 2)
    half + :rand.uniform(max(half, 1))
  end
end
