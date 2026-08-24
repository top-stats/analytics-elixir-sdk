defmodule TopstatsAnalytics.Error do
  @moduledoc """
  Every failure the SDK can surface. The API key is never included in any
  field, so no error can leak it.
  """

  @enforce_keys [:kind, :message]
  defstruct [:kind, :message, :status, :retry_after_header]

  @type kind :: :validation | :event_too_large | :queue_overflow | :api | :network | :shut_down

  @type t :: %__MODULE__{
          kind: kind(),
          message: String.t(),
          status: integer() | nil,
          retry_after_header: String.t() | nil
        }

  @doc """
  Whether the transport retries this failure: 429, 5xx, and network errors
  only. 400, 401, 402, and 413 are permanent.
  """
  @spec retryable?(t()) :: boolean()
  def retryable?(%__MODULE__{kind: :network}), do: true
  def retryable?(%__MODULE__{kind: :api, status: 429}), do: true
  def retryable?(%__MODULE__{kind: :api, status: status}) when is_integer(status) and status >= 500, do: true
  def retryable?(%__MODULE__{}), do: false
end
