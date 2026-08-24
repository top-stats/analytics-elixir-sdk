defmodule TopstatsAnalytics.Serializer do
  @moduledoc false

  alias TopstatsAnalytics.Error

  @max_name_length 128
  @max_property_key_length 128
  @max_source_length 128
  @max_actor_length 256
  @max_actor_label_length 256
  @max_event_bytes 65_536

  @doc """
  Builds the wire object from an explicit allowlist of the six fields the API
  accepts, so nothing extra can reach the server's strict schema. Serialises
  exactly once, at capture time. Returns {:ok, {json, bytes}} or {:error, %Error{}}.
  """
  def serialise(name, properties, context, default_source) do
    with :ok <- validate_name(name),
         :ok <- validate_property_keys(properties),
         {:ok, timestamp} <- wire_timestamp(Map.get(context, :timestamp)) do
      wire =
        %{"name" => name}
        |> put_properties(properties)
        |> put_optional("_source", Map.get(context, :source) || default_source, @max_source_length)
        |> put_optional("_actor", Map.get(context, :actor), @max_actor_length)
        |> put_optional("_actorLabel", Map.get(context, :actor_label), @max_actor_label_length)

      case wire do
        {:error, _reason} = failure ->
          failure

        fields when is_map(fields) ->
          json = JSON.encode!(Map.put(fields, "_timestamp", timestamp))
          bytes = byte_size(json)

          if bytes > @max_event_bytes do
            {:error,
             %Error{
               kind: :event_too_large,
               message:
                 "event \"#{name}\" is #{bytes} bytes, over the #{@max_event_bytes} byte limit; dropped"
             }}
          else
            {:ok, {json, bytes}}
          end
      end
    end
  end

  defp validate_name(name) when is_binary(name) do
    if name != "" and String.length(name) <= @max_name_length do
      :ok
    else
      {:error,
       %Error{kind: :validation, message: "event name must be 1 to #{@max_name_length} characters"}}
    end
  end

  defp validate_name(_name) do
    {:error, %Error{kind: :validation, message: "event name must be a string"}}
  end

  defp validate_property_keys(nil), do: :ok

  defp validate_property_keys(properties) when is_map(properties) do
    valid =
      Enum.all?(Map.keys(properties), fn key ->
        is_binary(key) and key != "" and String.length(key) <= @max_property_key_length
      end)

    if valid do
      :ok
    else
      {:error,
       %Error{
         kind: :validation,
         message: "property keys must be strings of 1 to #{@max_property_key_length} characters"
       }}
    end
  end

  defp validate_property_keys(_other) do
    {:error, %Error{kind: :validation, message: "properties must be a map"}}
  end

  defp put_properties(wire, nil), do: wire
  defp put_properties(wire, properties), do: Map.put(wire, "properties", properties)

  defp put_optional({:error, _reason} = failure, _field, _value, _limit), do: failure
  defp put_optional(wire, _field, nil, _limit), do: wire

  defp put_optional(wire, field, value, limit) when is_binary(value) do
    if String.length(value) <= limit do
      Map.put(wire, field, value)
    else
      {:error,
       %Error{kind: :validation, message: "#{field} must be at most #{limit} characters"}}
    end
  end

  defp put_optional(_wire, field, _value, _limit) do
    {:error, %Error{kind: :validation, message: "#{field} must be a string"}}
  end

  # The API accepts only Z-suffixed ISO 8601 with a four-digit year, so any
  # offset shifts to UTC here and years outside 0-9999 are rejected rather
  # than sent as an expanded form the server rejects with a 400. Unset
  # timestamps are stamped at capture time, not send time, so an event that
  # waits in the buffer keeps the moment it actually happened.
  defp wire_timestamp(nil), do: format_timestamp(DateTime.utc_now())
  defp wire_timestamp(%DateTime{} = timestamp), do: format_timestamp(timestamp)

  defp wire_timestamp(_other) do
    {:error, %Error{kind: :validation, message: "timestamp must be a DateTime"}}
  end

  defp format_timestamp(timestamp) do
    utc = DateTime.shift_zone!(timestamp, "Etc/UTC")

    if utc.year < 0 or utc.year > 9999 do
      {:error,
       %Error{kind: :validation, message: "timestamp year is outside the supported 0-9999 range"}}
    else
      truncated = DateTime.truncate(utc, :millisecond)
      base = Calendar.strftime(truncated, "%Y-%m-%dT%H:%M:%S")
      {millisecond, _precision} = truncated.microsecond
      millis = div(millisecond, 1000)
      {:ok, base <> "." <> String.pad_leading(Integer.to_string(millis), 3, "0") <> "Z"}
    end
  end
end
