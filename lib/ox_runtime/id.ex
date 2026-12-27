defmodule OxRuntime.ID do
  @moduledoc """
  Generates compact, time-ordered identifiers for agents, messages, timers, and effects.
  """

  @spec generate(String.t()) :: String.t()
  def generate(prefix) when is_binary(prefix) do
    ts = System.system_time(:millisecond)
    rand = :crypto.strong_rand_bytes(8)
    ts_hex = ts |> Integer.to_string(16) |> String.downcase() |> String.pad_leading(12, "0")
    rand_hex = Base.encode16(rand, case: :lower)
    "#{prefix}_#{ts_hex}#{rand_hex}"
  end
end
