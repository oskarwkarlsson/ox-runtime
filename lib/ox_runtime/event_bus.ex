defmodule OxRuntime.EventBus do
  @moduledoc """
  Per-agent pub/sub event fan-out with catch-up replay from `OxRuntime.Store`.

  Subscribers receive `{:ox_event, event_map}` messages.
  """

  alias OxRuntime.Store

  @registry OxRuntime.EventBus.Registry

  def child_spec(_opts) do
    Registry.child_spec(keys: :duplicate, name: @registry)
  end

  @spec subscribe(String.t(), keyword()) :: {:ok, [map()]}
  def subscribe(agent_id, opts \\ []) do
    since_seq = Keyword.get(opts, :since_seq, nil)
    limit = Keyword.get(opts, :limit, nil)
    {:ok, _} = Registry.register(@registry, agent_id, [])

    replay =
      case {since_seq, limit} do
        {nil, _} ->
          []

        {seq, lim} when is_integer(seq) and is_integer(lim) and lim > 0 ->
          Store.list_events_limited(agent_id, seq, lim)

        {seq, _} when is_integer(seq) ->
          Store.list_events(agent_id, seq)
      end

    {:ok, replay}
  end

  @spec unsubscribe(String.t()) :: :ok
  def unsubscribe(agent_id) do
    Registry.unregister(@registry, agent_id)
  end

  @spec publish(String.t(), map()) :: :ok
  def publish(agent_id, event) when is_binary(agent_id) and is_map(event) do
    Registry.dispatch(@registry, agent_id, fn entries ->
      for {pid, _} <- entries do
        send(pid, {:ox_event, event})
      end
    end)

    :ok
  end

  @doc """
  Also allow operator endpoints (e.g. `operator:local`) to subscribe to messages sent to them.
  """
  @spec subscribe_address(String.t()) :: :ok
  def subscribe_address(address) when is_binary(address) do
    {:ok, _} = Registry.register(@registry, {:addr, address}, [])
    :ok
  end

  @spec unsubscribe_address(String.t()) :: :ok
  def unsubscribe_address(address) when is_binary(address) do
    Registry.unregister(@registry, {:addr, address})
  end

  @spec deliver_to_address(String.t(), map()) :: :ok
  def deliver_to_address(address, message) when is_binary(address) and is_map(message) do
    Registry.dispatch(@registry, {:addr, address}, fn entries ->
      for {pid, _} <- entries do
        send(pid, {:ox_message, message})
      end
    end)

    :ok
  end
end
