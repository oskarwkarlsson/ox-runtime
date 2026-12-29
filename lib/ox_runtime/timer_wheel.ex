defmodule OxRuntime.TimerWheel do
  @moduledoc """
  Reloads durable timers from `OxRuntime.Store` on boot and fires them as
  `timer.fired` events into the target agent's mailbox (waking hibernated agents).
  """

  use GenServer

  alias OxRuntime.Store

  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @spec schedule(String.t(), String.t(), non_neg_integer(), map()) :: :ok | {:error, term()}
  def schedule(timer_id, agent_id, delay_ms, payload \\ %{}) do
    fire_at_ms = System.system_time(:millisecond) + max(0, delay_ms)
    timer = %{timer_id: timer_id, agent_id: agent_id, fire_at_ms: fire_at_ms, payload: payload}
    :ok = Store.put_timer(timer)
    GenServer.cast(__MODULE__, {:arm, timer})
    :ok
  end

  @spec cancel(String.t(), String.t()) :: :ok
  def cancel(agent_id, timer_id) do
    :ok = Store.delete_timer(agent_id, timer_id)
    GenServer.cast(__MODULE__, {:cancel, {agent_id, timer_id}})
    :ok
  end

  @spec reload() :: :ok
  def reload do
    GenServer.call(__MODULE__, :reload)
  end

  @impl true
  def init(opts) do
    refs = %{}

    if Keyword.get(opts, :auto_start, Application.get_env(:ox_runtime, :auto_start_timers, true)) do
      send(self(), :reload_pending)
    end

    {:ok, %{refs: refs}}
  end

  @impl true
  def handle_call(:reload, _from, state) do
    {:reply, :ok, do_reload(state)}
  end

  @impl true
  def handle_cast({:arm, timer}, state) do
    {:noreply, arm_timer(state, timer)}
  end

  def handle_cast({:cancel, key}, %{refs: refs} = state) do
    case Map.pop(refs, key) do
      {nil, _} -> :ok
      {ref, _} -> Process.cancel_timer(ref)
    end

    {:noreply, %{state | refs: Map.delete(refs, key)}}
  end

  @impl true
  def handle_info(:reload_pending, state) do
    {:noreply, do_reload(state)}
  end

  def handle_info({:fire, timer_id, agent_id, payload}, %{refs: refs} = state) do
    :ok = Store.mark_timer_fired(agent_id, timer_id)

    message = %{
      "v" => 0,
      "type" => "message",
      "id" => "msg_tmr_#{timer_id}",
      "from" => "runtime",
      "to" => agent_id,
      "kind" => "timer.fired",
      "delivery" => "queue",
      "body" => payload,
      "ts_ms" => System.system_time(:millisecond)
    }

    Task.start(fn ->
      _ = OxRuntime.send_message(agent_id, message)
    end)

    {:noreply, %{state | refs: Map.delete(refs, {agent_id, timer_id})}}
  end

  defp do_reload(%{refs: refs} = state) do
    for {_id, ref} <- refs, do: Process.cancel_timer(ref)

    Enum.reduce(Store.list_pending_timers(), %{state | refs: %{}}, fn timer, acc ->
      arm_timer(acc, timer)
    end)
  end

  defp arm_timer(%{refs: refs} = state, %{
         timer_id: timer_id,
         agent_id: agent_id,
         fire_at_ms: fire_at_ms,
         payload: payload
       }) do
    key = {agent_id, timer_id}

    if existing = Map.get(refs, key) do
      Process.cancel_timer(existing)
    end

    delay = max(0, fire_at_ms - System.system_time(:millisecond))
    ref = Process.send_after(self(), {:fire, timer_id, agent_id, payload}, delay)
    %{state | refs: Map.put(refs, key, ref)}
  end
end
