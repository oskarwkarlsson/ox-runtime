defmodule OxRuntime.TimerWheel do
  @moduledoc """
  Reloads durable timers from `OxRuntime.Store` on boot and fires them as
  `timer.fired` events into the target agent's mailbox (waking hibernated agents).

  Hardened against:
  - Oversized `delay_ms` values (clamped/capped at 30 days, well below BEAM's
    `Process.send_after/3` overflow ceiling so a bad SQLite row can never cause
    a persistent supervision crash loop).
  - Reschedule/cancel races (each armed timer carries a unique token ref).
  - Leaked timers on terminated agents (`cancel_all/1` + pre-fire status check).
  """

  use GenServer

  alias OxRuntime.Store

  # 30 days in ms — safely below OTP's 32-bit timer wheel ceiling (4_294_967_295 ms).
  @max_delay_ms 2_592_000_000
  @max_payload_bytes 32_768

  def max_delay_ms, do: @max_delay_ms
  def max_payload_bytes, do: @max_payload_bytes

  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @spec schedule(String.t(), String.t(), non_neg_integer(), map()) :: :ok | {:error, term()}
  def schedule(timer_id, agent_id, delay_ms, payload \\ %{}) do
    cond do
      not (is_binary(timer_id) and timer_id != "" and byte_size(timer_id) <= 128) ->
        {:error, :invalid_timer_id}

      not (is_integer(delay_ms) and delay_ms >= 0 and delay_ms <= @max_delay_ms) ->
        {:error, :invalid_delay_ms}

      not is_map(payload) ->
        {:error, :invalid_payload}

      byte_size(Jason.encode!(payload)) > @max_payload_bytes ->
        {:error, :payload_too_large}

      true ->
        fire_at_ms = System.system_time(:millisecond) + delay_ms

        timer = %{
          timer_id: timer_id,
          agent_id: agent_id,
          fire_at_ms: fire_at_ms,
          payload: payload
        }

        :ok = Store.put_timer(timer)
        GenServer.cast(__MODULE__, {:arm, timer})
        :ok
    end
  end

  @spec cancel(String.t(), String.t()) :: :ok
  def cancel(agent_id, timer_id) do
    :ok = Store.delete_timer(agent_id, timer_id)
    GenServer.cast(__MODULE__, {:cancel, {agent_id, timer_id}})
    :ok
  end

  @spec cancel_all(String.t()) :: :ok
  def cancel_all(agent_id) when is_binary(agent_id) do
    _ = Store.delete_timers_for_agent(agent_id)
    if Process.whereis(__MODULE__), do: GenServer.cast(__MODULE__, {:cancel_all, agent_id})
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
      {{timer_ref, _token}, _} -> Process.cancel_timer(timer_ref)
    end

    {:noreply, %{state | refs: Map.delete(refs, key)}}
  end

  def handle_cast({:cancel_all, agent_id}, %{refs: refs} = state) do
    {to_cancel, keep} =
      Enum.split_with(refs, fn {{aid, _tid}, _val} -> aid == agent_id end)

    Enum.each(to_cancel, fn {_k, {timer_ref, _token}} -> Process.cancel_timer(timer_ref) end)
    {:noreply, %{state | refs: Map.new(keep)}}
  end

  @impl true
  def handle_info(:reload_pending, state) do
    {:noreply, do_reload(state)}
  end

  def handle_info({:fire, token, timer_id, agent_id, payload}, %{refs: refs} = state) do
    key = {agent_id, timer_id}

    case Map.get(refs, key) do
      {_timer_ref, ^token} ->
        next_refs = Map.delete(refs, key)

        case Store.get_agent(agent_id) do
          {:ok, %{status: "terminated"}} ->
            _ = Store.delete_timer(agent_id, timer_id)
            {:noreply, %{state | refs: next_refs}}

          {:ok, %{status: "paused"}} ->
            # Leave timer pending in SQLite and retry after 5s instead of dropping it
            retry_token = make_ref()

            retry_ref =
              Process.send_after(self(), {:fire, retry_token, timer_id, agent_id, payload}, 5_000)

            {:noreply, %{state | refs: Map.put(next_refs, key, {retry_ref, retry_token})}}

          {:ok, _agent} ->
            :ok = Store.mark_timer_fired(agent_id, timer_id)

            body =
              if is_map(payload) do
                Map.put_new(payload, "timer_id", timer_id)
              else
                %{"timer_id" => timer_id, "payload" => payload}
              end

            message = %{
              "v" => 0,
              "type" => "message",
              "id" => "msg_tmr_#{timer_id}",
              "from" => "runtime",
              "to" => agent_id,
              "kind" => "timer.fired",
              "delivery" => "queue",
              "body" => body,
              "ts_ms" => System.system_time(:millisecond)
            }

            dispatch_fire(agent_id, message)
            {:noreply, %{state | refs: next_refs}}

          {:error, :not_found} ->
            _ = Store.delete_timer(agent_id, timer_id)
            {:noreply, %{state | refs: next_refs}}
        end

      _stale_or_cancelled ->
        {:noreply, state}
    end
  end

  defp dispatch_fire(agent_id, message) do
    fun = fn -> _ = OxRuntime.send_message(agent_id, message) end

    if Process.whereis(OxRuntime.TaskSupervisor) do
      _ = Task.Supervisor.start_child(OxRuntime.TaskSupervisor, fun)
    else
      _ = Task.start(fun)
    end
  end

  defp do_reload(%{refs: refs} = state) do
    for {_id, {timer_ref, _token}} <- refs, do: Process.cancel_timer(timer_ref)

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

    case Map.get(refs, key) do
      {existing_ref, _} -> Process.cancel_timer(existing_ref)
      _ -> :ok
    end

    # Defensively clamp delay into [0, @max_delay_ms] so a corrupt/huge row can never crash TimerWheel.
    raw_delay =
      if is_integer(fire_at_ms), do: fire_at_ms - System.system_time(:millisecond), else: 0

    delay = raw_delay |> max(0) |> min(@max_delay_ms)
    token = make_ref()
    timer_ref = Process.send_after(self(), {:fire, token, timer_id, agent_id, payload}, delay)
    %{state | refs: Map.put(refs, key, {timer_ref, token})}
  end
end
