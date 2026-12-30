defmodule OxRuntime.StoreBehaviour do
  @moduledoc """
  Backend-agnostic persistence contract for agents, checkpoints, event logs, and durable timers.
  """

  @callback upsert_agent(map()) :: :ok | {:error, term()}
  @callback get_agent(String.t()) :: {:ok, map()} | {:error, :not_found}
  @callback list_agents() :: [map()]
  @callback update_agent_status(String.t(), String.t(), integer()) :: :ok | {:error, term()}
  @callback update_agent_artifact(String.t(), String.t(), String.t(), integer()) ::
              :ok | {:error, term()}

  @callback put_checkpoint(String.t(), integer(), String.t(), String.t()) ::
              :ok | {:error, term()}
  @callback get_checkpoint(String.t()) :: {:ok, map()} | {:error, :not_found}

  @callback append_event(String.t(), String.t(), map()) :: {:ok, map()} | {:error, term()}
  @callback list_events(String.t(), integer()) :: [map()]

  @callback put_timer(map()) :: :ok | {:error, term()}
  @callback mark_timer_fired(String.t(), String.t()) :: :ok | {:error, term()}
  @callback delete_timer(String.t(), String.t()) :: :ok | {:error, term()}
  @callback list_pending_timers() :: [map()]

  @callback kv_get(String.t(), String.t()) :: {:ok, String.t() | nil} | {:error, term()}
  @callback kv_put(String.t(), String.t(), String.t()) :: :ok | {:error, term()}
  @callback kv_delete(String.t(), String.t()) :: :ok | {:error, term()}
  @callback kv_list(String.t(), String.t(), pos_integer()) :: [String.t()]

  @callback memory_put(String.t(), String.t(), String.t(), [String.t()], pos_integer() | nil) ::
              :ok | {:error, term()}
  @callback memory_delete(String.t(), String.t()) :: :ok | {:error, term()}
  @callback memory_list(String.t(), keyword()) :: [map()]
  @callback memory_search(String.t(), String.t(), keyword()) :: [map()]
  @callback search_events(String.t(), String.t() | nil, keyword()) :: [map()]

  @callback put_approval(String.t(), map()) :: :ok | {:error, term()}
  @callback delete_approval(String.t(), String.t()) :: :ok | {:error, term()}
  @callback list_approvals(String.t()) :: [map()]
end
