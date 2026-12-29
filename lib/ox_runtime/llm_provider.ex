defmodule OxRuntime.LlmProvider do
  @moduledoc """
  Host-side multi-provider LLM inference behaviour and registry.

  API keys, base URLs, and proxy credentials live strictly inside host-configured
  providers—WASM guests only pass logical provider names (e.g. `"litellm"`,
  `"openai"`, `"anthropic"`) and model aliases.

  ## Configuration

  - Built-in providers registered by default:
    - `"openai"` → `OxRuntime.LlmProvider.OpenAI`
    - `"litellm"` → `OxRuntime.LlmProvider.LiteLLM`
    - `"anthropic"` → `OxRuntime.LlmProvider.Anthropic`
  - Set the host default via `OX_RUNTIME_LLM_PROVIDER` (or `:default_llm_provider`).
  - Register extra custom providers via `:llm_providers`, e.g.:
    `%{"vllm" => {OxRuntime.LlmProvider.OpenAICompat, base_url: "http://vllm:8000/v1", require_api_key: false}}`
  - Single-module override `:llm_provider` remains supported (useful for test mocks).
  """

  @type delta_callback :: (String.t() -> any())
  @type provider_entry :: module() | {module(), keyword()}

  @callback stream_complete(map(), delta_callback(), keyword()) ::
              {:ok,
               %{
                 required(:text) => String.t(),
                 required(:model) => String.t(),
                 required(:input_tokens) => non_neg_integer(),
                 required(:output_tokens) => non_neg_integer(),
                 optional(:tool_calls) => [map()],
                 optional(:finish_reason) => String.t() | nil
               }}
              | {:error, term()}

  @builtin_providers %{
    "openai" => OxRuntime.LlmProvider.OpenAI,
    "litellm" => OxRuntime.LlmProvider.LiteLLM,
    "anthropic" => OxRuntime.LlmProvider.Anthropic
  }

  @doc """
  Returns the configured single-module override or the default provider module.
  """
  @spec provider() :: module()
  def provider do
    case resolve(nil) do
      {:ok, {mod, _opts}} -> mod
      {:error, _} -> OxRuntime.LlmProvider.OpenAI
    end
  end

  @doc """
  Returns the active host default provider name (e.g. `"openai"` or `"litellm"`).
  """
  @spec default_provider_name() :: String.t()
  def default_provider_name do
    (Application.get_env(:ox_runtime, :default_llm_provider) ||
       System.get_env("OX_RUNTIME_LLM_PROVIDER") ||
       "openai")
    |> to_string()
    |> String.trim()
    |> String.downcase()
    |> case do
      "" -> "openai"
      name -> name
    end
  end

  @doc """
  Returns the merged map of all registered provider names to `{module, opts}` or `module`.
  """
  @spec registry() :: %{String.t() => provider_entry()}
  def registry do
    custom =
      Application.get_env(:ox_runtime, :llm_providers, %{})
      |> Enum.map(fn {k, v} -> {String.downcase(to_string(k)), v} end)
      |> Map.new()

    Map.merge(@builtin_providers, custom)
  end

  @doc """
  Determines the effective logical provider name for an `llm.invoke` request:
  `input["provider"]` → `grant["default_provider"]` → host default.
  """
  @spec effective_provider_name(map(), map()) :: String.t()
  def effective_provider_name(input \\ %{}, grant \\ %{}) do
    raw =
      Map.get(input, "provider") ||
        Map.get(grant, "default_provider") ||
        default_provider_name()

    case raw do
      s when is_binary(s) ->
        case s |> String.trim() |> String.downcase() do
          "" -> default_provider_name()
          "default" -> default_provider_name()
          name -> name
        end

      _ ->
        "__invalid_provider__"
    end
  end

  @doc """
  Resolves a logical provider name into `{:ok, {module, opts}}` or `{:error, {:unknown_llm_provider, name}}`.

  If the single-module override `:llm_provider` is explicitly configured in
  Application env and `name` is `nil` or `"default"` (or not overridden in `:llm_providers`),
  it takes precedence for backwards compatibility with test mocks.
  """
  @spec resolve(String.t() | nil) :: {:ok, {module(), keyword()}} | {:error, term()}
  def resolve(name \\ nil) do
    override = Application.get_env(:ox_runtime, :llm_provider)
    reg = registry()

    normalized =
      case name do
        nil -> nil
        "" -> nil
        "default" -> nil
        n -> n |> to_string() |> String.trim() |> String.downcase()
      end

    cond do
      is_atom(override) and override != nil and normalized == nil ->
        {:ok, {override, []}}

      is_atom(override) and override != nil and not Map.has_key?(reg, normalized) ->
        {:error, {:unknown_llm_provider, normalized}}

      is_atom(override) and override != nil and
        not Map.has_key?(Application.get_env(:ox_runtime, :llm_providers, %{}), normalized) and
          normalized == default_provider_name() ->
        {:ok, {override, []}}

      true ->
        target = normalized || default_provider_name()

        case Map.fetch(reg, target) do
          {:ok, {mod, opts}} when is_atom(mod) and is_list(opts) ->
            {:ok, {mod, opts}}

          {:ok, mod} when is_atom(mod) ->
            {:ok, {mod, []}}

          :error ->
            {:error, {:unknown_llm_provider, target}}
        end
    end
  end

  @doc """
  Executes `stream_complete/3` against the resolved provider.
  """
  @spec stream_complete(String.t() | nil, map(), delta_callback(), keyword()) ::
          {:ok, map()} | {:error, term()}
  def stream_complete(provider_name, input, emit_delta_fn, runtime_opts \\ []) do
    with {:ok, {mod, base_opts}} <- resolve(provider_name) do
      mod.stream_complete(input, emit_delta_fn, Keyword.merge(base_opts, runtime_opts))
    end
  end
end
