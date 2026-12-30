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
    - `"xai"` / `"grok"` → `OxRuntime.LlmProvider.XAI`
    - `"gemini"` / `"google"` → `OxRuntime.LlmProvider.Gemini`
  - Set the host default via `OX_RUNTIME_LLM_PROVIDER` (or `:default_llm_provider`).
  - Register extra OpenAI-compatible providers dynamically via `OX_RUNTIME_EXTRA_LLM_PROVIDERS`
    JSON env var, e.g.:
    `{"openrouter":{"base_url":"https://openrouter.ai/api/v1","api_key_env":"OPENROUTER_API_KEY","fallback_model":"x-ai/grok-4.1-fast"},"ollama":{"base_url":"http://ollama:11434/v1","require_api_key":false,"fallback_model":"llama3.2"}}`
  - Or via Application env `:llm_providers`, e.g.:
    `%{"vllm" => {OxRuntime.LlmProvider.OpenAICompat, base_url: "http://vllm:8000/v1", require_api_key: false}}`
  - Single-module override `:llm_provider` remains supported (useful for test mocks).
  """

  require Logger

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
    "anthropic" => OxRuntime.LlmProvider.Anthropic,
    "xai" => OxRuntime.LlmProvider.XAI,
    "grok" => OxRuntime.LlmProvider.XAI,
    "gemini" => OxRuntime.LlmProvider.Gemini,
    "google" => OxRuntime.LlmProvider.Gemini
  }

  @provider_name_regex ~r/\A[a-z0-9][a-z0-9._-]{0,31}\z/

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

    @builtin_providers
    |> Map.merge(env_extra_providers())
    |> Map.merge(custom)
  end

  defp env_extra_providers do
    case System.get_env("OX_RUNTIME_EXTRA_LLM_PROVIDERS") do
      raw when is_binary(raw) ->
        trimmed = String.trim(raw)

        if trimmed == "" do
          %{}
        else
          case Jason.decode(trimmed) do
            {:ok, map} when is_map(map) ->
              Enum.reduce(map, %{}, fn {raw_name, cfg}, acc ->
                case parse_extra_provider(raw_name, cfg) do
                  {:ok, name, entry} ->
                    Map.put(acc, name, entry)

                  :error ->
                    Logger.warning(
                      "Ignoring invalid OX_RUNTIME_EXTRA_LLM_PROVIDERS entry: #{inspect(raw_name)}"
                    )

                    acc
                end
              end)

            _ ->
              Logger.warning("Ignoring malformed OX_RUNTIME_EXTRA_LLM_PROVIDERS JSON")
              %{}
          end
        end

      _ ->
        %{}
    end
  end

  defp parse_extra_provider(raw_name, cfg) when is_binary(raw_name) and is_map(cfg) do
    name = raw_name |> String.trim() |> String.downcase()
    base_url = Map.get(cfg, "base_url")

    with true <- name != "default" and Regex.match?(@provider_name_regex, name),
         true <- valid_http_url?(base_url) do
      opts =
        [
          base_url: String.trim(base_url),
          require_api_key: Map.get(cfg, "require_api_key", true) != false,
          include_usage: Map.get(cfg, "include_usage", true) != false
        ]
        |> maybe_put_opt(:api_key, Map.get(cfg, "api_key"))
        |> maybe_put_opt(:api_key_env, Map.get(cfg, "api_key_env"))
        |> maybe_put_opt(:model_env, Map.get(cfg, "model_env"))
        |> maybe_put_opt(:default_model, Map.get(cfg, "default_model"))
        |> maybe_put_opt(:fallback_model, Map.get(cfg, "fallback_model"))

      {:ok, name, {OxRuntime.LlmProvider.OpenAICompat, opts}}
    else
      _ -> :error
    end
  end

  defp parse_extra_provider(_, _), do: :error

  defp valid_http_url?(url) when is_binary(url) do
    case URI.parse(String.trim(url)) do
      %URI{scheme: s, host: h} when is_binary(s) and is_binary(h) and h != "" ->
        String.downcase(s) in ["http", "https"]

      _ ->
        false
    end
  end

  defp valid_http_url?(_), do: false

  defp maybe_put_opt(opts, key, val) when is_binary(val) do
    trimmed = String.trim(val)
    if trimmed == "", do: opts, else: Keyword.put(opts, key, trimmed)
  end

  defp maybe_put_opt(opts, _key, _), do: opts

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
