defmodule OxRuntime.LlmProvider do
  @moduledoc """
  Host-side LLM inference behaviour.

  API keys and provider credentials live strictly inside implementations of this
  behaviour—WASM guests only pass logical model aliases (e.g. `"default"`).
  """

  @type delta_callback :: (String.t() -> any())

  @callback stream_complete(map(), delta_callback(), keyword()) ::
              {:ok,
               %{
                 text: String.t(),
                 model: String.t(),
                 input_tokens: non_neg_integer(),
                 output_tokens: non_neg_integer()
               }}
              | {:error, term()}

  @spec provider() :: module()
  def provider do
    Application.get_env(:ox_runtime, :llm_provider, OxRuntime.LlmProvider.OpenAI)
  end
end
