defmodule OxRuntime.Templates do
  @moduledoc """
  Built-in WebAssembly guest templates (e.g. `"chat"` → `chat_agent.wasm`,
  `"echo"` → `echo_agent.wasm`), auto-discovered from release `priv/guests/`
  or local Rust build output and cached in `OxRuntime.ArtifactCache`.
  """

  alias OxRuntime.ArtifactCache

  @allowed_templates ~w(chat echo)

  @spec load(String.t()) :: {:ok, %{sha256: String.t(), bytes: binary()}} | {:error, term()}
  def load(name \\ "chat") when is_binary(name) do
    norm = name |> String.trim() |> String.downcase()

    if norm not in @allowed_templates do
      {:error, {:unknown_template, norm}}
    else
      configured =
        Application.get_env(:ox_runtime, :guest_templates, %{})
        |> Map.get(norm)

      cond do
        is_binary(configured) and ArtifactCache.valid_sha256?(configured) and
            not File.exists?(configured) ->
          ArtifactCache.get_bytes(configured)

        is_binary(configured) and File.exists?(configured) ->
          register_cached_file(configured)

        true ->
          case discover_path(norm) do
            {:ok, path} -> register_cached_file(path)
            :error -> {:error, {:template_not_found, norm}}
          end
      end
    end
  end

  defp discover_path(name) do
    wasm_name = "#{name}_agent.wasm"

    candidates = [
      Path.join([Application.app_dir(:ox_runtime, "priv"), "guests", wasm_name]),
      Path.expand("priv/guests/#{wasm_name}"),
      Path.expand("guests/#{name}_agent/target/wasm32-unknown-unknown/release/#{wasm_name}"),
      "/app/priv/guests/#{wasm_name}"
    ]

    case Enum.find(candidates, &File.exists?/1) do
      nil -> :error
      path -> {:ok, path}
    end
  end

  defp register_cached_file(path) do
    cache_key = {__MODULE__, :template_cache, path}

    case File.stat(path) do
      {:ok, %File.Stat{mtime: mtime, size: size}} ->
        case :persistent_term.get(cache_key, nil) do
          {^mtime, ^size, sha256} ->
            case ArtifactCache.get_bytes(sha256) do
              {:ok, entry} -> {:ok, entry}
              {:error, _} -> load_and_cache(path, mtime, size, cache_key)
            end

          _ ->
            load_and_cache(path, mtime, size, cache_key)
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp load_and_cache(path, mtime, size, cache_key) do
    case File.read(path) do
      {:ok, bytes} ->
        case ArtifactCache.put(bytes) do
          {:ok, sha256} ->
            :persistent_term.put(cache_key, {mtime, size, sha256})
            {:ok, %{sha256: sha256, bytes: bytes}}

          {:error, reason} ->
            {:error, reason}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end
end
