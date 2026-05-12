defmodule DeltaShare.Client do
  @moduledoc """
  HTTP client wrapper for Delta Sharing API requests.

  Uses Req under the hood with bearer token authentication.
  """

  alias DeltaShare.{Error, Profile}

  @enforce_keys [:profile, :req]
  @derive {Inspect, except: [:req]}
  defstruct [:profile, :req, :capabilities]

  @type response_format :: :parquet | :delta
  @type capability_opt ::
          {:response_format, response_format()}
          | {:reader_features, [String.t()]}
          | {:include_end_stream_action, boolean()}

  @type t :: %__MODULE__{
          profile: Profile.t(),
          req: Req.Request.t(),
          capabilities: [capability_opt()] | nil
        }

  @user_agent "delta_share_elixir/0.1"

  @doc """
  Creates a new client from a Profile.

  ## Options

  - `:capabilities` - List of Delta Sharing capabilities to advertise (see `t:capability_opt/0`)
  - All other options are passed to `Req.new/1`

  ## Examples

      profile = DeltaShare.Profile.from_file!("my.share")
      client = DeltaShare.Client.new(profile)

      # With capabilities
      client = DeltaShare.Client.new(profile,
        capabilities: [
          response_format: :parquet,
          reader_features: ["deletionVectors"],
          include_end_stream_action: true
        ]
      )
  """
  @spec new(Profile.t(), keyword()) :: t()
  def new(%Profile{} = profile, opts \\ []) do
    Profile.ensure_not_expired!(profile)

    {capabilities, req_opts} = Keyword.pop(opts, :capabilities)

    default_opts = [
      base_url: profile.endpoint,
      headers: [
        {"authorization", "Bearer #{profile.bearer_token}"},
        {"user-agent", @user_agent},
        {"accept", "*/*"}
      ]
    ]

    req = Req.new(Keyword.merge(default_opts, req_opts))

    %__MODULE__{profile: profile, req: req, capabilities: capabilities}
  end

  @doc """
  Performs a GET request expecting JSON response.

  Returns `{:ok, decoded_body}` or `{:error, %DeltaShare.Error{}}`.

  ## Examples

      {:ok, body} = DeltaShare.Client.get_json(client, "/shares", [])
  """
  @spec get_json(t(), String.t(), keyword()) :: {:ok, map()} | {:error, Error.t()}
  def get_json(%__MODULE__{req: req}, path, params \\ []) do
    request = Req.merge(req, url: path, params: params)

    case Req.get(request) do
      {:ok, %Req.Response{status: status, body: body}} when status in 200..299 ->
        {:ok, body}

      {:ok, response} ->
        {:error, Error.from_response(response)}

      {:error, exception} ->
        {:error, %Error{status: nil, code: nil, message: Exception.message(exception)}}
    end
  end

  @doc """
  Performs a POST request with JSON body expecting NDJSON response.

  Returns `{:ok, [decoded_lines], headers_map}` or `{:error, %DeltaShare.Error{}}`.

  The headers map contains lowercased header names as keys (e.g., "delta-table-version").

  ## Options

  - `:strict` - When true, validates Content-Type header matches expected value (default: false)

  ## Examples

      {:ok, lines, headers} = DeltaShare.Client.post_ndjson(client, "/query", %{})
      {:ok, lines, headers} = DeltaShare.Client.post_ndjson(client, "/query", %{}, strict: true)
  """
  @spec post_ndjson(t(), String.t(), map(), keyword()) ::
          {:ok, [map()], map()} | {:error, Error.t()}
  def post_ndjson(
        %__MODULE__{req: req, capabilities: capabilities},
        path,
        body \\ %{},
        opts \\ []
      ) do
    headers = [{"content-type", "application/json; charset=utf-8"}]

    headers =
      case build_capabilities_header(capabilities) do
        nil -> headers
        cap_header -> [{"delta-sharing-capabilities", cap_header} | headers]
      end

    request =
      Req.merge(req,
        url: path,
        json: body,
        headers: headers,
        # Disable automatic JSON decoding since response is NDJSON
        decode_body: false
      )

    case Req.post(request) do
      {:ok, %Req.Response{status: status, headers: resp_headers, body: body}}
      when status in 200..299 ->
        if opts[:strict] do
          validate_content_type!(resp_headers, "application/x-ndjson")
        end

        lines = parse_ndjson(body)
        headers_map = normalize_headers(resp_headers)

        # Validate response format and EndStreamAction if requested
        validate_response!(lines, headers_map, capabilities)

        {:ok, lines, headers_map}

      {:ok, response} ->
        {:error, Error.from_response(response)}

      {:error, exception} ->
        {:error, %Error{status: nil, code: nil, message: Exception.message(exception)}}
    end
  end

  @doc """
  Performs a GET request expecting NDJSON response.

  Returns `{:ok, [decoded_lines], headers_map}` or `{:error, %DeltaShare.Error{}}`.

  The headers map contains lowercased header names as keys (e.g., "delta-table-version").

  ## Options

  - `:strict` - When true, validates Content-Type header matches expected value (default: false)

  ## Examples

      {:ok, lines, headers} = DeltaShare.Client.get_ndjson(client, "/metadata")
      {:ok, lines, headers} = DeltaShare.Client.get_ndjson(client, "/metadata", [], strict: true)
  """
  @spec get_ndjson(t(), String.t(), keyword(), keyword()) ::
          {:ok, [map()], map()} | {:error, Error.t()}
  def get_ndjson(
        %__MODULE__{req: req, capabilities: capabilities},
        path,
        params \\ [],
        opts \\ []
      ) do
    headers =
      case build_capabilities_header(capabilities) do
        nil -> []
        cap_header -> [{"delta-sharing-capabilities", cap_header}]
      end

    request = Req.merge(req, url: path, params: params, headers: headers, decode_body: false)

    case Req.get(request) do
      {:ok, %Req.Response{status: status, headers: resp_headers, body: body}}
      when status in 200..299 ->
        if opts[:strict] do
          validate_content_type!(resp_headers, "application/x-ndjson")
        end

        lines = parse_ndjson(body)
        headers_map = normalize_headers(resp_headers)

        # Validate response format and EndStreamAction if requested
        validate_response!(lines, headers_map, capabilities)

        {:ok, lines, headers_map}

      {:ok, response} ->
        {:error, Error.from_response(response)}

      {:error, exception} ->
        {:error, %Error{status: nil, code: nil, message: Exception.message(exception)}}
    end
  end

  @doc """
  Performs a GET request to get table version from headers.

  Returns `{:ok, version}` or `{:error, %DeltaShare.Error{}}`.
  """
  @spec head_table_version(t(), String.t(), keyword()) ::
          {:ok, non_neg_integer()} | {:error, Error.t()}
  def head_table_version(%__MODULE__{req: req}, path, params \\ []) do
    request = Req.merge(req, url: path, params: params)

    case Req.get(request) do
      {:ok, %Req.Response{status: status, headers: headers}} when status in 200..299 ->
        case get_header(headers, "delta-table-version") do
          nil ->
            {:error,
             %Error{
               status: nil,
               code: "MISSING_HEADER",
               message: "delta-table-version header not found"
             }}

          version_str ->
            {:ok, String.to_integer(version_str)}
        end

      {:ok, response} ->
        {:error, Error.from_response(response)}

      {:error, exception} ->
        {:error, %Error{status: nil, code: nil, message: Exception.message(exception)}}
    end
  end

  # Private helpers

  defp parse_ndjson(body) when is_binary(body) do
    body
    |> String.split("\n", trim: true)
    |> Enum.map(&Jason.decode!/1)
  end

  defp get_header(headers, key) do
    key_downcase = String.downcase(key)

    Enum.find_value(headers, fn {k, v} ->
      if String.downcase(k) == key_downcase do
        extract_header_value(v)
      end
    end)
  end

  defp extract_header_value(v) when is_list(v), do: List.first(v)
  defp extract_header_value(v), do: v

  defp normalize_headers(headers) do
    headers
    |> Enum.map(fn {k, v} -> {String.downcase(k), v} end)
    |> Enum.into(%{})
  end

  defp validate_response!(lines, headers_map, capabilities) do
    # Validate response format - default to parquet if not specified
    requested_format = get_requested_format(capabilities)
    DeltaShare.Query.validate_response_format(lines, requested_format)

    # Validate EndStreamAction contract
    validate_end_stream_action!(lines, headers_map)
  end

  defp get_requested_format(nil), do: :parquet
  defp get_requested_format([]), do: :parquet

  defp get_requested_format(capabilities) do
    Enum.find_value(capabilities, :parquet, fn
      {:response_format, format} -> format
      _ -> false
    end)
  end

  defp validate_end_stream_action!(lines, headers_map) do
    # Check if server echoed includeendstreamaction=true
    server_caps = get_header_value(headers_map, "delta-sharing-capabilities")

    if server_caps &&
         String.contains?(String.downcase(server_caps), "includeendstreamaction=true") do
      # Server promised EndStreamAction, verify it exists
      has_end_stream = Enum.any?(lines, fn line -> Map.has_key?(line, "endStreamAction") end)

      unless has_end_stream do
        raise Error,
          status: nil,
          code: "STREAM_ERROR",
          message: """
          EndStreamAction missing but required by capability negotiation.

          The server echoed includeendstreamaction=true in the response header,
          which means it promised to include an EndStreamAction. However, the
          EndStreamAction was not found in the response stream.

          This may indicate a truncated HTTP response or a server protocol violation.
          Per PROTOCOL.md:2604-2605, the client must throw an exception when the
          EndStreamAction is missing after being promised.
          """
      end
    end
  end

  defp get_header_value(headers_map, key) do
    case Map.get(headers_map, key) do
      nil -> nil
      [value | _] when is_binary(value) -> value
      value when is_binary(value) -> value
      _ -> nil
    end
  end

  defp validate_content_type!(headers, expected_prefix) do
    actual = get_header(headers, "content-type")

    unless actual && String.starts_with?(actual, expected_prefix) do
      raise Error,
        status: nil,
        code: "INVALID_CONTENT_TYPE",
        message:
          "Expected Content-Type to start with '#{expected_prefix}', got '#{actual || "missing"}'"
    end
  end

  @doc """
  Builds the delta-sharing-capabilities header value from capability options.

  ## Examples

      iex> build_capabilities_header([response_format: :parquet])
      "responseformat=parquet"

      iex> build_capabilities_header([
      ...>   response_format: :parquet,
      ...>   reader_features: ["deletionVectors", "columnMapping"],
      ...>   include_end_stream_action: true
      ...> ])
      "responseformat=parquet;readerfeatures=deletionvectors,columnmapping;includeendstreamaction=true"
  """
  @spec build_capabilities_header([capability_opt()]) :: String.t() | nil
  def build_capabilities_header(nil), do: nil
  def build_capabilities_header([]), do: nil

  def build_capabilities_header(capabilities) do
    capabilities
    |> Enum.map(fn
      {:response_format, format} ->
        "responseformat=#{format}"

      {:reader_features, features} when is_list(features) ->
        features_str = Enum.join(features, ",") |> String.downcase()
        "readerfeatures=#{features_str}"

      {:include_end_stream_action, true} ->
        "includeendstreamaction=true"

      {:include_end_stream_action, false} ->
        "includeendstreamaction=false"

      _ ->
        nil
    end)
    |> Enum.reject(&is_nil/1)
    |> case do
      [] -> nil
      parts -> Enum.join(parts, ";")
    end
  end
end
