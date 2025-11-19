defmodule DeltaShare.Query do
  @moduledoc """
  Handles building and parsing Delta Sharing query requests and NDJSON responses.
  """

  require Logger

  alias DeltaShare.Types.{
    File,
    Protocol,
    Metadata,
    TableSnapshot,
    Action,
    ChangeDataFeed,
    EndStreamAction
  }

  @type query_opt ::
          {:predicate_hints, [String.t()]}
          | {:json_predicate_hints, String.t()}
          | {:limit_hint, non_neg_integer()}
          | {:version, non_neg_integer()}
          | {:timestamp, String.t()}
          | {:starting_version, non_neg_integer()}
          | {:ending_version, non_neg_integer()}
          | {:include_refresh_token, boolean()}
          | {:refresh_token, String.t()}
          | {:page_token, String.t()}

  @type cdf_opt ::
          {:starting_version, non_neg_integer()}
          | {:starting_timestamp, String.t()}
          | {:ending_version, non_neg_integer()}
          | {:ending_timestamp, String.t()}
          | {:include_historical_metadata, boolean()}
          | {:page_token, String.t()}

  @doc """
  Builds a query request body from options.

  Per the Delta Sharing protocol, an empty JSON object (`{}`) is sent when no query
  options are provided.

  ## Options

  - `:predicate_hints` - List of SQL predicate hints
  - `:json_predicate_hints` - JSON-encoded predicate hints string (not a map)
  - `:limit_hint` - Hint for maximum number of rows
  - `:version` - Specific table version to query
  - `:timestamp` - Timestamp for time travel query
  - `:starting_version` - Starting version for CDF
  - `:ending_version` - Ending version for CDF
  - `:include_refresh_token` - Request refresh token in EndStreamAction for URL refresh.
    **Server implementation feature** (tested in reference server, not documented in PROTOCOL.md).
    When true, the server returns a `refreshToken` in the `endStreamAction` response that
    can be used to re-fetch the same query snapshot with fresh pre-signed URLs. This solves
    the problem of pre-signed URL expiration in long-running queries.
  - `:refresh_token` - Token from `EndStreamAction.refresh_token` to refresh the same snapshot
    with fresh pre-signed URLs. Use this when the original URLs have expired.
  - `:page_token` - Token from `EndStreamAction.next_page_token` to fetch the next page of results
  """
  @spec build_query_body([query_opt()]) :: map()
  def build_query_body(opts \\ []) do
    opts
    |> Enum.reduce(%{}, fn
      {:predicate_hints, hints}, acc ->
        Map.put(acc, "predicateHints", hints)

      {:json_predicate_hints, hints}, acc ->
        Map.put(acc, "jsonPredicateHints", hints)

      {:limit_hint, limit}, acc ->
        Map.put(acc, "limitHint", limit)

      {:version, version}, acc ->
        Map.put(acc, "version", version)

      {:timestamp, timestamp}, acc ->
        Map.put(acc, "timestamp", timestamp)

      {:starting_version, version}, acc ->
        Map.put(acc, "startingVersion", version)

      {:ending_version, version}, acc ->
        Map.put(acc, "endingVersion", version)

      # Server implementation feature: includeRefreshToken is implemented and tested
      # in the reference Delta Sharing server, but not documented in PROTOCOL.md.
      # When true, server returns a refreshToken to refresh expired pre-signed URLs.
      {:include_refresh_token, value}, acc ->
        Map.put(acc, "includeRefreshToken", value)

      # Use a refresh token to get the same snapshot with fresh pre-signed URLs
      {:refresh_token, token}, acc ->
        Map.put(acc, "refreshToken", token)

      {:page_token, token}, acc ->
        Map.put(acc, "pageToken", token)

      _other, acc ->
        acc
    end)
  end

  @doc """
  Builds CDF query parameters from options.

  ## Options

  - `:starting_version` - Starting version (required unless starting_timestamp given)
  - `:starting_timestamp` - ISO 8601 timestamp alternative to starting_version
  - `:ending_version` - Ending version (optional)
  - `:ending_timestamp` - ISO 8601 timestamp alternative to ending_version
  - `:include_historical_metadata` - Include metadata changes (optional)
  - `:page_token` - Token from `EndStreamAction.next_page_token` to fetch next page
  """
  @spec build_cdf_params([cdf_opt()]) :: keyword()
  def build_cdf_params(opts \\ []) do
    []
    |> maybe_add_param(:startingVersion, opts[:starting_version])
    |> maybe_add_param(:startingTimestamp, opts[:starting_timestamp])
    |> maybe_add_param(:endingVersion, opts[:ending_version])
    |> maybe_add_param(:endingTimestamp, opts[:ending_timestamp])
    |> maybe_add_param(:includeHistoricalMetadata, opts[:include_historical_metadata])
    |> maybe_add_param(:pageToken, opts[:page_token])
  end

  defp maybe_add_param(params, _key, nil), do: params
  defp maybe_add_param(params, key, value), do: [{key, value} | params]

  @doc """
  Parses NDJSON lines into a TableSnapshot struct.

  Automatically detects and handles both parquet and delta format responses.

  The NDJSON format contains:
  - `protocol` line with reader version info (or deltaProtocol wrapper)
  - `metaData` line with table metadata (or deltaMetadata wrapper)
  - `file` or `add` lines with Parquet file information (or deltaSingleAction wrapper)
  - `remove` lines (ignored for snapshot)
  - `endStreamAction` line (optional, for pagination/errors)
  """
  @spec parse_snapshot([map()]) :: TableSnapshot.t()
  def parse_snapshot(lines) when is_list(lines) do
    # Auto-detect format and unwrap if needed
    lines = maybe_unwrap_delta_format(lines)

    snapshot =
      Enum.reduce(lines, %TableSnapshot{files: []}, fn line, snapshot ->
        cond do
          Map.has_key?(line, "protocol") ->
            %{snapshot | protocol: Protocol.from_map(line["protocol"])}

          Map.has_key?(line, "metaData") ->
            metadata = Metadata.from_map(line["metaData"])
            version = metadata.version || snapshot.version
            %{snapshot | metadata: metadata, version: version}

          Map.has_key?(line, "file") ->
            file = File.from_map(line["file"])
            %{snapshot | files: [file | snapshot.files]}

          Map.has_key?(line, "add") ->
            # CDF add action - treat same as file for snapshot purposes
            file = File.from_map(line["add"])
            %{snapshot | files: [file | snapshot.files]}

          Map.has_key?(line, "remove") ->
            # Ignore remove actions for snapshot
            snapshot

          Map.has_key?(line, "endStreamAction") ->
            end_action = EndStreamAction.from_map(line["endStreamAction"])
            %{snapshot | end_stream_action: end_action}

          true ->
            # Unknown line type - may indicate delta format response or protocol evolution
            line_types = Map.keys(line)

            Logger.warning(
              "Unknown NDJSON line type encountered in snapshot response: #{inspect(line_types)}. " <>
                "This may indicate a delta format response (not yet supported) or a newer protocol version."
            )

            snapshot
        end
      end)

    %{snapshot | files: Enum.reverse(snapshot.files)}
  end

  @doc """
  Parses NDJSON lines into a ChangeDataFeed struct.

  Automatically detects and handles both parquet and delta format responses.

  The NDJSON format contains:
  - `protocol` line with reader version info (or deltaProtocol wrapper)
  - `metaData` line with table metadata (or deltaMetadata wrapper)
  - `add`, `remove`, or `cdf` action lines (or deltaSingleAction wrapper)
  - `endStreamAction` line (optional)
  """
  @spec parse_cdf([map()]) :: ChangeDataFeed.t()
  def parse_cdf(lines) when is_list(lines) do
    # Auto-detect format and unwrap if needed
    lines = maybe_unwrap_delta_format(lines)

    cdf =
      Enum.reduce(lines, %ChangeDataFeed{actions: []}, fn line, cdf ->
        cond do
          Map.has_key?(line, "protocol") ->
            %{cdf | protocol: Protocol.from_map(line["protocol"])}

          Map.has_key?(line, "metaData") ->
            metadata = Metadata.from_map(line["metaData"])
            version = metadata.version || cdf.version
            %{cdf | metadata: metadata, version: version}

          Map.has_key?(line, "add") ->
            action = Action.from_map(:add, line["add"])
            %{cdf | actions: [action | cdf.actions]}

          Map.has_key?(line, "remove") ->
            action = Action.from_map(:remove, line["remove"])
            %{cdf | actions: [action | cdf.actions]}

          Map.has_key?(line, "cdf") ->
            action = Action.from_map(:cdf, line["cdf"])
            %{cdf | actions: [action | cdf.actions]}

          Map.has_key?(line, "endStreamAction") ->
            end_action = EndStreamAction.from_map(line["endStreamAction"])
            %{cdf | end_stream_action: end_action}

          true ->
            # Unknown line type - may indicate delta format response or protocol evolution
            line_types = Map.keys(line)

            Logger.warning(
              "Unknown NDJSON line type encountered in CDF response: #{inspect(line_types)}. " <>
                "This may indicate a delta format response (not yet supported) or a newer protocol version."
            )

            cdf
        end
      end)

    # Reverse actions to maintain original order (O(N) instead of O(N²))
    %{cdf | actions: Enum.reverse(cdf.actions)}
  end

  @doc """
  Extracts just the files from parsed NDJSON lines.
  """
  @spec extract_files([map()]) :: [File.t()]
  def extract_files(lines) when is_list(lines) do
    lines
    |> Enum.flat_map(fn line ->
      cond do
        Map.has_key?(line, "file") ->
          [File.from_map(line["file"])]

        Map.has_key?(line, "add") ->
          [File.from_map(line["add"])]

        true ->
          []
      end
    end)
  end

  @doc """
  Detects the response format (parquet or delta) from NDJSON lines.

  Delta format responses wrap items in deltaProtocol, deltaMetadata, and deltaSingleAction fields.
  Parquet format responses have direct protocol, metaData, file, add, remove, cdf fields.
  """
  @spec detect_response_format([map()]) :: :parquet | :delta
  def detect_response_format([]), do: :parquet

  def detect_response_format(lines) when is_list(lines) do
    Enum.reduce_while(lines, :parquet, fn line, _acc ->
      if delta_format_line?(line) do
        {:halt, :delta}
      else
        {:cont, :parquet}
      end
    end)
  end

  # Helper to check if a line indicates delta format response
  defp delta_format_line?(line) do
    delta_indicators = [
      {"protocol", "deltaProtocol"},
      {"metaData", "deltaMetadata"},
      {"file", "deltaSingleAction"},
      {"add", "deltaSingleAction"},
      {"remove", "deltaSingleAction"},
      {"cdf", "deltaSingleAction"}
    ]

    Enum.any?(delta_indicators, fn {outer_key, inner_key} ->
      Map.has_key?(line[outer_key] || %{}, inner_key)
    end)
  end

  @doc """
  Validates that the response format matches the requested format.

  Per PROTOCOL.md:2563-2565, the client must throw an error only when:
  - Client requests parquet and receives delta (table requires advanced features)

  Per PROTOCOL.md:2563-2565, the client must NOT throw an error when:
  - Client requests delta and receives parquet (server downgrade is allowed)
  """
  @spec validate_response_format([map()], :parquet | :delta) :: :ok
  def validate_response_format(lines, requested_format) do
    actual_format = detect_response_format(lines)

    cond do
      actual_format == requested_format ->
        :ok

      actual_format == :delta and requested_format == :parquet ->
        raise DeltaShare.Error,
          status: nil,
          code: "RESPONSE_FORMAT_MISMATCH",
          message: """
          Server received delta format response but requested parquet format.

          This table requires advanced reader features (minReaderVersion > 1) such as
          deletion vectors or column mapping. The client must support delta format to
          read this table.

          To request delta format, set: capabilities: [response_format: :delta]
          """

      actual_format == :parquet and requested_format == :delta ->
        # Per PROTOCOL.md:2563-2565: "If the client requests delta format and the response
        # is in parquet format, the delta sharing client will NOT throw an error."
        # Server is allowed to downgrade to parquet if table doesn't require advanced features.
        :ok

      true ->
        :ok
    end
  end

  @doc """
  Parses delta-format NDJSON lines into a TableSnapshot struct.

  Delta format wraps responses in deltaProtocol, deltaMetadata, and deltaSingleAction fields.
  This function unwraps those structures and delegates to the inner parsers.
  """
  @spec parse_delta_snapshot([map()]) :: TableSnapshot.t()
  def parse_delta_snapshot(lines) when is_list(lines) do
    # Unwrap delta format wrappers
    unwrapped_lines = unwrap_delta_lines(lines)
    # Use regular parser on unwrapped lines
    parse_snapshot(unwrapped_lines)
  end

  @doc """
  Parses delta-format NDJSON lines into a ChangeDataFeed struct.

  Delta format wraps responses in deltaProtocol, deltaMetadata, and deltaSingleAction fields.
  This function unwraps those structures and delegates to the inner parsers.
  """
  @spec parse_delta_cdf([map()]) :: ChangeDataFeed.t()
  def parse_delta_cdf(lines) when is_list(lines) do
    # Unwrap delta format wrappers
    unwrapped_lines = unwrap_delta_lines(lines)
    # Use regular parser on unwrapped lines
    parse_cdf(unwrapped_lines)
  end

  # Auto-detect format and unwrap delta format if needed
  defp maybe_unwrap_delta_format(lines) when is_list(lines) do
    case detect_response_format(lines) do
      :delta -> unwrap_delta_lines(lines)
      :parquet -> lines
    end
  end

  # Private helper to unwrap delta format wrappers
  defp unwrap_delta_lines(lines) when is_list(lines) do
    Enum.map(lines, &unwrap_delta_line/1)
  end

  # Unwrap a single delta format line
  defp unwrap_delta_line(line) do
    cond do
      has_delta_protocol?(line) ->
        unwrap_protocol_line(line)

      has_delta_metadata?(line) ->
        unwrap_metadata_line(line)

      has_delta_single_action?(line, "file") ->
        unwrap_delta_single_action("file", line["file"])

      has_delta_single_action?(line, "add") ->
        unwrap_delta_single_action("add", line["add"])

      has_delta_single_action?(line, "remove") ->
        unwrap_delta_single_action("remove", line["remove"])

      has_delta_single_action?(line, "cdf") ->
        unwrap_delta_single_action("cdf", line["cdf"])

      true ->
        line
    end
  end

  # Check if line has deltaProtocol
  defp has_delta_protocol?(line) do
    Map.has_key?(line, "protocol") and is_map(line["protocol"]["deltaProtocol"])
  end

  # Check if line has deltaMetadata
  defp has_delta_metadata?(line) do
    Map.has_key?(line, "metaData") and is_map(line["metaData"]["deltaMetadata"])
  end

  # Check if line has deltaSingleAction in specified field
  defp has_delta_single_action?(line, field) do
    Map.has_key?(line, field) and is_map(line[field]["deltaSingleAction"])
  end

  # Unwrap deltaProtocol line
  defp unwrap_protocol_line(line) do
    %{"protocol" => line["protocol"]["deltaProtocol"]}
  end

  # Unwrap deltaMetadata line, preserving outer fields
  defp unwrap_metadata_line(line) do
    outer = line["metaData"]
    inner = outer["deltaMetadata"]

    metadata =
      inner
      |> Map.put("version", outer["version"])
      |> Map.put("size", outer["size"])
      |> Map.put("numFiles", outer["numFiles"])

    %{"metaData" => metadata}
  end

  # Helper to unwrap deltaSingleAction wrapper
  defp unwrap_delta_single_action(line_type, outer_map) do
    single_action = outer_map["deltaSingleAction"]

    # The deltaSingleAction contains the inner action (add/remove/cdc)
    # Extract the action type and merge with outer metadata
    {action_type, action_data} =
      cond do
        Map.has_key?(single_action, "add") ->
          {"add", single_action["add"]}

        Map.has_key?(single_action, "remove") ->
          {"remove", single_action["remove"]}

        Map.has_key?(single_action, "cdc") ->
          {"cdf", single_action["cdc"]}

        true ->
          {line_type, single_action}
      end

    # Merge outer metadata (id, version, timestamp, expirationTimestamp) with inner action
    merged_action =
      action_data
      |> Map.put("id", outer_map["id"])
      |> Map.put("version", outer_map["version"])
      |> Map.put("timestamp", outer_map["timestamp"])
      |> Map.put("expirationTimestamp", outer_map["expirationTimestamp"])
      |> Map.put("deletionVectorFileId", outer_map["deletionVectorFileId"])
      # Use path from inner action as url for compatibility
      |> maybe_rename_path_to_url()

    %{action_type => merged_action}
  end

  # Helper to rename 'path' to 'url' for backwards compatibility
  defp maybe_rename_path_to_url(action_map) do
    if Map.has_key?(action_map, "path") and not Map.has_key?(action_map, "url") do
      action_map
      |> Map.put("url", action_map["path"])
      |> Map.delete("path")
    else
      action_map
    end
  end
end
