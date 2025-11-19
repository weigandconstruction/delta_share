defmodule DeltaShare do
  @moduledoc """
  Elixir client for the Delta Sharing protocol.

  Delta Sharing is an open protocol for secure real-time exchange of large datasets.
  This library provides a fully compliant implementation of the Delta Sharing Protocol v1
  for both Parquet and Delta response formats.

  ## Features

  - **Full Protocol Support** - All 9 REST endpoints implemented
  - **Bearer Token Authentication** - Secure access with profile-based credentials
  - **Table Snapshots** - Query Delta Lake tables with filtering and time travel
  - **Change Data Feed (CDF)** - Track table changes over time
  - **Predicate Pushdown** - Efficient filtering with SQL and JSON predicates
  - **Advanced Capabilities** - Support for reader features and EndStreamAction
  - **Parquet & Delta Formats** - Supports both legacy Parquet responses and the Delta format required for advanced reader features

  ## Quick Start

      # Load profile and create client
      profile = DeltaShare.Profile.from_file!("my.share")
      client = DeltaShare.Client.new(profile)

      # List available shares
      {:ok, {shares, _next}} = DeltaShare.list_shares(client)

      # List schemas in a share
      {:ok, {schemas, _next}} = DeltaShare.list_schemas(client, "my_share")

      # List tables in a schema
      {:ok, {tables, _next}} = DeltaShare.list_tables(client, "my_share", "my_schema")

      # Get Parquet files for a table
      {:ok, files} = DeltaShare.list_files(client, "my_share", "my_schema", "my_table")
      urls = Enum.map(files, & &1.url)

  ## Advanced Features

  ### Time Travel

      # Query at specific version
      {:ok, snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
        version: 10
      )

      # Query at timestamp
      {:ok, snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
        timestamp: "2024-01-01T00:00:00Z"
      )

  ### Filtering

      # Use SQL predicates for filtering
      {:ok, snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
        predicate_hints: ["date >= '2024-01-01'", "region = 'US'"],
        limit_hint: 1000
      )

  ### Change Data Feed

      # Track changes between versions
      {:ok, cdf} = DeltaShare.get_table_changes(client, "share", "schema", "table",
        starting_version: 10,
        ending_version: 20
      )

      # Process change actions
      Enum.each(cdf.actions, fn action ->
        case action.type do
          :add -> IO.puts("Added: \#{action.url}")
          :remove -> IO.puts("Removed: \#{action.url}")
          :cdf -> IO.puts("Changed: \#{action.url}")
        end
      end)

  ### Advanced Capabilities

      # Create client with reader features and EndStreamAction support
      client = DeltaShare.Client.new(profile,
        capabilities: [
          response_format: :delta,
          reader_features: ["deletionVectors", "columnMapping"],
          include_end_stream_action: true
        ]
      )

      # Server implementation feature: Request refresh tokens for URL refresh
      {:ok, snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
        include_refresh_token: true
      )
      # snapshot.end_stream_action.refresh_token contains token for re-fetching with fresh URLs

  ## Error Handling

  All functions return `{:ok, result}` or `{:error, %DeltaShare.Error{}}`:

      case DeltaShare.get_table_snapshot(client, "share", "schema", "table") do
        {:ok, snapshot} -> process_snapshot(snapshot)
        {:error, %DeltaShare.Error{status: 404}} -> handle_not_found()
        {:error, error} -> handle_error(error)
      end

  Bang (`!`) variants are available that raise on error:

      snapshot = DeltaShare.get_table_snapshot!(client, "share", "schema", "table")
  """

  alias DeltaShare.{Client, Error, Query}
  alias DeltaShare.Types.{Share, Schema, Table, TableSnapshot, ChangeDataFeed}

  @type pagination_opts :: [
          {:max_results, pos_integer()}
          | {:page_token, String.t()}
        ]

  # ============================================================================
  # List Shares
  # ============================================================================

  @doc """
  Lists all shares available to the authenticated user.

  Returns `{:ok, {shares, next_page_token}}` or `{:error, error}`.

  ## Options

  - `:max_results` - Maximum number of results to return
  - `:page_token` - Token for pagination

  ## Examples

      {:ok, {shares, nil}} = DeltaShare.list_shares(client)
      {:ok, {shares, next_token}} = DeltaShare.list_shares(client, max_results: 10)
  """
  @spec list_shares(Client.t(), pagination_opts()) ::
          {:ok, {[Share.t()], String.t() | nil}} | {:error, Error.t()}
  def list_shares(%Client{} = client, opts \\ []) do
    params = build_pagination_params(opts)

    case Client.get_json(client, "/shares", params) do
      {:ok, body} ->
        # Per protocol spec, the "items" field may be an empty array or missing
        # when no results are found. We handle both cases with Map.get/3 default.
        shares =
          body
          |> Map.get("items", [])
          |> Enum.map(&Share.from_map/1)

        next_token = body["nextPageToken"]
        {:ok, {shares, next_token}}

      {:error, _} = error ->
        error
    end
  end

  @doc """
  Lists all shares. Raises on error.
  """
  @spec list_shares!(Client.t(), pagination_opts()) :: {[Share.t()], String.t() | nil}
  def list_shares!(client, opts \\ []) do
    case list_shares(client, opts) do
      {:ok, result} -> result
      {:error, error} -> raise error
    end
  end

  # ============================================================================
  # Get Share
  # ============================================================================

  @doc """
  Gets details for a single share.

  Returns `{:ok, share}` or `{:error, error}`.

  ## Examples

      {:ok, share} = DeltaShare.get_share(client, "my_share")
  """
  @spec get_share(Client.t(), String.t()) :: {:ok, Share.t()} | {:error, Error.t()}
  def get_share(%Client{} = client, share) do
    path = "/shares/#{URI.encode(share)}"

    case Client.get_json(client, path, []) do
      {:ok, body} ->
        share_struct = Share.from_map(body["share"] || body)
        {:ok, share_struct}

      {:error, _} = error ->
        error
    end
  end

  @doc """
  Gets details for a single share. Raises on error.
  """
  @spec get_share!(Client.t(), String.t()) :: Share.t()
  def get_share!(client, share) do
    case get_share(client, share) do
      {:ok, result} -> result
      {:error, error} -> raise error
    end
  end

  # ============================================================================
  # List Schemas
  # ============================================================================

  @doc """
  Lists all schemas in a share.

  Returns `{:ok, {schemas, next_page_token}}` or `{:error, error}`.

  ## Options

  - `:max_results` - Maximum number of results to return
  - `:page_token` - Token for pagination

  ## Examples

      {:ok, {schemas, nil}} = DeltaShare.list_schemas(client, "my_share")
  """
  @spec list_schemas(Client.t(), String.t(), pagination_opts()) ::
          {:ok, {[Schema.t()], String.t() | nil}} | {:error, Error.t()}
  def list_schemas(%Client{} = client, share, opts \\ []) do
    params = build_pagination_params(opts)
    path = "/shares/#{URI.encode(share)}/schemas"

    case Client.get_json(client, path, params) do
      {:ok, body} ->
        # Per protocol spec, the "items" field may be an empty array or missing
        # when no results are found. We handle both cases with Map.get/3 default.
        schemas =
          body
          |> Map.get("items", [])
          |> Enum.map(&Schema.from_map(&1, share))

        next_token = body["nextPageToken"]
        {:ok, {schemas, next_token}}

      {:error, _} = error ->
        error
    end
  end

  @doc """
  Lists all schemas in a share. Raises on error.
  """
  @spec list_schemas!(Client.t(), String.t(), pagination_opts()) ::
          {[Schema.t()], String.t() | nil}
  def list_schemas!(client, share, opts \\ []) do
    case list_schemas(client, share, opts) do
      {:ok, result} -> result
      {:error, error} -> raise error
    end
  end

  # ============================================================================
  # List Tables
  # ============================================================================

  @doc """
  Lists all tables in a schema.

  Returns `{:ok, {tables, next_page_token}}` or `{:error, error}`.

  ## Options

  - `:max_results` - Maximum number of results to return
  - `:page_token` - Token for pagination

  ## Examples

      {:ok, {tables, nil}} = DeltaShare.list_tables(client, "my_share", "my_schema")
  """
  @spec list_tables(Client.t(), String.t(), String.t(), pagination_opts()) ::
          {:ok, {[Table.t()], String.t() | nil}} | {:error, Error.t()}
  def list_tables(%Client{} = client, share, schema, opts \\ []) do
    params = build_pagination_params(opts)
    path = "/shares/#{URI.encode(share)}/schemas/#{URI.encode(schema)}/tables"

    case Client.get_json(client, path, params) do
      {:ok, body} ->
        # Per protocol spec, the "items" field may be an empty array or missing
        # when no results are found. We handle both cases with Map.get/3 default.
        tables =
          body
          |> Map.get("items", [])
          |> Enum.map(&Table.from_map/1)

        next_token = body["nextPageToken"]
        {:ok, {tables, next_token}}

      {:error, _} = error ->
        error
    end
  end

  @doc """
  Lists all tables in a schema. Raises on error.
  """
  @spec list_tables!(Client.t(), String.t(), String.t(), pagination_opts()) ::
          {[Table.t()], String.t() | nil}
  def list_tables!(client, share, schema, opts \\ []) do
    case list_tables(client, share, schema, opts) do
      {:ok, result} -> result
      {:error, error} -> raise error
    end
  end

  # ============================================================================
  # List All Tables (in a share)
  # ============================================================================

  @doc """
  Lists all tables across all schemas in a share.

  Returns `{:ok, {tables, next_page_token}}` or `{:error, error}`.

  ## Options

  - `:max_results` - Maximum number of results to return
  - `:page_token` - Token for pagination

  ## Examples

      {:ok, {tables, nil}} = DeltaShare.list_all_tables(client, "my_share")
  """
  @spec list_all_tables(Client.t(), String.t(), pagination_opts()) ::
          {:ok, {[Table.t()], String.t() | nil}} | {:error, Error.t()}
  def list_all_tables(%Client{} = client, share, opts \\ []) do
    params = build_pagination_params(opts)
    path = "/shares/#{URI.encode(share)}/all-tables"

    case Client.get_json(client, path, params) do
      {:ok, body} ->
        # Per protocol spec, the "items" field may be an empty array or missing
        # when no results are found. We handle both cases with Map.get/3 default.
        tables =
          body
          |> Map.get("items", [])
          |> Enum.map(&Table.from_map/1)

        next_token = body["nextPageToken"]
        {:ok, {tables, next_token}}

      {:error, _} = error ->
        error
    end
  end

  @doc """
  Lists all tables in a share. Raises on error.
  """
  @spec list_all_tables!(Client.t(), String.t(), pagination_opts()) ::
          {[Table.t()], String.t() | nil}
  def list_all_tables!(client, share, opts \\ []) do
    case list_all_tables(client, share, opts) do
      {:ok, result} -> result
      {:error, error} -> raise error
    end
  end

  # ============================================================================
  # Get Table Snapshot (Query)
  # ============================================================================

  @doc """
  Gets a complete table snapshot including protocol, metadata, and files.

  Uses the `/query` endpoint which returns NDJSON.

  ## Options

  - `:predicate_hints` - List of SQL predicate hints for filtering
  - `:json_predicate_hints` - JSON-encoded predicate hints string
  - `:limit_hint` - Hint for maximum number of rows to read
  - `:version` - Specific table version to query (time travel)
  - `:timestamp` - ISO 8601 timestamp for time travel query
  - `:include_refresh_token` - Request refresh token in EndStreamAction
  - `:refresh_token` - Token from `EndStreamAction.refresh_token` to refresh snapshot with fresh URLs
  - `:page_token` - Token from `EndStreamAction.next_page_token` to fetch next page

  ## Examples

      # Basic query
      {:ok, snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table")
      snapshot.files |> Enum.map(& &1.url)

      # With filtering and limit
      {:ok, snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
        predicate_hints: ["date >= '2024-01-01'"],
        limit_hint: 1000
      )

      # Time travel to specific version
      {:ok, snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
        version: 10
      )

      # Request refresh tokens for URL expiration handling
      {:ok, snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
        include_refresh_token: true
      )

      # Later, refresh snapshot with fresh pre-signed URLs using refresh token
      refresh_token = snapshot.end_stream_action.refresh_token
      {:ok, refreshed} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
        refresh_token: refresh_token
      )

      # Pagination - fetch next page using token from EndStreamAction
      {:ok, page1} = DeltaShare.get_table_snapshot(client, "share", "schema", "table")

      if page1.end_stream_action && page1.end_stream_action.next_page_token do
        {:ok, page2} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
          page_token: page1.end_stream_action.next_page_token
        )
      end
  """
  @spec get_table_snapshot(Client.t(), String.t(), String.t(), String.t(), keyword()) ::
          {:ok, TableSnapshot.t()} | {:error, Error.t()}
  def get_table_snapshot(%Client{} = client, share, schema, table, opts \\ []) do
    path =
      "/shares/#{URI.encode(share)}/schemas/#{URI.encode(schema)}/tables/#{URI.encode(table)}/query"

    body = Query.build_query_body(opts)

    case Client.post_ndjson(client, path, body) do
      {:ok, lines, headers} ->
        snapshot = Query.parse_snapshot(lines)

        # Extract version from Delta-Table-Version header (takes precedence over payload)
        snapshot = extract_version_from_header(snapshot, headers)

        # Validate EndStreamAction contract (must exist when server promises it)
        validate_end_stream_action_contract(snapshot.end_stream_action, headers)

        # Check for errors in EndStreamAction
        DeltaShare.Types.EndStreamAction.check_for_error!(snapshot.end_stream_action)

        {:ok, snapshot}

      {:error, _} = error ->
        error
    end
  end

  @doc """
  Gets a complete table snapshot. Raises on error.
  """
  @spec get_table_snapshot!(Client.t(), String.t(), String.t(), String.t(), keyword()) ::
          TableSnapshot.t()
  def get_table_snapshot!(client, share, schema, table, opts \\ []) do
    case get_table_snapshot(client, share, schema, table, opts) do
      {:ok, result} -> result
      {:error, error} -> raise error
    end
  end

  @doc """
  Alias for `get_table_snapshot/5`.
  """
  @spec query_table(Client.t(), String.t(), String.t(), String.t(), keyword()) ::
          {:ok, TableSnapshot.t()} | {:error, Error.t()}
  defdelegate query_table(client, share, schema, table, opts \\ []),
    to: __MODULE__,
    as: :get_table_snapshot

  # ============================================================================
  # List Files (convenience wrapper)
  # ============================================================================

  @doc """
  Lists Parquet files for a table.

  This is a convenience wrapper around `get_table_snapshot/5` that returns
  only the file list.

  ## Options

  Same as `get_table_snapshot/5`.

  ## Examples

      {:ok, files} = DeltaShare.list_files(client, "share", "schema", "table")
      urls = Enum.map(files, & &1.url)
  """
  @spec list_files(Client.t(), String.t(), String.t(), String.t(), keyword()) ::
          {:ok, [DeltaShare.Types.File.t()]} | {:error, Error.t()}
  def list_files(%Client{} = client, share, schema, table, opts \\ []) do
    case get_table_snapshot(client, share, schema, table, opts) do
      {:ok, snapshot} ->
        {:ok, snapshot.files}

      {:error, _} = error ->
        error
    end
  end

  @doc """
  Lists Parquet files for a table. Raises on error.
  """
  @spec list_files!(Client.t(), String.t(), String.t(), String.t(), keyword()) ::
          [DeltaShare.Types.File.t()]
  def list_files!(client, share, schema, table, opts \\ []) do
    case list_files(client, share, schema, table, opts) do
      {:ok, result} -> result
      {:error, error} -> raise error
    end
  end

  # ============================================================================
  # Get Table Metadata
  # ============================================================================

  @doc """
  Gets table metadata directly (without file listings).

  Uses the `/metadata` endpoint which returns protocol and metadata only.

  ## Examples

      {:ok, snapshot} = DeltaShare.get_table_metadata(client, "share", "schema", "table")
      snapshot.metadata.schema_string
  """
  @spec get_table_metadata(Client.t(), String.t(), String.t(), String.t()) ::
          {:ok, TableSnapshot.t()} | {:error, Error.t()}
  def get_table_metadata(%Client{} = client, share, schema, table) do
    path =
      "/shares/#{URI.encode(share)}/schemas/#{URI.encode(schema)}/tables/#{URI.encode(table)}/metadata"

    case Client.get_ndjson(client, path, []) do
      {:ok, lines, headers} ->
        snapshot = Query.parse_snapshot(lines)

        # Extract version from Delta-Table-Version header
        snapshot = extract_version_from_header(snapshot, headers)

        # Validate EndStreamAction contract
        validate_end_stream_action_contract(snapshot.end_stream_action, headers)

        # Check for errors in EndStreamAction
        DeltaShare.Types.EndStreamAction.check_for_error!(snapshot.end_stream_action)

        {:ok, snapshot}

      {:error, _} = error ->
        error
    end
  end

  @doc """
  Gets table metadata. Raises on error.
  """
  @spec get_table_metadata!(Client.t(), String.t(), String.t(), String.t()) :: TableSnapshot.t()
  def get_table_metadata!(client, share, schema, table) do
    case get_table_metadata(client, share, schema, table) do
      {:ok, result} -> result
      {:error, error} -> raise error
    end
  end

  # ============================================================================
  # Get Table Changes (CDF)
  # ============================================================================

  @doc """
  Gets change data feed for a table.

  Returns changes (add, remove, cdf actions) between versions.

  ## Options

  - `:starting_version` - Starting version (required unless starting_timestamp given)
  - `:starting_timestamp` - ISO 8601 timestamp alternative to starting_version
  - `:ending_version` - Ending version (optional)
  - `:ending_timestamp` - ISO 8601 timestamp alternative to ending_version
  - `:include_historical_metadata` - Include metadata changes (optional)
  - `:page_token` - Token from `EndStreamAction.next_page_token` to fetch next page

  ## Examples

      {:ok, cdf} = DeltaShare.get_table_changes(client, "share", "schema", "table",
        starting_version: 0)
      cdf.actions |> Enum.filter(& &1.type == :add)

      # Pagination - fetch next page using token from EndStreamAction
      if cdf.end_stream_action && cdf.end_stream_action.next_page_token do
        {:ok, next_page} = DeltaShare.get_table_changes(client, "share", "schema", "table",
          starting_version: 0,
          page_token: cdf.end_stream_action.next_page_token
        )
      end
  """
  @spec get_table_changes(Client.t(), String.t(), String.t(), String.t(), keyword()) ::
          {:ok, ChangeDataFeed.t()} | {:error, Error.t()}
  def get_table_changes(%Client{} = client, share, schema, table, opts \\ []) do
    path =
      "/shares/#{URI.encode(share)}/schemas/#{URI.encode(schema)}/tables/#{URI.encode(table)}/changes"

    params = Query.build_cdf_params(opts)

    case Client.get_ndjson(client, path, params) do
      {:ok, lines, headers} ->
        cdf = Query.parse_cdf(lines)

        # Extract version from Delta-Table-Version header
        cdf = extract_cdf_version_from_header(cdf, headers)

        # Validate EndStreamAction contract
        validate_end_stream_action_contract(cdf.end_stream_action, headers)

        # Check for errors in EndStreamAction
        DeltaShare.Types.EndStreamAction.check_for_error!(cdf.end_stream_action)

        {:ok, cdf}

      {:error, _} = error ->
        error
    end
  end

  @doc """
  Gets change data feed for a table. Raises on error.
  """
  @spec get_table_changes!(Client.t(), String.t(), String.t(), String.t(), keyword()) ::
          ChangeDataFeed.t()
  def get_table_changes!(client, share, schema, table, opts \\ []) do
    case get_table_changes(client, share, schema, table, opts) do
      {:ok, result} -> result
      {:error, error} -> raise error
    end
  end

  # ============================================================================
  # Get Table Version
  # ============================================================================

  @doc """
  Gets the current version of a table.

  Uses a HEAD request which is cheaper than a full query.

  ## Options

  - `:starting_timestamp` - ISO 8601 timestamp to find earliest version at/after

  ## Examples

      {:ok, version} = DeltaShare.get_table_version(client, "share", "schema", "table")
      {:ok, version} = DeltaShare.get_table_version(client, "share", "schema", "table",
        starting_timestamp: "2024-01-01T00:00:00Z")
  """
  @spec get_table_version(Client.t(), String.t(), String.t(), String.t(), keyword()) ::
          {:ok, non_neg_integer()} | {:error, Error.t()}
  def get_table_version(%Client{} = client, share, schema, table, opts \\ []) do
    path =
      "/shares/#{URI.encode(share)}/schemas/#{URI.encode(schema)}/tables/#{URI.encode(table)}/version"

    params =
      case opts[:starting_timestamp] do
        nil -> []
        ts -> [startingTimestamp: ts]
      end

    Client.head_table_version(client, path, params)
  end

  @doc """
  Gets the current version of a table. Raises on error.
  """
  @spec get_table_version!(Client.t(), String.t(), String.t(), String.t(), keyword()) ::
          non_neg_integer()
  def get_table_version!(client, share, schema, table, opts \\ []) do
    case get_table_version(client, share, schema, table, opts) do
      {:ok, result} -> result
      {:error, error} -> raise error
    end
  end

  # ============================================================================
  # Private Helpers
  # ============================================================================

  defp build_pagination_params(opts) do
    []
    |> maybe_add_param(:maxResults, opts[:max_results])
    |> maybe_add_param(:pageToken, opts[:page_token])
  end

  defp maybe_add_param(params, _key, nil), do: params
  defp maybe_add_param(params, key, value), do: [{key, value} | params]

  # Extract version from Delta-Table-Version header and update snapshot
  defp extract_version_from_header(%DeltaShare.Types.TableSnapshot{} = snapshot, headers) do
    case get_version_from_headers(headers) do
      nil ->
        # Fall back to version from metadata payload
        snapshot

      version ->
        # Header takes precedence
        %{snapshot | version: version}
    end
  end

  # Extract version from Delta-Table-Version header and update CDF
  defp extract_cdf_version_from_header(%DeltaShare.Types.ChangeDataFeed{} = cdf, headers) do
    case get_version_from_headers(headers) do
      nil ->
        # Fall back to version from metadata payload
        cdf

      version ->
        # Header takes precedence
        %{cdf | version: version}
    end
  end

  # Helper to extract version from headers map
  defp get_version_from_headers(headers) do
    case Map.get(headers, "delta-table-version") do
      nil ->
        nil

      [version_str | _] when is_binary(version_str) ->
        String.to_integer(version_str)

      version_str when is_binary(version_str) ->
        String.to_integer(version_str)

      _ ->
        nil
    end
  end

  # Validate EndStreamAction contract per PROTOCOL.md:2604-2605
  # When server echoes includeendstreamaction=true, client MUST validate action exists
  defp validate_end_stream_action_contract(end_stream_action, headers) do
    capabilities_str = get_server_capabilities(headers)
    validate_end_stream_action_with_capabilities(end_stream_action, capabilities_str)
  end

  # No capabilities negotiated, EndStreamAction is optional
  defp validate_end_stream_action_with_capabilities(_end_stream_action, nil), do: :ok

  # Validate based on server's capability promise
  defp validate_end_stream_action_with_capabilities(end_stream_action, capabilities_str) do
    if server_promised_end_stream_action?(capabilities_str) do
      ensure_end_stream_action_exists!(end_stream_action)
    else
      :ok
    end
  end

  # Check if server promised to include EndStreamAction
  defp server_promised_end_stream_action?(capabilities_str) do
    String.contains?(String.downcase(capabilities_str), "includeendstreamaction=true")
  end

  # Raise error if EndStreamAction is missing after being promised
  defp ensure_end_stream_action_exists!(nil) do
    raise DeltaShare.Error,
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

  defp ensure_end_stream_action_exists!(_), do: :ok

  # Helper to get server's capabilities response header
  defp get_server_capabilities(headers) do
    case Map.get(headers, "delta-sharing-capabilities") do
      nil -> nil
      [cap_str | _] when is_binary(cap_str) -> cap_str
      cap_str when is_binary(cap_str) -> cap_str
      _ -> nil
    end
  end
end
