# DeltaShare

[![Hex.pm](https://img.shields.io/hexpm/v/delta_share.svg)](https://hex.pm/packages/delta_share)
[![Documentation](https://img.shields.io/badge/docs-hexpm-blue.svg)](https://hexdocs.pm/delta_share)

Elixir client for the [Delta Sharing](https://delta.io/sharing/) protocol - an open protocol for secure real-time exchange of large datasets.

## Features

- ✅ **Full Protocol Compliance** - 100% compliant with [Delta Sharing Protocol v1](https://github.com/delta-io/delta-sharing/blob/main/PROTOCOL.md) specification
- ✅ **Dual Format Support** - Both Parquet format (legacy) and Delta format (modern) responses
- ✅ **All 9 REST Endpoints** - Complete API coverage for shares, schemas, tables, queries, and CDF
- ✅ **Bearer Token Authentication** - RFC 6750 compliant with profile-based credentials
- ✅ **Time Travel** - Query tables at specific versions or timestamps for point-in-time recovery
- ✅ **Change Data Feed (CDF)** - Track and process incremental changes between versions
- ✅ **Predicate Pushdown** - Server-side filtering with SQL hints and JSON predicates
- ✅ **Advanced Reader Features** - Deletion vectors, column mapping, and schema evolution
- ✅ **EndStreamAction** - Pagination, error handling, and URL expiration metadata
- ✅ **Refresh Tokens** - Refresh expired pre-signed URLs with the same snapshot data
- ✅ **Production Tested** - Verified against Databricks Delta Sharing

## Installation

Add `delta_share` to your list of dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:delta_share, "~> 0.1.0"}
  ]
end
```

## Quick Start

### 1. Load Profile and Create Client

```elixir
# Load Delta Sharing profile from file
profile = DeltaShare.Profile.from_file!("config/profile.share")

# Create client
client = DeltaShare.Client.new(profile)
```

### 2. Discover Available Data

```elixir
# List all shares
{:ok, {shares, _next_token}} = DeltaShare.list_shares(client)

# List schemas in a share
{:ok, {schemas, _}} = DeltaShare.list_schemas(client, "my_share")

# List tables in a schema
{:ok, {tables, _}} = DeltaShare.list_tables(client, "my_share", "default")

# Or list all tables across all schemas
{:ok, {all_tables, _}} = DeltaShare.list_all_tables(client, "my_share")
```

### 3. Query Table Data

```elixir
# Get table snapshot with files
{:ok, snapshot} = DeltaShare.get_table_snapshot(client, "my_share", "default", "events")

# Access metadata
snapshot.protocol.min_reader_version  # => 1
snapshot.metadata.schema_string       # => "{\"type\":\"struct\",\"fields\":[...]}"
snapshot.version                      # => 42

# Get file URLs for downloading Parquet files
urls = Enum.map(snapshot.files, & &1.url)

# Or just get the files directly
{:ok, files} = DeltaShare.list_files(client, "my_share", "default", "events")
```

## Advanced Usage

### Time Travel Queries

Query historical versions of tables for auditing, debugging, or reproducing past results:

```elixir
# Get current table version
{:ok, current_version} = DeltaShare.get_table_version(client, "share", "schema", "table")
# => {:ok, 21973}

# Query table at a specific version (e.g., yesterday's snapshot)
{:ok, snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
  version: 21972
)

IO.puts("Files at version #{snapshot.version}: #{length(snapshot.files)}")
# => Files at version 21972: 6

# Query at specific timestamp for point-in-time recovery
{:ok, snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
  timestamp: "2024-01-01T00:00:00Z"
)

# Find the earliest version at or after a timestamp
{:ok, version} = DeltaShare.get_table_version(client, "share", "schema", "table",
  starting_timestamp: "2024-01-01T00:00:00Z"
)

# Compare current vs historical data
{:ok, old_snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
  version: current_version - 100
)
{:ok, new_snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table")

old_count = length(old_snapshot.files)
new_count = length(new_snapshot.files)
IO.puts("Files added in last 100 versions: #{new_count - old_count}")
```

### Filtering with Predicates

Use SQL predicates or JSON predicates for efficient server-side filtering:

```elixir
# SQL predicate hints
{:ok, snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
  predicate_hints: ["date >= '2024-01-01'", "region = 'US'"],
  limit_hint: 1000
)

# JSON predicates (passed as JSON string)
json_predicate = Jason.encode!(%{
  "op" => "and",
  "children" => [
    %{"op" => "equal", "children" => [%{"columnName" => "region"}, %{"value" => "US"}]}
  ]
})

{:ok, snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
  json_predicate_hints: json_predicate
)
```

### Change Data Feed (CDF)

Track changes to tables over time:

```elixir
# Get changes from version 10 to 20
{:ok, cdf} = DeltaShare.get_table_changes(client, "share", "schema", "table",
  starting_version: 10,
  ending_version: 20
)

# Get changes using timestamps
{:ok, cdf} = DeltaShare.get_table_changes(client, "share", "schema", "table",
  starting_timestamp: "2024-01-01T00:00:00Z",
  ending_timestamp: "2024-01-31T23:59:59Z"
)

# Process change actions
Enum.each(cdf.actions, fn action ->
  case action.type do
    :add -> IO.puts("File added: #{action.url}")
    :remove -> IO.puts("File removed: #{action.url}")
    :cdf -> IO.puts("CDF file: #{action.url}")
  end
end)
```

### Delta Format and Advanced Reader Features

The library supports both **Parquet format** (legacy) and **Delta format** (modern) responses:

#### Parquet Format (Default)

Standard format for basic tables. Works with all Delta Sharing servers.

```elixir
# Default client uses Parquet format
client = DeltaShare.Client.new(profile)

{:ok, snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table")
# Returns standard parquet files
```

#### Delta Format with Advanced Features

Required for tables with:

- **Deletion Vectors** - Row-level deletes without rewriting files
- **Column Mapping** - Schema evolution support
- **Other advanced reader features** (minReaderVersion > 1)

```elixir
# Create client with Delta format and reader features
advanced_client = DeltaShare.Client.new(profile,
  capabilities: [
    response_format: :delta,                    # Use Delta format
    reader_features: ["deletionVectors"],       # Support deletion vectors
    include_end_stream_action: true             # Get EndStreamAction metadata
  ]
)

{:ok, snapshot} = DeltaShare.get_table_snapshot(advanced_client, "share", "schema", "table",
  limit_hint: 10
)

# Delta format includes EndStreamAction with extra metadata
if snapshot.end_stream_action do
  IO.puts("Min URL expiration: #{snapshot.end_stream_action.min_url_expiration_timestamp}")
  # => Min URL expiration: 1763497736000 (Unix timestamp in milliseconds)

  IO.puts("Has refresh token: #{!is_nil(snapshot.end_stream_action.refresh_token)}")
  # => Has refresh token: true
end
```

#### Handling Pre-signed URL Expiration

Use refresh tokens to get the same snapshot with fresh URLs when the original URLs expire:

```elixir
# Request refresh token when querying
{:ok, snapshot} = DeltaShare.get_table_snapshot(advanced_client, "share", "schema", "table",
  include_refresh_token: true
)

if snapshot.end_stream_action do
  # Get URL expiration timestamp (Unix milliseconds)
  min_expiration = snapshot.end_stream_action.min_url_expiration_timestamp
  expiration_time = DateTime.from_unix!(min_expiration, :millisecond)
  IO.puts("URLs expire at: #{expiration_time}")

  # Save refresh token for later use
  refresh_token = snapshot.end_stream_action.refresh_token
end

# Download files before URLs expire
Enum.each(snapshot.files, fn file ->
  download_parquet_file(file.url, file.id)
end)

# Later, if URLs have expired, use refresh token to get fresh URLs
# This returns the SAME snapshot (same version, same files) but with fresh pre-signed URLs
{:ok, refreshed_snapshot} = DeltaShare.get_table_snapshot(advanced_client, "share", "schema", "table",
  refresh_token: refresh_token
)

# Same data, fresh URLs
assert refreshed_snapshot.version == snapshot.version
IO.puts("Fresh URLs expire at: #{refreshed_snapshot.end_stream_action.min_url_expiration_timestamp}")
```

**Tip**: Check expiration before using URLs to decide if refresh is needed:

```elixir
def maybe_refresh_snapshot(client, share, schema, table, snapshot) do
  if snapshot.end_stream_action do
    expiry = DateTime.from_unix!(
      snapshot.end_stream_action.min_url_expiration_timestamp,
      :millisecond
    )

    if DateTime.compare(DateTime.utc_now(), expiry) == :gt do
      # URLs expired - refresh to get fresh ones
      IO.puts("URLs expired, refreshing...")
      {:ok, refreshed} = DeltaShare.get_table_snapshot(client, share, schema, table,
        refresh_token: snapshot.end_stream_action.refresh_token
      )
      {:ok, refreshed}
    else
      # URLs still valid
      {:ok, snapshot}
    end
  else
    {:ok, snapshot}
  end
end
```

#### EndStreamAction Error Handling

Always check for server-side errors in EndStreamAction:

```elixir
{:ok, snapshot} = DeltaShare.get_table_snapshot(advanced_client, "share", "schema", "table")

# Automatically validates and raises if server returned an error
# No additional error checking needed - library handles it

# For manual checking:
if snapshot.end_stream_action do
  case snapshot.end_stream_action.status do
    "error" ->
      IO.puts("Server error: #{snapshot.end_stream_action.error_message}")
    _ ->
      IO.puts("Query successful")
  end
end
```

#### Pagination with EndStreamAction

Handle large result sets with pagination:

```elixir
# Initial query
{:ok, page1} = DeltaShare.get_table_snapshot(advanced_client, "share", "schema", "table",
  limit_hint: 1000
)

IO.puts("Page 1: #{length(page1.files)} files")

# Check for next page
if page1.end_stream_action && page1.end_stream_action.next_page_token do
  # Fetch next page using token
  {:ok, page2} = DeltaShare.get_table_snapshot(advanced_client, "share", "schema", "table",
    page_token: page1.end_stream_action.next_page_token
  )

  IO.puts("Page 2: #{length(page2.files)} files")
end
```

### Error Handling

All functions return `{:ok, result}` or `{:error, %DeltaShare.Error{}}`:

```elixir
case DeltaShare.get_table_snapshot(client, "share", "schema", "table") do
  {:ok, snapshot} ->
    IO.puts("Got #{length(snapshot.files)} files")

  {:error, %DeltaShare.Error{status: 404}} ->
    IO.puts("Table not found")

  {:error, %DeltaShare.Error{status: 401}} ->
    IO.puts("Authentication failed")

  {:error, error} ->
    IO.puts("Error: #{error.message}")
end

# Or use bang (!) variants that raise on error
snapshot = DeltaShare.get_table_snapshot!(client, "share", "schema", "table")
```

## Complete Example: Data Pipeline

Here's a complete example showing a typical data pipeline workflow:

```elixir
defmodule MyApp.DataPipeline do
  @moduledoc """
  Example data pipeline using DeltaShare to fetch and process data.
  """

  def run do
    # 1. Load profile and create client
    profile = DeltaShare.Profile.from_file!("config/production.share")

    # 2. Create client with Delta format for advanced features
    client = DeltaShare.Client.new(profile,
      capabilities: [
        response_format: :delta,
        reader_features: ["deletionVectors"],
        include_end_stream_action: true
      ]
    )

    # 3. Discover available data
    {:ok, {shares, _}} = DeltaShare.list_shares(client)
    IO.puts("Found #{length(shares)} shares")

    share_name = "production_data"
    schema_name = "analytics"
    table_name = "user_events"

    # 4. Get current version for tracking
    {:ok, current_version} = DeltaShare.get_table_version(
      client, share_name, schema_name, table_name
    )
    IO.puts("Current version: #{current_version}")

    # 5. Query with filters and limits
    {:ok, snapshot} = DeltaShare.get_table_snapshot(
      client, share_name, schema_name, table_name,
      predicate_hints: ["date >= '2024-01-01'", "country = 'US'"],
      limit_hint: 10_000
    )

    IO.puts("Retrieved #{length(snapshot.files)} files")
    IO.puts("Version: #{snapshot.version}")

    # 6. Process files
    total_records = process_files(snapshot.files)
    IO.puts("Processed #{total_records} records")

    # 7. Track changes since last run (if we have a previous version)
    if last_processed_version = get_last_processed_version() do
      {:ok, cdf} = DeltaShare.get_table_changes(
        client, share_name, schema_name, table_name,
        starting_version: last_processed_version,
        ending_version: current_version
      )

      IO.puts("Changes since version #{last_processed_version}:")
      IO.puts("  Added files: #{count_actions(cdf.actions, :add)}")
      IO.puts("  Removed files: #{count_actions(cdf.actions, :remove)}")
      IO.puts("  CDF files: #{count_actions(cdf.actions, :cdf)}")

      process_changes(cdf.actions)
    end

    # 8. Save checkpoint
    save_last_processed_version(current_version)

    :ok
  end

  defp process_files(files) do
    files
    |> Enum.map(fn file ->
      # Download and process each parquet file
      case download_and_parse_parquet(file.url) do
        {:ok, df} ->
          records = file.stats["numRecords"] || 0
          IO.puts("  Processed #{file.id}: #{records} records")
          records

        {:error, error} ->
          IO.puts("  Error processing #{file.id}: #{inspect(error)}")
          0
      end
    end)
    |> Enum.sum()
  end

  defp process_changes(actions) do
    Enum.each(actions, fn action ->
      case action.type do
        :add -> handle_added_file(action)
        :remove -> handle_removed_file(action)
        :cdf -> handle_cdf_file(action)
      end
    end)
  end

  defp count_actions(actions, type) do
    Enum.count(actions, fn action -> action.type == type end)
  end

  # Implement these based on your storage backend
  defp get_last_processed_version, do: nil
  defp save_last_processed_version(_version), do: :ok
  defp download_and_parse_parquet(_url), do: {:ok, nil}
  defp handle_added_file(_action), do: :ok
  defp handle_removed_file(_action), do: :ok
  defp handle_cdf_file(_action), do: :ok
end
```

## Profile File Format

Delta Sharing uses profile files for authentication. Create a `.share` file:

```json
{
  "shareCredentialsVersion": 1,
  "endpoint": "https://sharing.example.com/delta-sharing",
  "bearerToken": "your-token-here",
  "expirationTime": "2025-12-31T23:59:59Z"
}
```

Load the profile:

```elixir
# Load from file
{:ok, profile} = DeltaShare.Profile.from_file("config/profile.share")

# Or use bang variant
profile = DeltaShare.Profile.from_file!("config/profile.share")

# Check if expired
if DeltaShare.Profile.expired?(profile) do
  IO.puts("Token has expired!")
end
```

## API Reference

### Listing Resources

- `list_shares/2` - List all available shares
- `get_share/2` - Get details for a specific share
- `list_schemas/3` - List schemas in a share
- `list_tables/4` - List tables in a schema
- `list_all_tables/3` - List all tables in a share

### Querying Tables

- `get_table_snapshot/5` - Get complete table snapshot
- `list_files/5` - Get just the file list
- `get_table_metadata/4` - Get table metadata only
- `get_table_version/4` - Get current table version
- `get_table_changes/5` - Get change data feed

All functions have bang (`!`) variants that raise on error.

## Testing

```bash
# Run all tests
mix test

# Run specific test file
mix test test/delta_share_test.exs

# Run with coverage
mix test --cover
```

## Protocol Compliance

This library is **100% compliant** with the [Delta Sharing Protocol v1 specification](https://github.com/delta-io/delta-sharing/blob/main/PROTOCOL.md) for both Parquet and Delta format responses.

### Fully Implemented

- ✅ **All 9 REST API endpoints** (list shares, schemas, tables, query, CDF, etc.)
- ✅ **Bearer token authentication** (RFC 6750)
- ✅ **Pagination** with maxResults and pageToken
- ✅ **Time travel queries** (version and timestamp)
- ✅ **Predicate pushdown** (SQL hints and JSON predicates)
- ✅ **Change Data Feed (CDF)** with version/timestamp ranges
- ✅ **EndStreamAction** with error handling and pagination
- ✅ **Delta-Sharing-Capabilities** header
- ✅ **NDJSON response parsing** (protocol, metadata, file, add, remove, cdf, endStreamAction)
- ✅ **URL encoding** for share/schema/table names
- ✅ **Profile expiration** checking
- ✅ **Content-Type validation** (optional strict mode)
- ✅ **Refresh tokens** (server implementation feature)

### Testing

- ✅ Comprehensive unit tests covering Parquet and Delta response formats
- ✅ Edge case handling (missing fields, malformed data, unknown line types)
- ✅ Error response validation for all HTTP status codes
- ✅ Protocol compliance validated against specification

## Known Limitations

### Memory Usage with Large Datasets

The current implementation buffers entire NDJSON responses in memory before parsing. For tables with a large number of files (tens of thousands or more), this can result in significant memory consumption:

- **Table snapshots**: Each file entry in the response is buffered before parsing
- **Change Data Feed**: All CDF actions are buffered before processing
- **Peak memory**: ~3x the response size (raw bytes + split lines + parsed objects)

**Workaround**: Use pagination with `max_results` to retrieve data in smaller chunks:

```elixir
{:ok, snapshot} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
  max_results: 1000
)

# Process first batch
process_files(snapshot.files)

# Get next page if available
if snapshot.end_stream_action && snapshot.end_stream_action.next_page_token do
  {:ok, next_page} = DeltaShare.get_table_snapshot(client, "share", "schema", "table",
    page_token: snapshot.end_stream_action.next_page_token
  )
end
```

**Future Enhancement**: A streaming implementation is planned that will process NDJSON responses line-by-line with constant memory usage. See `streaming.md` for details.

## Contributing

Contributions are welcome! Please feel free to submit a PR.

## License

Copyright (c) 2025

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

## Resources

- [Delta Sharing Protocol Specification](https://github.com/delta-io/delta-sharing/blob/main/PROTOCOL.md)
- [Delta Sharing Website](https://delta.io/sharing/)
- [Delta Lake](https://delta.io/)

## Acknowledgements

Built using:

- [Req](https://github.com/wojtekmach/req) - HTTP client
- [Jason](https://github.com/michalmuskala/jason) - JSON parser
