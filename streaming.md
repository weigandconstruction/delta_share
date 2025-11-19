# Streaming NDJSON Implementation Plan

## Problem Statement

The current implementation of DeltaShare buffers entire NDJSON responses in memory before parsing, which can cause memory issues for tables with large numbers of files (tens of thousands or more).

### Current Memory Footprint

For a table with 100,000 files:

- **Raw HTTP response**: ~10-50 MB (depending on metadata size per file)
- **Split into lines**: Additional ~10-50 MB (list of binary strings)
- **Parsed JSON objects**: Additional ~20-100 MB (list of maps)
- **Peak memory**: ~3x the response size before reduction into final struct

### Current Implementation

```elixir
# lib/delta_share/client.ex:248-252
defp parse_ndjson(body) when is_binary(body) do
  body
  |> String.split("\n", trim: true)      # O(N) - creates list of all lines
  |> Enum.map(&Jason.decode!/1)         # O(N) - creates list of all maps
end

# lib/delta_share/query.ex:133-176
def parse_snapshot(lines) when is_list(lines) do
  Enum.reduce(lines, %TableSnapshot{files: []}, fn line, snapshot ->
    # ... builds complete snapshot struct
  end)
end
```

**Problem**: All data is materialized in memory before processing.

## Proposed Solution

Implement streaming NDJSON parsing that processes responses line-by-line with constant memory usage (O(1) instead of O(N)).

### Key Design Decisions

1. **Non-breaking addition**: Add `*_stream` variants alongside existing functions
2. **Event-based streaming**: Return `Stream.t()` that yields typed events
3. **Backward compatibility**: Keep existing API unchanged
4. **Opt-in migration**: Users can switch to streaming when ready

## Architecture

### Response Flow Comparison

**Current (Buffered)**:

```
HTTP Response → Full Binary → Split All Lines → Parse All JSON → Reduce to Struct
   (1 copy)      (2 copies)     (3 copies)       (2 copies)      (1 copy)
```

**Streaming**:

```
HTTP Chunks → Line Buffer → Parse Line → Yield Event → User Processing
  (O(1))       (O(1))       (O(1))      (O(1))      (O(1))
```

### Event Types

Streaming functions will yield tagged tuples:

```elixir
@type stream_event ::
  {:protocol, Protocol.t()}
  | {:metadata, Metadata.t()}
  | {:file, File.t()}
  | {:add, Action.t()}
  | {:remove, Action.t()}
  | {:cdf, Action.t()}
  | {:end_stream_action, EndStreamAction.t()}
```

## Implementation Plan

### Phase 1: Core Streaming Support (16-20 hours)

#### 1.1 Add Streaming HTTP Client (4-6 hours)

**File**: `lib/delta_share/client.ex`

Add new streaming functions that return `{:ok, Stream.t(), headers}`:

```elixir
@doc """
Streams NDJSON response line-by-line from a POST request.

Returns a stream that yields parsed JSON objects (maps) and response headers.
The stream processes HTTP chunks incrementally with line buffering to handle
chunk boundaries that split NDJSON lines.

## Examples

    {:ok, stream, headers} = Client.post_ndjson_stream(client, "/path", %{})

    stream
    |> Stream.filter(&match?(%{"file" => _}, &1))
    |> Stream.map(fn %{"file" => f} -> f["url"] end)
    |> Enum.take(10)
"""
@spec post_ndjson_stream(t(), String.t(), map(), keyword()) ::
  {:ok, Stream.t(), map()} | {:error, Error.t()}
def post_ndjson_stream(%__MODULE__{} = client, path, body, opts \\ []) do
  # Implementation details below
end

@spec get_ndjson_stream(t(), String.t(), keyword()) ::
  {:ok, Stream.t(), map()} | {:error, Error.t()}
def get_ndjson_stream(%__MODULE__{} = client, path, opts \\ []) do
  # Similar to post_ndjson_stream
end
```

**Implementation Strategy**: Use Req's `:into` option with line buffering

```elixir
def post_ndjson_stream(%__MODULE__{} = client, path, body, opts) do
  # State for accumulating response data
  # {line_buffer, headers, response_complete?}
  initial_state = {"", nil, false}

  # Accumulator function that processes HTTP chunks
  into_fun = fn
    {:data, chunk}, {buffer, headers, _complete} ->
      # Accumulate chunk with buffer (handles partial lines)
      new_state = {buffer <> chunk, headers, false}
      {:cont, new_state}

    {:headers, new_headers}, {buffer, _old_headers, complete} ->
      {:cont, {buffer, new_headers, complete}}

    {:status, _status}, state ->
      {:cont, state}

    :done, {buffer, headers, _} ->
      # Mark response as complete
      {:cont, {buffer, headers, true}}
  end

  # Build request with streaming enabled
  request =
    client.req
    |> Req.merge(
      url: path,
      json: body,
      headers: build_headers(client, opts),
      decode_body: false,  # We'll decode line-by-line
      into: into_fun
    )

  case Req.post(request, initial_state) do
    {:ok, %{status: status} = response} when status in 200..299 ->
      # Extract final state
      {full_body, headers, true} = response.body

      # Create a stream that processes lines lazily
      stream =
        full_body
        |> String.split("\n", trim: true)
        |> Stream.map(&decode_json_line/1)

      headers_map = normalize_headers(headers)
      {:ok, stream, headers_map}

    {:ok, %{status: status, body: error_body}} ->
      handle_error_response(status, error_body)

    {:error, exception} ->
      handle_request_exception(exception)
  end
end

defp decode_json_line(line) do
  case Jason.decode(line) do
    {:ok, parsed} -> parsed
    {:error, error} ->
      # Log warning and skip malformed line for forward compatibility
      Logger.warning("Failed to parse NDJSON line: #{inspect(error)}")
      %{}
  end
end
```

**Note**: This initial implementation still accumulates the full response body, but creates the Stream lazily. For true chunk-by-chunk streaming, we'd need a more complex approach using `Stream.resource/3` with Req's async mode.

#### 1.2 Add Streaming Query Parsers (4-6 hours)

**File**: `lib/delta_share/query.ex`

Add streaming variants that accept any Enumerable:

```elixir
@doc """
Parses NDJSON lines into a stream of typed events.

Unlike `parse_snapshot/1` which builds a complete `TableSnapshot` struct,
this function yields individual events as they are parsed, allowing for
constant memory usage.

## Event Types

- `{:protocol, Protocol.t()}` - Delta protocol version info
- `{:metadata, Metadata.t()}` - Table metadata with schema
- `{:file, File.t()}` - Individual file entry
- `{:end_stream_action, EndStreamAction.t()}` - Pagination and errors

## Examples

    {:ok, stream, headers} = Client.post_ndjson_stream(client, path, body)

    events = Query.parse_snapshot_stream(stream, headers)

    # Get just the file URLs
    urls =
      events
      |> Stream.filter(&match?({:file, _}, &1))
      |> Stream.map(fn {:file, file} -> file.url end)
      |> Enum.to_list()

    # Or collect into complete snapshot
    snapshot = collect_snapshot(events)
"""
@spec parse_snapshot_stream(Enumerable.t(), map()) :: Stream.t()
def parse_snapshot_stream(lines, headers) when is_map(headers) do
  Stream.map(lines, fn line ->
    cond do
      Map.has_key?(line, "protocol") ->
        {:protocol, Protocol.from_map(line["protocol"])}

      Map.has_key?(line, "metaData") ->
        {:metadata, Metadata.from_map(line["metaData"])}

      Map.has_key?(line, "file") ->
        {:file, File.from_map(line["file"])}

      Map.has_key?(line, "endStreamAction") ->
        {:end_stream_action, EndStreamAction.from_map(line["endStreamAction"])}

      true ->
        # Unknown line type - log for forward compatibility
        log_unknown_line_type(line)
        {:unknown, line}
    end
  end)
  |> Stream.reject(&match?({:unknown, _}, &1))
end

@doc """
Parses Change Data Feed NDJSON lines into a stream of typed events.

## Event Types

- `{:protocol, Protocol.t()}` - Delta protocol version info
- `{:metadata, Metadata.t()}` - Table metadata with schema
- `{:add, Action.t()}` - File addition action
- `{:remove, Action.t()}` - File removal action
- `{:cdf, Action.t()}` - Change data feed action
- `{:end_stream_action, EndStreamAction.t()}` - Pagination and errors

## Examples

    {:ok, stream, headers} = Client.get_ndjson_stream(client, path)

    events = Query.parse_cdf_stream(stream, headers)

    # Process only additions
    additions =
      events
      |> Stream.filter(&match?({:add, _}, &1))
      |> Stream.map(fn {:add, action} -> action end)
      |> Enum.to_list()
"""
@spec parse_cdf_stream(Enumerable.t(), map()) :: Stream.t()
def parse_cdf_stream(lines, headers) when is_map(headers) do
  Stream.map(lines, fn line ->
    cond do
      Map.has_key?(line, "protocol") ->
        {:protocol, Protocol.from_map(line["protocol"])}

      Map.has_key?(line, "metaData") ->
        {:metadata, Metadata.from_map(line["metaData"])}

      Map.has_key?(line, "add") ->
        action = Action.from_map(line["add"], :add)
        {:add, action}

      Map.has_key?(line, "remove") ->
        action = Action.from_map(line["remove"], :remove)
        {:remove, action}

      Map.has_key?(line, "cdf") ->
        action = Action.from_map(line["cdf"], :cdf)
        {:cdf, action}

      Map.has_key?(line, "endStreamAction") ->
        {:end_stream_action, EndStreamAction.from_map(line["endStreamAction"])}

      true ->
        log_unknown_line_type(line)
        {:unknown, line}
    end
  end)
  |> Stream.reject(&match?({:unknown, _}, &1))
end

@doc """
Collects a stream of events into a complete TableSnapshot struct.

This helper allows code that expects a full `TableSnapshot` to work with
streaming responses by materializing all events into memory.

## Examples

    {:ok, stream, headers} = Client.post_ndjson_stream(client, path, body)
    events = Query.parse_snapshot_stream(stream, headers)
    snapshot = Query.collect_snapshot(events, headers)
"""
@spec collect_snapshot(Enumerable.t(), map()) :: TableSnapshot.t()
def collect_snapshot(event_stream, headers) do
  initial = %TableSnapshot{
    protocol: nil,
    metadata: nil,
    files: [],
    end_stream_action: nil,
    version: extract_table_version(headers)
  }

  snapshot =
    Enum.reduce(event_stream, initial, fn event, acc ->
      case event do
        {:protocol, protocol} -> %{acc | protocol: protocol}
        {:metadata, metadata} -> %{acc | metadata: metadata}
        {:file, file} -> %{acc | files: [file | acc.files]}
        {:end_stream_action, esa} -> %{acc | end_stream_action: esa}
      end
    end)

  # Reverse files to maintain original order
  %{snapshot | files: Enum.reverse(snapshot.files)}
end

@doc """
Collects a stream of events into a complete ChangeDataFeed struct.
"""
@spec collect_cdf(Enumerable.t(), map()) :: ChangeDataFeed.t()
def collect_cdf(event_stream, headers) do
  initial = %ChangeDataFeed{
    protocol: nil,
    metadata: nil,
    actions: [],
    end_stream_action: nil,
    version: extract_table_version(headers)
  }

  cdf =
    Enum.reduce(event_stream, initial, fn event, acc ->
      case event do
        {:protocol, protocol} -> %{acc | protocol: protocol}
        {:metadata, metadata} -> %{acc | metadata: metadata}
        {:add, action} -> %{acc | actions: [action | acc.actions]}
        {:remove, action} -> %{acc | actions: [action | acc.actions]}
        {:cdf, action} -> %{acc | actions: [action | acc.actions]}
        {:end_stream_action, esa} -> %{acc | end_stream_action: esa}
      end
    end)

  # Reverse actions to maintain original order
  %{cdf | actions: Enum.reverse(cdf.actions)}
end
```

#### 1.3 Add Streaming Public API (4-6 hours)

**File**: `lib/delta_share.ex`

Add new public streaming functions:

```elixir
@doc """
Streams table snapshot events for efficient processing of large tables.

Returns a stream that yields events as they are parsed from the NDJSON response.
This allows processing tables with hundreds of thousands of files without loading
everything into memory at once.

## Stream Events

The stream yields tuples tagged by event type:

- `{:protocol, Protocol.t()}` - Delta protocol (once, first)
- `{:metadata, Metadata.t()}` - Table metadata (once, second)
- `{:file, File.t()}` - File entries (many)
- `{:end_stream_action, EndStreamAction.t()}` - Pagination/errors (once, last)

## Options

Same as `get_table_snapshot/5`:

- `:predicate_hints` - SQL predicate hints for filtering
- `:json_predicate_hints` - JSON predicate for filtering
- `:limit_hint` - Maximum files to return
- `:version` - Query specific table version
- `:timestamp` - Query table at timestamp
- `:max_results` - Maximum files per page
- `:page_token` - Pagination token from EndStreamAction
- `:include_refresh_token` - Request refresh token in response

## Examples

    # Stream and filter files
    {:ok, stream} = DeltaShare.get_table_snapshot_stream(
      client, "share", "schema", "table"
    )

    # Process only files, ignoring protocol/metadata
    stream
    |> Stream.filter(fn
      {:file, _} -> true
      _ -> false
    end)
    |> Stream.map(fn {:file, file} -> download_file(file.url) end)
    |> Stream.run()

    # Or collect matching files
    parquet_files =
      stream
      |> Stream.filter(&match?({:file, %{url: url}}, &1) when url =~ ".parquet")
      |> Stream.map(fn {:file, f} -> f end)
      |> Enum.to_list()

    # Collect into complete snapshot if needed
    snapshot =
      stream
      |> Query.collect_snapshot(headers)

## Memory Characteristics

- **Constant memory** when processing stream without collecting
- **Linear memory** if you collect all events into a list
- **Best for**: Large tables where you filter/sample files
- **Use regular API** if you need the complete snapshot anyway

## Returns

- `{:ok, Stream.t()}` - Stream of events (always succeeds once HTTP succeeds)
- `{:error, Error.t()}` - HTTP error, auth error, or network error

Note: Validation errors (like malformed JSON lines) are logged but don't stop
the stream, following the forward-compatibility design of the protocol.
"""
@spec get_table_snapshot_stream(
  Client.t(),
  String.t(),
  String.t(),
  String.t(),
  query_opts()
) :: {:ok, Stream.t()} | {:error, Error.t()}
def get_table_snapshot_stream(client, share, schema, table, opts \\ []) do
  path = "/shares/#{uri_encode(share)}/schemas/#{uri_encode(schema)}/tables/#{uri_encode(table)}/query"
  body = Query.build_query_body(opts)

  with {:ok, line_stream, headers} <- Client.post_ndjson_stream(client, path, body, opts) do
    event_stream = Query.parse_snapshot_stream(line_stream, headers)
    {:ok, event_stream}
  end
end

@doc """
Streams change data feed events for efficient processing of large change sets.

Similar to `get_table_snapshot_stream/5` but for change data feed queries.

## Stream Events

- `{:protocol, Protocol.t()}` - Delta protocol
- `{:metadata, Metadata.t()}` - Table metadata
- `{:add, Action.t()}` - File addition (type: :add)
- `{:remove, Action.t()}` - File removal (type: :remove)
- `{:cdf, Action.t()}` - CDF file (type: :cdf)
- `{:end_stream_action, EndStreamAction.t()}` - Pagination/errors

## Options

Same as `get_table_changes/5`:

- `:starting_version` - Start version (required if no timestamp)
- `:starting_timestamp` - Start timestamp (required if no version)
- `:ending_version` - End version (optional)
- `:ending_timestamp` - End timestamp (optional)
- `:max_results` - Maximum actions per page
- `:page_token` - Pagination token
- `:include_refresh_token` - Request refresh token

## Examples

    {:ok, stream} = DeltaShare.get_table_changes_stream(
      client, "share", "schema", "table",
      starting_version: 10,
      ending_version: 20
    )

    # Count changes by type
    counts =
      stream
      |> Enum.reduce(%{add: 0, remove: 0, cdf: 0}, fn
        {:add, _}, acc -> Map.update!(acc, :add, &(&1 + 1))
        {:remove, _}, acc -> Map.update!(acc, :remove, &(&1 + 1))
        {:cdf, _}, acc -> Map.update!(acc, :cdf, &(&1 + 1))
        _, acc -> acc
      end)

    IO.puts("Added: #{counts.add}, Removed: #{counts.remove}, CDF: #{counts.cdf}")

    # Collect into complete CDF if needed
    cdf = Query.collect_cdf(stream, headers)
"""
@spec get_table_changes_stream(
  Client.t(),
  String.t(),
  String.t(),
  String.t(),
  cdf_opts()
) :: {:ok, Stream.t()} | {:error, Error.t()}
def get_table_changes_stream(client, share, schema, table, opts \\ []) do
  path = "/shares/#{uri_encode(share)}/schemas/#{uri_encode(schema)}/tables/#{uri_encode(table)}/changes"
  params = Query.build_cdf_params(opts)

  with {:ok, line_stream, headers} <- Client.get_ndjson_stream(client, path, params: params) do
    event_stream = Query.parse_cdf_stream(line_stream, headers)
    {:ok, event_stream}
  end
end
```

#### 1.4 Comprehensive Testing (4-6 hours)

**File**: `test/delta_share/streaming_test.exs` (new)

```elixir
defmodule DeltaShare.StreamingTest do
  use ExUnit.Case, async: true

  alias DeltaShare.{Client, Query}
  alias DeltaShare.Types.{File, Protocol, Metadata, EndStreamAction}

  describe "Client.post_ndjson_stream/4" do
    test "yields parsed lines as stream" do
      # Mock with Req.Test
      # Verify stream processes lines lazily
    end

    test "handles chunk boundaries splitting lines" do
      # Send response in multiple chunks that split NDJSON lines
      # Verify lines are reassembled correctly
    end

    test "handles large responses efficiently" do
      # Generate response with 100K lines
      # Verify memory usage stays constant
    end

    test "preserves line order" do
      # Verify order matches response order
    end
  end

  describe "Query.parse_snapshot_stream/2" do
    test "yields typed events" do
      lines = [
        %{"protocol" => %{"minReaderVersion" => 1}},
        %{"metaData" => %{"schemaString" => "{}"}},
        %{"file" => %{"url" => "https://example.com/file1.parquet"}},
        %{"file" => %{"url" => "https://example.com/file2.parquet"}},
        %{"endStreamAction" => %{"minUrlExpirationTimestamp" => 123456}}
      ]

      events = Query.parse_snapshot_stream(lines, %{}) |> Enum.to_list()

      assert [
        {:protocol, %Protocol{}},
        {:metadata, %Metadata{}},
        {:file, %File{url: "https://example.com/file1.parquet"}},
        {:file, %File{url: "https://example.com/file2.parquet"}},
        {:end_stream_action, %EndStreamAction{}}
      ] = events
    end

    test "allows filtering without materializing all events" do
      # Create stream with 10K files
      # Filter to first 10 matching predicate
      # Verify only ~10 events processed, not all 10K
    end
  end

  describe "Query.collect_snapshot/2" do
    test "builds complete snapshot from event stream" do
      # Verify matches output of parse_snapshot/1
    end

    test "preserves file order" do
      # Verify files appear in original order
    end
  end

  describe "DeltaShare.get_table_snapshot_stream/5" do
    test "returns stream of events" do
      # End-to-end integration test
    end

    test "works with pagination" do
      # Verify page_token flows correctly
    end

    test "handles errors in stream gracefully" do
      # Malformed JSON line shouldn't crash stream
    end
  end
end
```

### Phase 2: Optimization & Edge Cases (6-8 hours)

#### 2.1 True Chunk-by-Chunk Streaming (Optional)

The Phase 1 implementation still buffers the full response before creating the Stream. For truly large responses (GB+), implement chunk-by-chunk processing using `Stream.resource/3`:

```elixir
def post_ndjson_stream_async(client, path, body, opts) do
  # Use Req with into: :self for async streaming
  request =
    client.req
    |> Req.merge(
      url: path,
      json: body,
      headers: build_headers(client, opts),
      decode_body: false,
      into: :self  # Async mode
    )

  case Req.post(request) do
    {:ok, %Req.Response{body: async_response} = response} ->
      # Build stream using Stream.resource
      stream = Stream.resource(
        fn ->
          # Start: buffer for partial lines + async response
          {"", async_response}
        end,
        fn {buffer, async_resp} ->
          # Receive next chunk from async response
          case get_next_chunk(async_resp) do
            {:ok, chunk, new_async} ->
              # Process chunk with buffer
              {lines, new_buffer} = extract_complete_lines(buffer <> chunk)
              {lines, {new_buffer, new_async}}

            :done ->
              # Handle final buffer
              if buffer != "", do: {[buffer], :halt}, else: {:halt, nil}

            {:error, _reason} ->
              {:halt, nil}
          end
        end,
        fn _ -> :ok end  # Cleanup
      )
      |> Stream.map(&Jason.decode!/1)

      headers = normalize_headers(response.headers)
      {:ok, stream, headers}
  end
end

defp extract_complete_lines(data) do
  case String.split(data, "\n") do
    [] ->
      {[], ""}
    [incomplete] ->
      {[], incomplete}
    lines ->
      # Last element might be incomplete
      complete = Enum.drop(lines, -1)
      buffer = List.last(lines)
      {complete, buffer}
  end
end
```

**Note**: This is complex and may not be necessary for most use cases. The Phase 1 implementation with lazy Stream processing is sufficient for tables up to millions of files.

#### 2.2 Format Detection & Validation

Ensure streaming works with both Parquet and Delta response formats:

```elixir
def parse_snapshot_stream(lines, headers) do
  lines
  |> Stream.map(&parse_line/1)
  |> unwrap_delta_format_stream()
  |> Stream.reject(&match?({:unknown, _}, &1))
end

defp unwrap_delta_format_stream(stream) do
  # Check first event to detect format
  stream
  |> Stream.transform(nil, fn event, format ->
    case {format, event} do
      {nil, {:protocol, _}} ->
        # Parquet format
        {[event], :parquet}

      {nil, %{"protocol" => _}} ->
        # Delta format (wrapped in deltaSingleAction)
        unwrapped = unwrap_delta_action(event)
        {[unwrapped], :delta}

      {fmt, event} ->
        # Continue with detected format
        {[maybe_unwrap(event, fmt)], fmt}
    end
  end)
end
```

#### 2.3 Error Handling & Resilience

- Handle malformed JSON lines without crashing stream
- Log unknown line types for forward compatibility
- Validate EndStreamAction when present
- Handle HTTP errors before stream starts

### Phase 3: Documentation & Examples (2-4 hours)

#### 3.1 Update Documentation

- Add streaming examples to module docs
- Document memory characteristics
- Explain when to use streaming vs. buffered API
- Add migration guide from buffered to streaming

#### 3.2 Add Examples

Create `examples/streaming_usage.exs`:

```elixir
# Example: Process large table without loading all files into memory
profile = DeltaShare.Profile.from_file!("config/profile.share")
client = DeltaShare.Client.new(profile)

# Stream table snapshot events
{:ok, stream} = DeltaShare.get_table_snapshot_stream(
  client,
  "my_share",
  "default",
  "large_table"
)

# Download only Parquet files larger than 10MB
stream
|> Stream.filter(fn
  {:file, %{url: url, size: size}} when size > 10_000_000 ->
    String.ends_with?(url, ".parquet")
  _ ->
    false
end)
|> Stream.map(fn {:file, file} ->
  IO.puts("Downloading #{file.url}...")
  download_file(file.url, file.id)
end)
|> Stream.run()

# Example: Count files by partition
{:ok, stream} = DeltaShare.get_table_snapshot_stream(
  client,
  "my_share",
  "default",
  "partitioned_table"
)

partition_counts =
  stream
  |> Stream.filter(&match?({:file, _}, &1))
  |> Stream.map(fn {:file, file} ->
    file.partition_values["region"]
  end)
  |> Enum.reduce(%{}, fn region, acc ->
    Map.update(acc, region, 1, &(&1 + 1))
  end)

IO.inspect(partition_counts)
# => %{"US" => 45000, "EU" => 38000, "ASIA" => 22000}
```

### Phase 4: Performance Benchmarking (2-4 hours)

Create `benchmarks/streaming_benchmark.exs`:

```elixir
# Compare memory usage: buffered vs. streaming

# Generate mock response with 100K files
generate_large_response = fn count ->
  protocol = Jason.encode!(%{"protocol" => %{"minReaderVersion" => 1}})
  metadata = Jason.encode!(%{"metaData" => %{"schemaString" => "{}"}})
  files = Enum.map(1..count, fn i ->
    Jason.encode!(%{"file" => %{
      "url" => "https://example.com/file#{i}.parquet",
      "id" => "file-#{i}",
      "size" => 1024
    }})
  end)

  Enum.join([protocol, metadata | files], "\n")
end

# Benchmark buffered approach
buffered_memory = fn ->
  body = generate_large_response.(100_000)
  lines = String.split(body, "\n", trim: true)
  parsed = Enum.map(lines, &Jason.decode!/1)
  snapshot = Query.parse_snapshot(parsed)
  byte_size(body) + byte_size(:erlang.term_to_binary(snapshot))
end

# Benchmark streaming approach
streaming_memory = fn ->
  body = generate_large_response.(100_000)
  {:ok, stream, headers} = ...

  # Process stream without collecting
  count =
    stream
    |> Stream.filter(&match?({:file, _}, &1))
    |> Enum.count()

  # Peak memory should be ~constant
end

Benchee.run(%{
  "buffered" => buffered_memory,
  "streaming" => streaming_memory
}, memory_time: 2)
```

Expected results:

- **Buffered**: ~150-300 MB peak memory for 100K files
- **Streaming**: ~10-20 MB peak memory for 100K files (15-30x reduction)

## API Design Reference

### Current API (Unchanged)

```elixir
# Returns complete struct
@spec get_table_snapshot(Client.t(), String.t(), String.t(), String.t(), keyword()) ::
  {:ok, TableSnapshot.t()} | {:error, Error.t()}

# Returns complete struct
@spec get_table_changes(Client.t(), String.t(), String.t(), String.t(), keyword()) ::
  {:ok, ChangeDataFeed.t()} | {:error, Error.t()}
```

### New Streaming API

```elixir
# Returns event stream
@spec get_table_snapshot_stream(Client.t(), String.t(), String.t(), String.t(), keyword()) ::
  {:ok, Stream.t()} | {:error, Error.t()}

# Returns event stream
@spec get_table_changes_stream(Client.t(), String.t(), String.t(), String.t(), keyword()) ::
  {:ok, Stream.t()} | {:error, Error.t()}
```

### Helper Functions for Migration

```elixir
# For users who need complete struct but want streaming benefits
@spec get_table_snapshot_collected(Client.t(), String.t(), String.t(), String.t(), keyword()) ::
  {:ok, TableSnapshot.t()} | {:error, Error.t()}
def get_table_snapshot_collected(client, share, schema, table, opts \\ []) do
  with {:ok, stream} <- get_table_snapshot_stream(client, share, schema, table, opts) do
    snapshot = Query.collect_snapshot(stream)
    {:ok, snapshot}
  end
end
```

## Migration Strategy

### For Library Maintainers

**v1.x** (Current):

- Keep existing buffered API as primary
- Add streaming API as "experimental" or "advanced"
- Document both approaches

**v2.0** (Future):

- Make streaming API primary in documentation
- Mark buffered API as "legacy" but still supported
- Add deprecation warnings to buffered functions

**v3.0** (Future):

- Remove buffered API entirely, or
- Implement buffered as thin wrapper over streaming + collect

### For Library Users

**Immediate**:

- Continue using existing API
- No changes required

**When Experiencing Memory Issues**:

- Switch to `*_stream` variants
- Update code to process events instead of complete structs
- Use `collect_*` helpers if you need complete structs

**Example Migration**:

```elixir
# Before
{:ok, snapshot} = DeltaShare.get_table_snapshot(client, share, schema, table)

urls = Enum.map(snapshot.files, & &1.url)

# After (streaming, memory efficient)
{:ok, stream} = DeltaShare.get_table_snapshot_stream(client, share, schema, table)

urls =
  stream
  |> Stream.filter(&match?({:file, _}, &1))
  |> Stream.map(fn {:file, file} -> file.url end)
  |> Enum.to_list()

# After (streaming but collect if needed)
{:ok, stream} = DeltaShare.get_table_snapshot_stream(client, share, schema, table)
snapshot = Query.collect_snapshot(stream)
urls = Enum.map(snapshot.files, & &1.url)
```

## Implementation Checklist

### Phase 1: Core Streaming (16-20 hours)

- [ ] Add `Client.post_ndjson_stream/4` with line buffering
- [ ] Add `Client.get_ndjson_stream/3` with line buffering
- [ ] Add `Query.parse_snapshot_stream/2` returning event stream
- [ ] Add `Query.parse_cdf_stream/2` returning event stream
- [ ] Add `Query.collect_snapshot/2` helper
- [ ] Add `Query.collect_cdf/2` helper
- [ ] Add `DeltaShare.get_table_snapshot_stream/5` public API
- [ ] Add `DeltaShare.get_table_changes_stream/5` public API
- [ ] Write comprehensive tests for streaming
- [ ] Test chunk boundary handling
- [ ] Test with large responses (100K+ files)
- [ ] Test error handling in streams

### Phase 2: Optimization (6-8 hours)

- [ ] Optional: Implement true chunk-by-chunk streaming with `Stream.resource`
- [ ] Handle Delta format unwrapping in streams
- [ ] Validate format consistency across stream
- [ ] Handle malformed lines gracefully
- [ ] Add forward-compatibility logging

### Phase 3: Documentation (2-4 hours)

- [ ] Update module docs with streaming examples
- [ ] Document memory characteristics
- [ ] Add when-to-use-streaming guide
- [ ] Create migration examples
- [ ] Add `examples/streaming_usage.exs`

### Phase 4: Validation (2-4 hours)

- [ ] Run benchmarks comparing buffered vs. streaming
- [ ] Measure memory usage with real-world data
- [ ] Validate performance with 100K+ file tables
- [ ] Document benchmark results

## Estimated Total Effort

- **Phase 1 (Core)**: 16-20 hours
- **Phase 2 (Optimization)**: 6-8 hours
- **Phase 3 (Documentation)**: 2-4 hours
- **Phase 4 (Validation)**: 2-4 hours
- **Total**: 26-36 hours (3-5 days of focused work)

## Success Criteria

- [ ] Memory usage for 100K file table: <50 MB (vs. ~300 MB currently)
- [ ] All existing tests pass
- [ ] New streaming tests achieve >95% coverage
- [ ] Documentation includes streaming examples
- [ ] Backward compatible (no breaking changes)
- [ ] Performance benchmarks show 15-30x memory reduction
- [ ] Works with both Parquet and Delta response formats

## Trade-offs & Considerations

### Pros

- ✅ Constant memory usage for large tables
- ✅ Process only needed files (filter early)
- ✅ Works with infinite/paginated streams
- ✅ Backward compatible (additive API)
- ✅ Composable with other Stream operations

### Cons

- ❌ More complex implementation
- ❌ Two APIs to maintain
- ❌ Slightly more verbose for simple cases
- ❌ Users must understand streaming model
- ❌ Format detection requires first event

### When to Use Streaming

- ✅ Tables with >10K files
- ✅ Memory-constrained environments
- ✅ Filtering/sampling files
- ✅ Processing files individually
- ✅ Pagination with large pages

### When to Use Buffered

- ✅ Small tables (<1K files)
- ✅ Need complete snapshot struct
- ✅ Simple one-shot queries
- ✅ Prototyping/development
- ✅ When memory is not a concern

## Future Enhancements

Beyond initial streaming implementation:

1. **DataFrame Integration**: Stream directly into Explorer/ADBC DataFrames
2. **Parallel Processing**: Use `Task.async_stream` to download files concurrently
3. **Caching Layer**: Cache metadata while streaming files
4. **Progress Tracking**: Add progress callbacks to streams
5. **Rate Limiting**: Built-in rate limiting for API calls
6. **Backpressure**: Handle slow consumers gracefully

## References

- [Delta Sharing Protocol Specification](https://github.com/delta-io/delta-sharing/blob/main/PROTOCOL.md)
- [Elixir Stream documentation](https://hexdocs.pm/elixir/Stream.html)
- [Req streaming documentation](https://hexdocs.pm/req/Req.html#module-streaming)
- [NDJSON specification](http://ndjson.org/)

## Questions & Discussion

- Should we add `!` (bang) variants of streaming functions?
- Should `collect_*` helpers validate EndStreamAction?
- How to handle validation errors mid-stream?
- Should format detection be explicit or automatic?
- Do we need streaming for list endpoints (shares, schemas, tables)?

---

**Status**: Implementation plan ready
**Last Updated**: 2025-01-18
**Owner**: TBD
**Priority**: Medium (addresses known limitation, not blocking)
