# Delta Sharing Library for Elixir — Design Document

## Overview

This document describes the architecture, modules, public API, and implementation strategy for a Delta Sharing client library written in Elixir. The library will:

- Use **Req** for HTTP communication.
- Load **Delta Sharing profiles** and authenticate using bearer tokens.
- Provide a typed Elixir interface for:
  - `list_shares/1`
  - `list_schemas/2`
  - `list_tables/3`
  - `list_files/4` (via `/query` NDJSON endpoint)
- Produce well-formed structs representing shares, schemas, tables, and files.
- Support helpers to load a table into a DataFrame using **ADBC + DuckDB**, which can read multiple Parquet files at once (including URLs).

ADBC/Explorer/DuckDB helpers are optional and gated behind feature detection.

---

# 1. Mix Project Structure

**Application name:** `:delta_share`

**Recommended module layout:**

```
lib/
  delta_share.ex               # top-level public API
  delta_share/client.ex        # Req client + profile
  delta_share/profile.ex       # profile file parsing

  delta_share/types.ex         # domain structs
  delta_share/query.ex         # building/parsing NDJSON
  delta_share/error.ex         # unified error struct
  delta_share/duckdb.ex        # optional DF helpers using ADBC
  delta_share/paginator.ex     # optional streaming pagination
```

---

# 2. Dependencies

In `mix.exs`:

```elixir
defp deps do
  [
    {:req, "~> 0.4"},
    {:jason, "~> 1.4"},
    {:nimble_options, "~> 1.0", optional: true},
    {:adbc, "~> 0.8", optional: true},
    {:explorer, "~> 0.8", optional: true},
    {:ex_doc, "~> 0.31", only: :dev, runtime: false}
  ]
end
```

- `:adbc` + `:explorer` are optional and used only for DF helpers.
- Core library depends only on Req + JSON.

---

# 3. Profile Handling

## 3.1 Delta Sharing Profile Struct

```elixir
defmodule DeltaShare.Profile do
  @enforce_keys [:endpoint, :bearer_token]
  defstruct [
    :endpoint,
    :bearer_token,
    :expiration_time,
    :share_credentials_version
  ]
end
```

## 3.2 Public API

- `from_file!(path)` → loads + decodes profile JSON.
- `expired?(profile)` → true/false.
- `ensure_not_expired!(profile)` → raises if expired.

---

# 4. HTTP Client (Req)

## 4.1 Client Struct

```elixir
defmodule DeltaShare.Client do
  @enforce_keys [:profile, :req]
  defstruct [:profile, :req]
end
```

## 4.2 Initialization

```elixir
def new(%Profile{} = profile, opts \\ []) do
  req =
    Req.new(
      base_url: profile.endpoint,
      headers: [
        {"authorization", "Bearer " <> profile.bearer_token},
        {"user-agent", "delta_share_elixir/0.1"},
        {"accept", "*/*"}
      ]
    )

  %Client{profile: profile, req: req}
end
```

## 4.3 Common Helpers

- `get_json(client, path, params)`
- `post_ndjson(client, path, body)`

`post_ndjson` returns `{:ok, [decoded_line_map, …]}` by splitting on newline + `Jason.decode!`.

---

# 5. Types / Structs

Defined in `DeltaShare.Types`:

```elixir
defmodule DeltaShare.Types do
  defmodule Share do
    @enforce_keys [:name]
    defstruct [:name, :id]
  end

  defmodule Schema do
    @enforce_keys [:name, :share]
    defstruct [:name, :share]
  end

  defmodule Table do
    @enforce_keys [:name, :schema, :share]
    defstruct [:name, :schema, :share, :share_id, :id]
  end

  defmodule File do
    @enforce_keys [:url]
    defstruct [
      :url,
      :id,
      :size,
      :stats_raw,
      :stats,
      :partition_values,
      :timestamp,
      :version,
      :expiration_timestamp
    ]
  end

  defmodule TableSnapshot do
    defstruct [:protocol, :metadata, :files, :version]
  end
end
```

---

# 6. Public API — Metadata Endpoints

All functions will exist under `DeltaShare`.

## 6.1 `list_shares/2`

**Endpoint:** `GET /shares`
Supports pagination via `maxResults` and `pageToken`.

Returns:

```elixir
{:ok, {[%Share{}], next_page_token}} | {:error, %DeltaShare.Error{}}
```

## 6.2 `list_schemas/3`

**Endpoint:** `GET /shares/{share}/schemas`
Returns schemas for a share.

## 6.3 `list_tables/4`

**Endpoint:**
`GET /shares/{share}/schemas/{schema}/tables`

Returns tables belonging to a schema.

## 6.4 Optional: `list_all_tables/2`

**Endpoint:**
`GET /shares/{share}/all-tables`

---

# 7. Public API — Listing Files (`/query` NDJSON)

Delta Sharing does **not** provide a direct “list files” endpoint.
You obtain file listings through:

**Endpoint:**
`POST /shares/{share}/schemas/{schema}/tables/{table}/query`

The response is NDJSON:

```
{ "protocol": {...} }
{ "metaData": {...} }
{ "file": {...} }         # snapshot line
{ "add": {...} }          # CDF line
{ "remove": {...} }       # CDF line
...
```

## 7.1 Options for `/query`

```elixir
@type query_opt ::
      {:predicate_hints, [String.t()]}
    | {:json_predicate_hints, map()}
    | {:limit_hint, non_neg_integer()}
    | {:version, non_neg_integer()}
    | {:timestamp, String.t()}
    | {:starting_version, non_neg_integer()}
    | {:ending_version, non_neg_integer()}
```

## 7.2 `get_table_snapshot/5`

Returns:

```elixir
{:ok, %TableSnapshot{protocol, metadata, files, version}} | {:error, _}
```

Files come from `"file"` or `"add"` lines. `"remove"` is ignored for snapshot usage.

## 7.3 `list_files/5`

Convenience wrapper that returns only the `%File{}` list:

```elixir
{:ok, [%File{}]} | {:error, %DeltaShare.Error{}}
```

Typical usage:

```elixir
{:ok, files} =
  DeltaShare.list_files(client, "share1", "schema1", "table1")

urls = Enum.map(files, & &1.url)
```

These URLs are typically HTTPS links to Parquet files.

---

# 8. DataFrame Helpers (ADBC + DuckDB)

These helpers are optional and live in `DeltaShare.DuckDB`.

## 8.1 Rationale

- DuckDB can read multiple Parquet files at once:
  `SELECT * FROM read_parquet(['file1', 'file2', ...]);`
- DuckDB can read remote HTTPS Parquet URLs.
- ADBC provides a uniform Elixir interface for executing DuckDB queries.
- Convert Arrow results to Explorer (if available).

## 8.2 `load_table/6`

```elixir
@spec load_table(client, conn, share, schema, table, opts) ::
        {:ok, df} | {:error, term}
```

Steps:

1. Use `list_files/5` to get file URLs.
2. Build SQL:

```elixir
SELECT * FROM read_parquet([$$url1$$, $$url2$$, ...])
```

3. Execute via ADBC:

```elixir
{:ok, arrow_table} = Adbc.Connection.query(conn, sql)
```

4. Convert Arrow → Explorer DF if installed.

Example:

```elixir
client = DeltaShare.Client.new(profile)
{:ok, df} =
  DeltaShare.load_table(client, MyDuckConn, "share", "schema", "table")
```

If Explorer is not available, return the raw Arrow table.

## 8.3 URL Escaping

Use `$$url$$` dollar-quoting to safely embed URLs in SQL.

---

# 9. Pagination Helpers (Optional)

A generic stream-based paginator:

```elixir
def stream_shares(client, opts \\ []) do
  Stream.unfold(nil, fn page_token ->
    case list_shares(client, Keyword.put(opts, :page_token, page_token)) do
      {:ok, {shares, nil}} -> {shares, nil}
      {:ok, {shares, next}} -> {shares, next}
      {:error, err} -> {[err], nil}
    end
  end)
  |> Stream.take_while(&match?([_ | _], &1))
end
```

---

# 10. Errors

Use a consistent error struct:

```elixir
defmodule DeltaShare.Error do
  defexception [:status, :code, :message]
end
```

Every public function returns either:

- `{:ok, value}`, or
- `{:error, %DeltaShare.Error{}}`

And each has a `function!/…` variant that raises on error.

---

# 11. Testing Strategy

## 11.1 Unit Tests

- Parse profile files (valid, invalid, expired).
- Test JSON list endpoints using `Req.Test` or a simple mock:
  - `list_shares/2` (no pagination, with pagination)
  - `list_schemas/3`
  - `list_tables/4`
- Test NDJSON parsing with fixtures:
  - `protocol` + `metaData` + multiple `file` lines.
  - `add`/`remove` lines to ensure we ignore removes in snapshot mode.
- Validate mapping into structs:
  - `%Share{}`, `%Schema{}`, `%Table{}`, `%File{}`, `%TableSnapshot{}`.
- Error conditions:
  - Non-200 status codes with JSON error body.
  - Non-200 status with non-JSON body.

## 11.2 Integration Tests

- Allow injecting:
  - An arbitrary endpoint URL.
  - A bearer token for a real or test Delta Sharing server.
- End-to-end tests:
  - Call `list_shares/2`, `list_schemas/3`, `list_tables/4`.
  - Call `list_files/5` and assert:
    - At least one file
    - Valid HTTPS URLs
- (Optional) Integration with DuckDB + ADBC:
  - Use a small test table exposed by the server.
  - Call `load_table/6` and assert row count and selected values.

---

# 12. Future Extensions

The design leaves room for:

- `get_share/2`
  - Retrieve details for a single share.
- `get_table_metadata/4`
  - Access schema, partitioning, configuration, and other table metadata.
- `get_table_version/4`
  - Return only the table version, cheaply.
- Change Data Feed (`/changes`)
  - Stream changes as `%File{}` structs with version/timestamp.
  - Higher-level “apply changes to a local Delta table” helpers (if desired).
- Streaming helpers
  - Stream rows directly from DuckDB/ADBC as Elixir streams for large tables.
- Capability negotiation
  - Parse and expose any `delta-sharing-capabilities` headers from the server.
  - Allow callers to opt into additional features (e.g., deletion vectors) when supported.

All of these fit cleanly into the existing module layout without breaking the core API.

---

# 13. Example User Flow

```elixir
alias DeltaShare.{Profile, Client}
alias DeltaShare.Types.File

# 1. Load profile
{:ok, profile} = Profile.from_file("my.share")

# 2. Create client
client = Client.new(profile)

# 3. Discover metadata

# List shares
{:ok, {shares, _next}} = DeltaShare.list_shares(client)

# Pick a share
share = "my_share"

# List schemas in share
{:ok, {schemas, _}} = DeltaShare.list_schemas(client, share)

# Pick a schema
schema = "public"

# List tables in schema
{:ok, {tables, _}} = DeltaShare.list_tables(client, share, schema)

# Pick a table
table = "events"

# 4. Get parquet files for that table
{:ok, files} = DeltaShare.list_files(client, share, schema, table)

urls =
  files
  |> Enum.map(& &1.url)

IO.inspect(urls, label: "Parquet URLs")

# 5. Load as DataFrame via DuckDB + ADBC (optional)
# Assume MyDuckConn is an Adbc.Connection process name for DuckDB.
case DeltaShare.load_table(client, MyDuckConn, share, schema, table) do
  {:ok, df} ->
    IO.inspect(df, label: "DataFrame")
  {:error, reason} ->
    IO.inspect(reason, label: "Failed to load table via DuckDB")
end
```

This code snippet demonstrates:

1. Reading the profile.
2. Creating a client.
3. Listing shares, schemas, and tables.
4. Obtaining Parquet file URLs.
5. Using DuckDB via ADBC to load the table as a DataFrame-like object.

---

# 14. Summary

This design document specifies:

- **Project structure** (`:delta_share` app, core modules, optional helpers).
- **Profile and HTTP handling** using Req and a `DeltaShare.Client` wrapper.
- **Type-safe structs** for shares, schemas, tables, files, and table snapshots.
- **Public API** for:
  - `list_shares/2`
  - `list_schemas/3`
  - `list_tables/4`
  - `list_files/5` (via `/query` NDJSON)
- **Optional DF helpers** using DuckDB + ADBC (and Explorer, if present).
- **Error handling and testing strategy**, plus room for future protocol features.

With this document, an implementation can be created by:

1. Generating module skeletons as described.
2. Implementing and testing each function against the Delta Sharing spec.
3. Optionally wiring in DuckDB/ADBC for efficient analytical reads.

This should be everything needed to build the initial version of the Elixir Delta Sharing client library.
