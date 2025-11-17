# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build and Test Commands

```bash
# Install dependencies
mix deps.get

# Compile the project
mix compile

# Run all tests
mix test

# Run a specific test file
mix test test/delta_share_test.exs

# Run a specific test by line number
mix test test/delta_share_test.exs:10

# Format code
mix format

# Check formatting without changing files
mix format --check-formatted
```

## Architecture

This is an Elixir client library for the Delta Sharing protocol. The library provides HTTP-based access to shared Delta Lake tables via bearer token authentication.

### Planned Module Structure (from design-doc.md)

- `DeltaShare` - Top-level public API with functions like `list_shares/2`, `list_schemas/3`, `list_tables/4`, `list_files/5`
- `DeltaShare.Profile` - Parses Delta Sharing profile JSON files containing endpoint and bearer token
- `DeltaShare.Client` - Wraps Req HTTP client with authentication headers
- `DeltaShare.Types` - Domain structs: `Share`, `Schema`, `Table`, `File`, `TableSnapshot`
- `DeltaShare.Query` - Builds and parses NDJSON responses from `/query` endpoint
- `DeltaShare.Error` - Unified error struct with `:status`, `:code`, `:message`
- `DeltaShare.DuckDB` - Optional DataFrame helpers using ADBC + DuckDB (gated behind feature detection)

### Key Dependencies (to be added)

- **Req** (~> 0.4) - HTTP client
- **Jason** (~> 1.4) - JSON parsing
- **ADBC/Explorer** (optional) - DataFrame support via DuckDB

### Protocol Details

The Delta Sharing protocol uses:
- Standard REST endpoints for metadata (`GET /shares`, `/shares/{share}/schemas`, etc.)
- NDJSON format for file listings via `POST /shares/{share}/schemas/{schema}/tables/{table}/query`
- Bearer token authentication
- Paginated responses with `maxResults` and `pageToken` parameters

All public functions follow the pattern of returning `{:ok, value}` or `{:error, %DeltaShare.Error{}}`, with bang variants that raise on error.
