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

# Run pre-commit checks (format, compile, test)
mix precommit
```

## Development Workflow

**After completing a task**, always run `mix precommit` to ensure:
- Code is properly formatted
- Project compiles without warnings
- All tests pass

This command runs the full pre-commit suite and helps catch issues before committing.

## Architecture

This is a **fully spec-compliant** Elixir client library for the Delta Sharing protocol. The library provides HTTP-based access to shared Delta Lake tables via bearer token authentication.

**Protocol Compliance:**
- ✅ Fully implements Delta Sharing Protocol v1 (PROTOCOL.md)
- ✅ Supports both Parquet and Delta response formats
- ✅ All 9 REST API endpoints with comprehensive test coverage
- ✅ Full capability negotiation and validation
- ✅ EndStreamAction contract enforcement
- ✅ Delta-Table-Version header handling
- ✅ Response format validation (parquet/delta)

### Module Structure

**Core Modules:**

- `DeltaShare` - Top-level public API with all 9 REST endpoints
- `DeltaShare.Profile` - Parses Delta Sharing profile JSON files with expiration checking
- `DeltaShare.Client` - Wraps Req HTTP client with authentication and capabilities headers
- `DeltaShare.Error` - Unified exception with `:status`, `:code`, `:message`
- `DeltaShare.Query` - Builds request bodies and parses NDJSON responses

**Type Modules (`DeltaShare.Types`):**

- `Share`, `Schema`, `Table` - Metadata entities
- `File`, `Protocol`, `Metadata` - Table components
- `TableSnapshot` - Complete table snapshot (protocol + metadata + files)
- `Action`, `ChangeDataFeed` - Change data feed types
- `EndStreamAction` - Pagination and error handling

### Key Dependencies

- **Req** (~> 0.5) - HTTP client
- **Jason** (~> 1.4) - JSON parsing
- **Plug** (~> 1.16, test only) - Test mocking
- **ADBC/Explorer** (optional) - DataFrame support (future enhancement)

### Protocol Implementation

**All 9 REST Endpoints Implemented:**

1. `GET /shares` - List shares
2. `GET /shares/{share}` - Get share details
3. `GET /shares/{share}/schemas` - List schemas
4. `GET /shares/{share}/schemas/{schema}/tables` - List tables
5. `GET /shares/{share}/all-tables` - List all tables
6. `GET /shares/{share}/schemas/{schema}/tables/{table}/version` - Get version
7. `GET /shares/{share}/schemas/{schema}/tables/{table}/metadata` - Get metadata
8. `POST /shares/{share}/schemas/{schema}/tables/{table}/query` - Query table
9. `GET /shares/{share}/schemas/{schema}/tables/{table}/changes` - Change data feed

**Features:**

- ✅ **Dual Format Support:** Parquet and Delta format responses
- ✅ **Delta Format Features:** Deletion vectors, column mapping, advanced reader features (minReaderVersion > 1)
- ✅ **Automatic Format Detection:** Transparently handles both formats
- ✅ **Format Validation:** Enforces PROTOCOL.md:2566-2567 format matching requirements
- ✅ **NDJSON Parsing:** protocol, metadata, file, add, remove, cdf, endStreamAction, deltaProtocol, deltaSingleAction
- ✅ **Bearer Token Auth:** RFC 6750 compliant authentication
- ✅ **Pagination:** maxResults and pageToken support
- ✅ **Time Travel:** Version and timestamp-based queries
- ✅ **Predicate Pushdown:** SQL and JSON predicate hints
- ✅ **Change Data Feed:** Full CDF support with add/remove/cdf actions
- ✅ **Capability Negotiation:** Delta-Sharing-Capabilities header with validation
- ✅ **EndStreamAction Contract:** PROTOCOL.md:2604-2605 compliant validation
- ✅ **Version Tracking:** Delta-Table-Version header extraction (PROTOCOL.md:1796-1802)
- ✅ **URL Expiration:** Timestamp tracking and refresh token support
- ✅ **Content-Type Validation:** Optional strict mode
- ✅ **Protocol Evolution:** Unknown line type logging for forward compatibility

**Server Implementation Features:**

The library fully supports the `includeRefreshToken` and `refreshToken` parameters - features implemented in the official Delta Sharing reference server but not fully documented in PROTOCOL.md. When `include_refresh_token: true` is set, the server returns a `refreshToken` in the `endStreamAction` response. This token can then be passed back via `refresh_token: token` to re-fetch the same query snapshot with fresh pre-signed URLs, solving URL expiration in long-running queries.

**API Pattern:**
All public functions follow `{:ok, value} | {:error, %DeltaShare.Error{}}` with bang variants that raise.

### Testing

- Req.Test used for HTTP mocking
- Comprehensive coverage of all endpoints and edge cases
- 176 tests covering:
  - All 9 REST API endpoints
  - Parquet and Delta format responses
  - Capability negotiation and validation
  - EndStreamAction contract enforcement
  - Delta-Table-Version header propagation
  - Format mismatch detection
  - Pagination and time travel
  - Refresh token request and usage
  - Error handling and edge cases
