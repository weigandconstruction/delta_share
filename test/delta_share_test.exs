defmodule DeltaShareTest do
  use ExUnit.Case, async: true

  alias DeltaShare.{Client, Error, Profile}
  alias DeltaShare.Types.{ChangeDataFeed, File, Schema, Share, Table, TableSnapshot}

  setup do
    profile = %Profile{
      endpoint: "https://sharing.example.com",
      bearer_token: "test-token",
      expiration_time: nil,
      share_credentials_version: 1
    }

    client = Client.new(profile, plug: {Req.Test, :delta_share}, retry: false)

    {:ok, client: client}
  end

  describe "list_shares/2" do
    test "lists shares successfully", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        assert conn.request_path == "/shares"

        response = %{
          "items" => [
            %{"name" => "share1", "id" => "id1"},
            %{"name" => "share2", "id" => "id2"}
          ],
          "nextPageToken" => nil
        }

        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(200, Jason.encode!(response))
      end)

      {:ok, {shares, next_token}} = DeltaShare.list_shares(client)

      assert length(shares) == 2
      assert Enum.all?(shares, &match?(%Share{}, &1))
      assert Enum.at(shares, 0).name == "share1"
      assert next_token == nil
    end

    test "handles pagination", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        assert conn.query_string =~ "maxResults=1"

        response = %{
          "items" => [%{"name" => "share1"}],
          "nextPageToken" => "token123"
        }

        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(200, Jason.encode!(response))
      end)

      {:ok, {shares, next_token}} = DeltaShare.list_shares(client, max_results: 1)

      assert length(shares) == 1
      assert next_token == "token123"
    end

    test "returns error on failure", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(
          401,
          Jason.encode!(%{"errorCode" => "UNAUTHORIZED", "message" => "Invalid token"})
        )
      end)

      {:error, error} = DeltaShare.list_shares(client)

      assert %Error{} = error
      assert error.status == 401
    end

    test "bang version raises on error", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        Plug.Conn.send_resp(conn, 500, "Server Error")
      end)

      assert_raise Error, fn ->
        DeltaShare.list_shares!(client)
      end
    end

    test "handles missing items field", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        # Protocol spec allows items field to be missing (not just empty array)
        response = %{"nextPageToken" => nil}

        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(200, Jason.encode!(response))
      end)

      {:ok, {shares, next_token}} = DeltaShare.list_shares(client)

      assert shares == []
      assert next_token == nil
    end
  end

  describe "get_share/2" do
    test "gets share details", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        assert conn.request_path == "/shares/my_share"

        response = %{"share" => %{"name" => "my_share", "id" => "share-123"}}

        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(200, Jason.encode!(response))
      end)

      {:ok, share} = DeltaShare.get_share(client, "my_share")

      assert %Share{} = share
      assert share.name == "my_share"
      assert share.id == "share-123"
    end
  end

  describe "list_schemas/3" do
    test "lists schemas successfully", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        assert conn.request_path == "/shares/my_share/schemas"

        response = %{
          "items" => [
            %{"name" => "public"},
            %{"name" => "private"}
          ],
          "nextPageToken" => nil
        }

        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(200, Jason.encode!(response))
      end)

      {:ok, {schemas, _}} = DeltaShare.list_schemas(client, "my_share")

      assert length(schemas) == 2
      assert Enum.all?(schemas, &match?(%Schema{}, &1))
      assert Enum.at(schemas, 0).name == "public"
      assert Enum.at(schemas, 0).share == "my_share"
    end

    test "URL encodes share name", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        # URL encoded "share with spaces" -> "share%20with%20spaces"
        assert conn.request_path =~ "share%20with%20spaces"

        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(200, Jason.encode!(%{"items" => []}))
      end)

      {:ok, _} = DeltaShare.list_schemas(client, "share with spaces")
    end

    test "handles missing items field", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        # Protocol spec allows items field to be missing
        response = %{"nextPageToken" => nil}

        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(200, Jason.encode!(response))
      end)

      {:ok, {schemas, _}} = DeltaShare.list_schemas(client, "my_share")
      assert schemas == []
    end
  end

  describe "list_tables/4" do
    test "lists tables successfully", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        assert conn.request_path == "/shares/my_share/schemas/public/tables"

        response = %{
          "items" => [
            %{"name" => "events", "schema" => "public", "share" => "my_share"},
            %{"name" => "users", "schema" => "public", "share" => "my_share"}
          ],
          "nextPageToken" => nil
        }

        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(200, Jason.encode!(response))
      end)

      {:ok, {tables, _}} = DeltaShare.list_tables(client, "my_share", "public")

      assert length(tables) == 2
      assert Enum.all?(tables, &match?(%Table{}, &1))
      assert Enum.at(tables, 0).name == "events"
    end

    test "handles missing items field", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        # Protocol spec allows items field to be missing
        response = %{"nextPageToken" => nil}

        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(200, Jason.encode!(response))
      end)

      {:ok, {tables, _}} = DeltaShare.list_tables(client, "my_share", "public")
      assert tables == []
    end
  end

  describe "list_all_tables/3" do
    test "lists all tables in share", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        assert conn.request_path == "/shares/my_share/all-tables"

        response = %{
          "items" => [
            %{"name" => "events", "schema" => "public", "share" => "my_share"},
            %{"name" => "logs", "schema" => "internal", "share" => "my_share"}
          ],
          "nextPageToken" => nil
        }

        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(200, Jason.encode!(response))
      end)

      {:ok, {tables, _}} = DeltaShare.list_all_tables(client, "my_share")

      assert length(tables) == 2
      assert Enum.at(tables, 1).schema == "internal"
    end

    test "handles missing items field", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        # Protocol spec allows items field to be missing
        response = %{"nextPageToken" => nil}

        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(200, Jason.encode!(response))
      end)

      {:ok, {tables, _}} = DeltaShare.list_all_tables(client, "my_share")
      assert tables == []
    end
  end

  describe "get_table_snapshot/5" do
    test "returns complete snapshot", %{client: client} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta-123","version":10}}
      {"file":{"url":"https://storage.com/part-00000.parquet","size":1000}}
      {"file":{"url":"https://storage.com/part-00001.parquet","size":2000}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        assert conn.request_path == "/shares/s/schemas/sc/tables/t/query"
        assert conn.method == "POST"

        conn
        |> Plug.Conn.put_resp_content_type("application/x-ndjson")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      {:ok, snapshot} = DeltaShare.get_table_snapshot(client, "s", "sc", "t")

      assert %TableSnapshot{} = snapshot
      assert snapshot.protocol.min_reader_version == 1
      assert snapshot.metadata.id == "meta-123"
      assert snapshot.version == 10
      assert length(snapshot.files) == 2
    end

    test "sends query options in body", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        decoded = Jason.decode!(body)

        assert decoded["limitHint"] == 100
        assert decoded["version"] == 5

        conn
        |> Plug.Conn.send_resp(200, ~s({"protocol":{}}))
      end)

      {:ok, _} =
        DeltaShare.get_table_snapshot(client, "s", "sc", "t", limit_hint: 100, version: 5)
    end

    test "supports pagination with page_token", %{client: client} do
      # First request - no page token, returns next_page_token
      page1_ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta-123","version":10}}
      {"file":{"url":"https://storage.com/page1-file1.parquet","size":1000}}
      {"file":{"url":"https://storage.com/page1-file2.parquet","size":2000}}
      {"endStreamAction":{"nextPageToken":"page-2-token"}}
      """

      # Second request - with page token, no next token (last page)
      page2_ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta-123","version":10}}
      {"file":{"url":"https://storage.com/page2-file1.parquet","size":1500}}
      {"endStreamAction":{}}
      """

      request_count = :counters.new(1, [])

      Req.Test.stub(:delta_share, fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        decoded = Jason.decode!(body)
        count = :counters.get(request_count, 1)
        :counters.add(request_count, 1, 1)

        response_ndjson =
          case count do
            0 ->
              # First request - should have no pageToken
              assert is_nil(decoded["pageToken"])
              page1_ndjson

            1 ->
              # Second request - should have the pageToken
              assert decoded["pageToken"] == "page-2-token"
              page2_ndjson
          end

        conn
        |> Plug.Conn.put_resp_content_type("application/x-ndjson")
        |> Plug.Conn.send_resp(200, response_ndjson)
      end)

      # First request
      {:ok, page1} = DeltaShare.get_table_snapshot(client, "s", "sc", "t")
      assert length(page1.files) == 2
      assert page1.end_stream_action.next_page_token == "page-2-token"
      assert Enum.at(page1.files, 0).url == "https://storage.com/page1-file1.parquet"

      # Second request with page token
      {:ok, page2} =
        DeltaShare.get_table_snapshot(client, "s", "sc", "t",
          page_token: page1.end_stream_action.next_page_token
        )

      assert length(page2.files) == 1
      assert is_nil(page2.end_stream_action.next_page_token)
      assert Enum.at(page2.files, 0).url == "https://storage.com/page2-file1.parquet"
    end

    test "supports refresh_token to get fresh URLs", %{client: client} do
      # Initial request with includeRefreshToken
      initial_ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta-123","version":10}}
      {"file":{"url":"https://storage.com/file1.parquet?expires=1234","size":1000}}
      {"endStreamAction":{"refreshToken":"refresh-abc-123","minUrlExpirationTimestamp":1652140800000}}
      """

      # Refresh request with refreshToken returns same snapshot with fresh URLs
      refreshed_ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta-123","version":10}}
      {"file":{"url":"https://storage.com/file1.parquet?expires=5678","size":1000}}
      {"endStreamAction":{"minUrlExpirationTimestamp":1652227200000}}
      """

      request_count = :counters.new(1, [])

      Req.Test.stub(:delta_share, fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        decoded = Jason.decode!(body)
        count = :counters.get(request_count, 1)
        :counters.add(request_count, 1, 1)

        response_ndjson =
          case count do
            0 ->
              # First request - should request refresh token
              assert decoded["includeRefreshToken"] == true
              assert is_nil(decoded["refreshToken"])
              initial_ndjson

            1 ->
              # Second request - should use the refresh token
              assert decoded["refreshToken"] == "refresh-abc-123"
              refreshed_ndjson
          end

        conn
        |> Plug.Conn.put_resp_content_type("application/x-ndjson")
        |> Plug.Conn.send_resp(200, response_ndjson)
      end)

      # Initial request
      {:ok, snapshot} =
        DeltaShare.get_table_snapshot(client, "s", "sc", "t", include_refresh_token: true)

      assert length(snapshot.files) == 1
      assert snapshot.end_stream_action.refresh_token == "refresh-abc-123"
      assert snapshot.end_stream_action.min_url_expiration_timestamp == 1_652_140_800_000
      assert String.contains?(Enum.at(snapshot.files, 0).url, "expires=1234")

      # Refresh request with refresh token
      {:ok, refreshed} =
        DeltaShare.get_table_snapshot(client, "s", "sc", "t",
          refresh_token: snapshot.end_stream_action.refresh_token
        )

      # Same snapshot (same version, same file), but fresh URLs
      assert refreshed.version == snapshot.version
      assert length(refreshed.files) == 1
      assert String.contains?(Enum.at(refreshed.files, 0).url, "expires=5678")
      assert refreshed.end_stream_action.min_url_expiration_timestamp == 1_652_227_200_000
    end
  end

  describe "list_files/5" do
    test "returns only files from snapshot", %{client: client} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta"}}
      {"file":{"url":"https://storage.com/file1.parquet"}}
      {"file":{"url":"https://storage.com/file2.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      {:ok, files} = DeltaShare.list_files(client, "s", "sc", "t")

      assert length(files) == 2
      assert Enum.all?(files, &match?(%File{}, &1))
      urls = Enum.map(files, & &1.url)
      assert "https://storage.com/file1.parquet" in urls
      assert "https://storage.com/file2.parquet" in urls
    end

    test "bang version returns files directly", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.send_resp(200, ~s({"file":{"url":"https://example.com/f.parquet"}}))
      end)

      files = DeltaShare.list_files!(client, "s", "sc", "t")

      assert is_list(files)
      assert length(files) == 1
    end
  end

  describe "get_table_version/4" do
    test "returns version from header using GET method", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        assert conn.request_path == "/shares/s/schemas/sc/tables/t/version"
        assert conn.method == "GET"

        conn
        |> Plug.Conn.put_resp_header("delta-table-version", "25")
        |> Plug.Conn.send_resp(200, "")
      end)

      {:ok, version} = DeltaShare.get_table_version(client, "s", "sc", "t")

      assert version == 25
    end

    test "supports starting_timestamp parameter", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        assert conn.request_path == "/shares/s/schemas/sc/tables/t/version"
        assert conn.method == "GET"
        assert conn.query_string =~ "startingTimestamp=2024-01-01"

        conn
        |> Plug.Conn.put_resp_header("delta-table-version", "10")
        |> Plug.Conn.send_resp(200, "")
      end)

      {:ok, version} =
        DeltaShare.get_table_version(client, "s", "sc", "t",
          starting_timestamp: "2024-01-01T00:00:00Z"
        )

      assert version == 10
    end
  end

  describe "get_table_metadata/4" do
    test "returns table metadata", %{client: client} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta-123","schemaString":"{\\"type\\":\\"struct\\",\\"fields\\":[]}","partitionColumns":["date"]}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        assert conn.request_path == "/shares/s/schemas/sc/tables/t/metadata"
        assert conn.method == "GET"

        conn
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      {:ok, snapshot} = DeltaShare.get_table_metadata(client, "s", "sc", "t")

      assert snapshot.protocol.min_reader_version == 1
      assert snapshot.metadata.id == "meta-123"
      assert snapshot.metadata.partition_columns == ["date"]
      assert snapshot.files == []
    end
  end

  describe "get_table_changes/5" do
    test "returns change data feed", %{client: client} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta","version":10}}
      {"add":{"url":"https://example.com/added.parquet","version":8}}
      {"remove":{"url":"https://example.com/removed.parquet","version":9}}
      {"cdf":{"url":"https://example.com/changes.parquet","version":10}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        assert conn.request_path == "/shares/s/schemas/sc/tables/t/changes"
        assert conn.method == "GET"
        assert conn.query_string =~ "startingVersion=5"

        conn
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      {:ok, cdf} = DeltaShare.get_table_changes(client, "s", "sc", "t", starting_version: 5)

      assert %ChangeDataFeed{} = cdf
      assert length(cdf.actions) == 3

      add_action = Enum.find(cdf.actions, &(&1.type == :add))
      assert add_action.url == "https://example.com/added.parquet"
      assert add_action.version == 8

      remove_action = Enum.find(cdf.actions, &(&1.type == :remove))
      assert remove_action.url == "https://example.com/removed.parquet"

      cdf_action = Enum.find(cdf.actions, &(&1.type == :cdf))
      assert cdf_action.url == "https://example.com/changes.parquet"
    end

    test "supports all CDF parameters", %{client: client} do
      Req.Test.stub(:delta_share, fn conn ->
        assert conn.query_string =~ "startingVersion=0"
        assert conn.query_string =~ "endingVersion=10"
        assert conn.query_string =~ "includeHistoricalMetadata=true"

        conn
        |> Plug.Conn.send_resp(200, ~s({"protocol":{}}))
      end)

      {:ok, _} =
        DeltaShare.get_table_changes(client, "s", "sc", "t",
          starting_version: 0,
          ending_version: 10,
          include_historical_metadata: true
        )
    end
  end

  describe "EndStreamAction parsing" do
    test "parses end stream action in snapshot", %{client: client} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta"}}
      {"file":{"url":"https://example.com/file.parquet"}}
      {"endStreamAction":{"refreshToken":"token123","nextPageToken":"page2","minUrlExpirationTimestamp":1234567890,"errorMessage":null}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      {:ok, snapshot} = DeltaShare.get_table_snapshot(client, "s", "sc", "t")

      assert snapshot.end_stream_action != nil
      assert snapshot.end_stream_action.refresh_token == "token123"
      assert snapshot.end_stream_action.next_page_token == "page2"
      assert snapshot.end_stream_action.min_url_expiration_timestamp == 1_234_567_890
      assert snapshot.end_stream_action.error_message == nil
    end

    test "raises error when endStreamAction contains errorMessage in snapshot", %{client: client} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta"}}
      {"file":{"url":"https://example.com/file.parquet"}}
      {"endStreamAction":{"errorMessage":"Server error occurred"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      assert_raise Error, ~r/Server error occurred/, fn ->
        DeltaShare.get_table_snapshot(client, "s", "sc", "t")
      end
    end

    test "raises error when endStreamAction contains errorMessage in CDF", %{client: client} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta"}}
      {"add":{"url":"https://example.com/file.parquet"}}
      {"endStreamAction":{"errorMessage":"CDF query failed"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      assert_raise Error, ~r/CDF query failed/, fn ->
        DeltaShare.get_table_changes(client, "s", "sc", "t", starting_version: 0)
      end
    end

    test "raises error when endStreamAction contains errorMessage in metadata", %{client: client} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta"}}
      {"endStreamAction":{"errorMessage":"Metadata unavailable"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      assert_raise Error, ~r/Metadata unavailable/, fn ->
        DeltaShare.get_table_metadata(client, "s", "sc", "t")
      end
    end
  end

  describe "Delta-Table-Version header propagation" do
    test "get_table_snapshot populates version from Delta-Table-Version header", %{client: client} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta-123"}}
      {"file":{"url":"https://example.com/file.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_header("delta-table-version", "42")
        |> Plug.Conn.put_resp_content_type("application/x-ndjson")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      {:ok, snapshot} = DeltaShare.get_table_snapshot(client, "s", "sc", "t")

      # Version should come from header, not payload
      assert snapshot.version == 42
    end

    test "get_table_metadata populates version from Delta-Table-Version header", %{client: client} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta-456","schemaString":"{\\"type\\":\\"struct\\"}"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_header("delta-table-version", "100")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      {:ok, snapshot} = DeltaShare.get_table_metadata(client, "s", "sc", "t")

      assert snapshot.version == 100
      assert snapshot.metadata.id == "meta-456"
    end

    test "query_table populates version from Delta-Table-Version header", %{client: client} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta"}}
      {"file":{"url":"https://example.com/file.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_header("delta-table-version", "55")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      {:ok, snapshot} = DeltaShare.query_table(client, "s", "sc", "t")

      assert snapshot.version == 55
    end

    test "get_table_changes populates version from Delta-Table-Version header", %{client: client} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta"}}
      {"add":{"url":"https://example.com/added.parquet"}}
      {"cdf":{"url":"https://example.com/changes.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_header("delta-table-version", "77")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      {:ok, cdf} = DeltaShare.get_table_changes(client, "s", "sc", "t", starting_version: 0)

      assert cdf.version == 77
    end

    test "header version takes precedence over metadata payload version", %{client: client} do
      # Some servers may include version in metadata payload, but header is authoritative
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta","version":10}}
      {"file":{"url":"https://example.com/file.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_header("delta-table-version", "99")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      {:ok, snapshot} = DeltaShare.get_table_snapshot(client, "s", "sc", "t")

      # Header version (99) should take precedence over payload version (10)
      assert snapshot.version == 99
    end

    test "uses payload version as fallback when header missing (legacy servers)", %{
      client: client
    } do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta","version":15}}
      {"file":{"url":"https://example.com/file.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        # No Delta-Table-Version header
        Plug.Conn.send_resp(conn, 200, ndjson)
      end)

      {:ok, snapshot} = DeltaShare.get_table_snapshot(client, "s", "sc", "t")

      # Should fall back to payload version
      assert snapshot.version == 15
    end

    test "version is nil when neither header nor payload provide it", %{client: client} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta"}}
      {"file":{"url":"https://example.com/file.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        # No header, no version in metadata
        Plug.Conn.send_resp(conn, 200, ndjson)
      end)

      {:ok, snapshot} = DeltaShare.get_table_snapshot(client, "s", "sc", "t")

      # This is a protocol violation by the server, but client shouldn't crash
      assert snapshot.version == nil
    end

    test "version header works with time-travel queries", %{client: client} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta"}}
      {"file":{"url":"https://example.com/file.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        # Verify time-travel version parameter in request body
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        decoded = Jason.decode!(body)
        assert decoded["version"] == 50

        # Response header shows the actual version returned (should match request)
        conn
        |> Plug.Conn.put_resp_header("delta-table-version", "50")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      {:ok, snapshot} = DeltaShare.get_table_snapshot(client, "s", "sc", "t", version: 50)

      assert snapshot.version == 50
    end

    test "version header works with timestamp queries", %{client: client} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta"}}
      {"file":{"url":"https://example.com/file.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        decoded = Jason.decode!(body)
        assert decoded["timestamp"] == "2024-01-01T00:00:00Z"

        # Server returns the version corresponding to that timestamp
        conn
        |> Plug.Conn.put_resp_header("delta-table-version", "35")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      {:ok, snapshot} =
        DeltaShare.get_table_snapshot(client, "s", "sc", "t", timestamp: "2024-01-01T00:00:00Z")

      assert snapshot.version == 35
    end
  end
end
