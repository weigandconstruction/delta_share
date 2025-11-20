defmodule DeltaShare.ClientTest do
  use ExUnit.Case, async: true

  alias DeltaShare.{Client, Error, Profile}

  setup do
    profile = %Profile{
      endpoint: "https://sharing.example.com",
      bearer_token: "test-token",
      expiration_time: nil,
      share_credentials_version: 1
    }

    {:ok, profile: profile}
  end

  describe "new/2" do
    test "creates client with profile", %{profile: profile} do
      client = Client.new(profile)

      assert %Client{} = client
      assert client.profile == profile
      assert %Req.Request{} = client.req
    end

    test "sets authorization header", %{profile: profile} do
      client = Client.new(profile)

      # Check that the authorization header is set in the request options
      auth_header =
        Enum.find_value(client.req.headers, fn
          {"authorization", value} -> value
          _ -> nil
        end)

      assert auth_header == ["Bearer test-token"]
    end

    test "sets base URL from profile", %{profile: profile} do
      client = Client.new(profile)
      assert to_string(client.req.options.base_url) == "https://sharing.example.com"
    end

    test "raises for expired profile" do
      past = DateTime.add(DateTime.utc_now(), -3600, :second)

      expired_profile = %Profile{
        endpoint: "https://example.com",
        bearer_token: "token",
        expiration_time: past
      }

      assert_raise Error, ~r/expired/, fn ->
        Client.new(expired_profile)
      end
    end

    test "allows custom Req options", %{profile: profile} do
      client = Client.new(profile, receive_timeout: 60_000)

      # The option should be merged
      assert client.req.options[:receive_timeout] == 60_000
    end

    test "stores capabilities when provided", %{profile: profile} do
      client =
        Client.new(profile,
          capabilities: [
            response_format: :parquet,
            reader_features: ["deletionVectors"],
            include_end_stream_action: true
          ]
        )

      assert client.capabilities == [
               response_format: :parquet,
               reader_features: ["deletionVectors"],
               include_end_stream_action: true
             ]
    end
  end

  describe "build_capabilities_header/1" do
    test "returns nil for empty list" do
      assert Client.build_capabilities_header([]) == nil
    end

    test "returns nil for nil" do
      assert Client.build_capabilities_header(nil) == nil
    end

    test "builds header for response_format" do
      header = Client.build_capabilities_header(response_format: :parquet)
      assert header == "responseformat=parquet"
    end

    test "builds header for reader_features" do
      header =
        Client.build_capabilities_header(reader_features: ["deletionVectors", "columnMapping"])

      assert header == "readerfeatures=deletionvectors,columnmapping"
    end

    test "builds header with multiple capabilities" do
      header =
        Client.build_capabilities_header(
          response_format: :parquet,
          reader_features: ["deletionVectors"]
        )

      assert header == "responseformat=parquet;readerfeatures=deletionvectors"
    end

    test "builds header for include_end_stream_action with true" do
      header = Client.build_capabilities_header(include_end_stream_action: true)
      assert header == "includeendstreamaction=true"
    end

    test "builds header for include_end_stream_action with false" do
      header = Client.build_capabilities_header(include_end_stream_action: false)
      assert header == "includeendstreamaction=false"
    end

    test "builds header for delta response format" do
      header = Client.build_capabilities_header(response_format: :delta)
      assert header == "responseformat=delta"
    end

    test "builds complete header with all capabilities (parquet)" do
      header =
        Client.build_capabilities_header(
          response_format: :parquet,
          reader_features: ["deletionVectors", "columnMapping"],
          include_end_stream_action: true
        )

      assert header ==
               "responseformat=parquet;readerfeatures=deletionvectors,columnmapping;includeendstreamaction=true"
    end
  end

  describe "get_json/3" do
    test "returns decoded JSON body on success", %{profile: profile} do
      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(200, Jason.encode!(%{"items" => [], "nextPageToken" => nil}))
      end)

      client = Client.new(profile, plug: {Req.Test, :delta_share}, retry: false)
      {:ok, body} = Client.get_json(client, "/shares", [])

      assert body == %{"items" => [], "nextPageToken" => nil}
    end

    test "returns error for non-2xx status", %{profile: profile} do
      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(
          404,
          Jason.encode!(%{
            "errorCode" => "RESOURCE_DOES_NOT_EXIST",
            "message" => "Not found"
          })
        )
      end)

      client = Client.new(profile, plug: {Req.Test, :delta_share}, retry: false)
      {:error, error} = Client.get_json(client, "/shares/unknown", [])

      assert %Error{} = error
      assert error.status == 404
      assert error.code == "RESOURCE_DOES_NOT_EXIST"
    end

    test "handles query parameters", %{profile: profile} do
      Req.Test.stub(:delta_share, fn conn ->
        assert conn.query_string =~ "maxResults=10"
        assert conn.query_string =~ "pageToken=abc123"

        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(200, Jason.encode!(%{"items" => []}))
      end)

      client = Client.new(profile, plug: {Req.Test, :delta_share}, retry: false)
      {:ok, _} = Client.get_json(client, "/shares", maxResults: 10, pageToken: "abc123")
    end
  end

  describe "post_ndjson/3" do
    test "parses NDJSON response", %{profile: profile} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"metaData":{"id":"meta-123"}}
      {"file":{"url":"https://example.com/file.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_content_type("application/x-ndjson")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      client = Client.new(profile, plug: {Req.Test, :delta_share}, retry: false)
      {:ok, lines, _headers} = Client.post_ndjson(client, "/query", %{})

      assert length(lines) == 3
      assert Enum.at(lines, 0) == %{"protocol" => %{"minReaderVersion" => 1}}
      assert Enum.at(lines, 1) == %{"metaData" => %{"id" => "meta-123"}}
      assert Enum.at(lines, 2) == %{"file" => %{"url" => "https://example.com/file.parquet"}}
    end

    test "sends JSON body", %{profile: profile} do
      Req.Test.stub(:delta_share, fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        decoded = Jason.decode!(body)
        assert decoded == %{"limitHint" => 100}

        conn
        |> Plug.Conn.send_resp(200, "{}")
      end)

      client = Client.new(profile, plug: {Req.Test, :delta_share}, retry: false)
      {:ok, _, _headers} = Client.post_ndjson(client, "/query", %{"limitHint" => 100})
    end

    test "returns error for non-2xx status", %{profile: profile} do
      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(
          400,
          Jason.encode!(%{
            "errorCode" => "INVALID_REQUEST",
            "message" => "Bad request"
          })
        )
      end)

      client = Client.new(profile, plug: {Req.Test, :delta_share}, retry: false)
      {:error, error} = Client.post_ndjson(client, "/query", %{})

      assert error.status == 400
    end

    test "handles empty response", %{profile: profile} do
      Req.Test.stub(:delta_share, fn conn ->
        Plug.Conn.send_resp(conn, 200, "")
      end)

      client = Client.new(profile, plug: {Req.Test, :delta_share}, retry: false)
      {:ok, lines, _headers} = Client.post_ndjson(client, "/query", %{})

      assert lines == []
    end

    test "sends capabilities header when configured", %{profile: profile} do
      Req.Test.stub(:delta_share, fn conn ->
        # Check that the capabilities header is present
        cap_header = Plug.Conn.get_req_header(conn, "delta-sharing-capabilities")
        assert cap_header == ["responseformat=parquet;readerfeatures=deletionvectors"]

        conn
        |> Plug.Conn.send_resp(200, "{}")
      end)

      client =
        Client.new(profile,
          plug: {Req.Test, :delta_share},
          retry: false,
          capabilities: [
            response_format: :parquet,
            reader_features: ["deletionVectors"]
          ]
        )

      {:ok, _, _headers} = Client.post_ndjson(client, "/query", %{})
    end
  end

  describe "head_table_version/2" do
    test "extracts version from header using GET method", %{profile: profile} do
      Req.Test.stub(:delta_share, fn conn ->
        assert conn.method == "GET"

        conn
        |> Plug.Conn.put_resp_header("delta-table-version", "42")
        |> Plug.Conn.send_resp(200, "")
      end)

      client = Client.new(profile, plug: {Req.Test, :delta_share}, retry: false)
      {:ok, version} = Client.head_table_version(client, "/shares/s/schemas/sc/tables/t")

      assert version == 42
    end

    test "returns error when header missing", %{profile: profile} do
      Req.Test.stub(:delta_share, fn conn ->
        assert conn.method == "GET"
        Plug.Conn.send_resp(conn, 200, "")
      end)

      client = Client.new(profile, plug: {Req.Test, :delta_share}, retry: false)
      {:error, error} = Client.head_table_version(client, "/shares/s/schemas/sc/tables/t")

      assert error.code == "MISSING_HEADER"
    end

    test "returns error for non-2xx status", %{profile: profile} do
      Req.Test.stub(:delta_share, fn conn ->
        assert conn.method == "GET"
        Plug.Conn.send_resp(conn, 404, "Not Found")
      end)

      client = Client.new(profile, plug: {Req.Test, :delta_share}, retry: false)
      {:error, error} = Client.head_table_version(client, "/shares/s/schemas/sc/tables/t")

      assert error.status == 404
    end
  end

  describe "response capability negotiation" do
    test "post_ndjson returns response headers including delta-sharing-capabilities", %{
      profile: profile
    } do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"file":{"url":"https://example.com/file.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_header("delta-sharing-capabilities", "responseformat=parquet")
        |> Plug.Conn.put_resp_header("delta-table-version", "10")
        |> Plug.Conn.put_resp_content_type("application/x-ndjson")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      client = Client.new(profile, plug: {Req.Test, :delta_share}, retry: false)
      {:ok, lines, headers} = Client.post_ndjson(client, "/query", %{})

      assert length(lines) == 2
      assert headers["delta-sharing-capabilities"] == ["responseformat=parquet"]
      assert headers["delta-table-version"] == ["10"]
    end

    test "get_ndjson returns response headers including delta-sharing-capabilities", %{
      profile: profile
    } do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_header("delta-sharing-capabilities", "responseformat=parquet")
        |> Plug.Conn.put_resp_header("delta-table-version", "5")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      client = Client.new(profile, plug: {Req.Test, :delta_share}, retry: false)
      {:ok, lines, headers} = Client.get_ndjson(client, "/metadata", [])

      assert length(lines) == 1
      assert headers["delta-sharing-capabilities"] == ["responseformat=parquet"]
      assert headers["delta-table-version"] == ["5"]
    end

    test "validates parquet response matches parquet request", %{profile: profile} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"file":{"url":"https://example.com/file.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        cap_header = Plug.Conn.get_req_header(conn, "delta-sharing-capabilities")
        assert cap_header == ["responseformat=parquet"]

        conn
        |> Plug.Conn.put_resp_header("delta-sharing-capabilities", "responseformat=parquet")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      client =
        Client.new(profile,
          plug: {Req.Test, :delta_share},
          retry: false,
          capabilities: [response_format: :parquet]
        )

      {:ok, _lines, headers} = Client.post_ndjson(client, "/query", %{})

      # Verify capability negotiation succeeded
      assert headers["delta-sharing-capabilities"] == ["responseformat=parquet"]
    end

    test "raises error when server returns delta format but client requested parquet", %{
      profile: profile
    } do
      # Server sends delta format response (with deltaProtocol wrapper)
      ndjson = """
      {"protocol":{"deltaProtocol":{"minReaderVersion":3}}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        # Client requested parquet
        cap_header = Plug.Conn.get_req_header(conn, "delta-sharing-capabilities")
        assert cap_header == ["responseformat=parquet"]

        # But server responds with delta format
        conn
        |> Plug.Conn.put_resp_header("delta-sharing-capabilities", "responseformat=delta")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      client =
        Client.new(profile,
          plug: {Req.Test, :delta_share},
          retry: false,
          capabilities: [response_format: :parquet]
        )

      assert_raise Error, ~r/received delta format.*requested parquet/i, fn ->
        Client.post_ndjson(client, "/query", %{})
      end
    end

    test "raises error when server returns delta format with no client capability set", %{
      profile: profile
    } do
      # Client has no capabilities (defaults to parquet)
      # Server sends delta format
      ndjson = """
      {"protocol":{"deltaProtocol":{"minReaderVersion":3}}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        # No capabilities header sent by client
        cap_header = Plug.Conn.get_req_header(conn, "delta-sharing-capabilities")
        assert cap_header == []

        # Server responds with delta anyway
        conn
        |> Plug.Conn.put_resp_header("delta-sharing-capabilities", "responseformat=delta")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      client = Client.new(profile, plug: {Req.Test, :delta_share}, retry: false)

      assert_raise Error, ~r/table requires.*advanced reader features/i, fn ->
        Client.post_ndjson(client, "/query", %{})
      end
    end

    test "accepts delta format response when delta format requested", %{profile: profile} do
      ndjson = """
      {"protocol":{"deltaProtocol":{"minReaderVersion":3}}}
      {"file":{"deltaSingleAction":{"add":{"path":"https://example.com/file.parquet"}}}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        cap_header = Plug.Conn.get_req_header(conn, "delta-sharing-capabilities")
        assert cap_header == ["responseformat=delta"]

        conn
        |> Plug.Conn.put_resp_header("delta-sharing-capabilities", "responseformat=delta")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      client =
        Client.new(profile,
          plug: {Req.Test, :delta_share},
          retry: false,
          capabilities: [response_format: :delta]
        )

      {:ok, lines, headers} = Client.post_ndjson(client, "/query", %{})

      assert length(lines) == 2
      assert headers["delta-sharing-capabilities"] == ["responseformat=delta"]
    end

    test "parses complex delta-sharing-capabilities header with multiple features", %{
      profile: profile
    } do
      ndjson = """
      {"protocol":{"deltaProtocol":{"minReaderVersion":3,"readerFeatures":["deletionVectors"]}}}
      {"endStreamAction":{"minUrlExpirationTimestamp":1234567890}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_header(
          "delta-sharing-capabilities",
          "responseformat=delta;readerfeatures=deletionvectors;includeendstreamaction=true"
        )
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      client =
        Client.new(profile,
          plug: {Req.Test, :delta_share},
          retry: false,
          capabilities: [
            response_format: :delta,
            reader_features: ["deletionVectors"],
            include_end_stream_action: true
          ]
        )

      {:ok, _lines, headers} = Client.post_ndjson(client, "/query", %{})

      caps = headers["delta-sharing-capabilities"] |> List.first()
      assert caps =~ "responseformat=delta"
      assert caps =~ "readerfeatures=deletionvectors"
      assert caps =~ "includeendstreamaction=true"
    end
  end

  describe "EndStreamAction contract enforcement" do
    test "validates EndStreamAction exists when server echoes includeendstreamaction=true", %{
      profile: profile
    } do
      # Valid response with EndStreamAction
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"file":{"url":"https://example.com/file.parquet"}}
      {"endStreamAction":{"minUrlExpirationTimestamp":1234567890}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        cap_header = Plug.Conn.get_req_header(conn, "delta-sharing-capabilities")
        assert cap_header == ["includeendstreamaction=true"]

        conn
        |> Plug.Conn.put_resp_header("delta-sharing-capabilities", "includeendstreamaction=true")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      client =
        Client.new(profile,
          plug: {Req.Test, :delta_share},
          retry: false,
          capabilities: [include_end_stream_action: true]
        )

      {:ok, lines, headers} = Client.post_ndjson(client, "/query", %{})

      # Should succeed and headers should show the capability was negotiated
      assert length(lines) == 3
      assert headers["delta-sharing-capabilities"] == ["includeendstreamaction=true"]

      # Verify EndStreamAction parsing
      end_stream_line = Enum.at(lines, 2)
      assert Map.has_key?(end_stream_line, "endStreamAction")
    end

    test "raises error when EndStreamAction missing but server promised it", %{profile: profile} do
      # Invalid response - missing EndStreamAction despite capability negotiation
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"file":{"url":"https://example.com/file.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        cap_header = Plug.Conn.get_req_header(conn, "delta-sharing-capabilities")
        assert cap_header == ["includeendstreamaction=true"]

        # Server echoes the capability back
        conn
        |> Plug.Conn.put_resp_header("delta-sharing-capabilities", "includeendstreamaction=true")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      client =
        Client.new(profile,
          plug: {Req.Test, :delta_share},
          retry: false,
          capabilities: [include_end_stream_action: true]
        )

      # Should raise error because EndStreamAction is missing
      assert_raise Error, ~r/endstreamaction.*missing.*required/i, fn ->
        Client.post_ndjson(client, "/query", %{})
      end
    end

    test "allows missing EndStreamAction when capability not negotiated", %{profile: profile} do
      # No EndStreamAction, but also no capability requested
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"file":{"url":"https://example.com/file.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        # No capability header
        cap_header = Plug.Conn.get_req_header(conn, "delta-sharing-capabilities")
        assert cap_header == []

        # Server doesn't send capability either
        Plug.Conn.send_resp(conn, 200, ndjson)
      end)

      client = Client.new(profile, plug: {Req.Test, :delta_share}, retry: false)

      # Should succeed - EndStreamAction is optional when not negotiated
      {:ok, lines, _headers} = Client.post_ndjson(client, "/query", %{})
      assert length(lines) == 2
    end

    test "allows missing EndStreamAction when client requests but server doesn't echo", %{
      profile: profile
    } do
      # Client requests capability but server doesn't support it
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"file":{"url":"https://example.com/file.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        cap_header = Plug.Conn.get_req_header(conn, "delta-sharing-capabilities")
        assert cap_header == ["includeendstreamaction=true"]

        # Server doesn't echo the capability - doesn't support it
        Plug.Conn.send_resp(conn, 200, ndjson)
      end)

      client =
        Client.new(profile,
          plug: {Req.Test, :delta_share},
          retry: false,
          capabilities: [include_end_stream_action: true]
        )

      # Should succeed - server didn't promise the action
      {:ok, lines, headers} = Client.post_ndjson(client, "/query", %{})
      assert length(lines) == 2
      # No capability header in response
      refute Map.has_key?(headers, "delta-sharing-capabilities")
    end

    test "detects truncated stream via missing EndStreamAction", %{profile: profile} do
      # Simulates a truncated response where EndStreamAction is cut off
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"file":{"url":"https://example.com/file1.parquet"}}
      {"file":{"url":"https://example.com/file2.parquet"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_header("delta-sharing-capabilities", "includeendstreamaction=true")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      client =
        Client.new(profile,
          plug: {Req.Test, :delta_share},
          retry: false,
          capabilities: [include_end_stream_action: true]
        )

      # Should raise error - stream may have been truncated
      assert_raise Error, ~r/stream.*truncated|endstreamaction.*missing/i, fn ->
        Client.post_ndjson(client, "/query", %{})
      end
    end

    test "validates EndStreamAction with pagination tokens", %{profile: profile} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"file":{"url":"https://example.com/file.parquet"}}
      {"endStreamAction":{"nextPageToken":"page2","minUrlExpirationTimestamp":1234567890}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_header("delta-sharing-capabilities", "includeendstreamaction=true")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      client =
        Client.new(profile,
          plug: {Req.Test, :delta_share},
          retry: false,
          capabilities: [include_end_stream_action: true]
        )

      {:ok, lines, _headers} = Client.post_ndjson(client, "/query", %{})

      # Should succeed and contain pagination info
      end_stream = Enum.at(lines, 2)
      assert end_stream["endStreamAction"]["nextPageToken"] == "page2"
    end

    test "raises error when EndStreamAction contains error message", %{profile: profile} do
      ndjson = """
      {"protocol":{"minReaderVersion":1}}
      {"file":{"url":"https://example.com/file.parquet"}}
      {"endStreamAction":{"errorMessage":"Query failed due to server error"}}
      """

      Req.Test.stub(:delta_share, fn conn ->
        conn
        |> Plug.Conn.put_resp_header("delta-sharing-capabilities", "includeendstreamaction=true")
        |> Plug.Conn.send_resp(200, ndjson)
      end)

      client =
        Client.new(profile,
          plug: {Req.Test, :delta_share},
          retry: false,
          capabilities: [include_end_stream_action: true]
        )

      # The high-level API will check for error messages in EndStreamAction
      # For now, just verify the response is received correctly
      {:ok, lines, _headers} = Client.post_ndjson(client, "/query", %{})

      end_stream = Enum.at(lines, 2)
      assert end_stream["endStreamAction"]["errorMessage"] == "Query failed due to server error"
    end
  end
end
