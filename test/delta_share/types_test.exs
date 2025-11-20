defmodule DeltaShare.TypesTest do
  use ExUnit.Case, async: true

  alias DeltaShare.Error
  alias DeltaShare.Types.{EndStreamAction, File, Metadata, Protocol, Schema, Share, Table}

  describe "Share.from_map/1" do
    test "creates share from map with all fields" do
      map = %{"name" => "my_share", "id" => "share-123"}
      share = Share.from_map(map)

      assert %Share{} = share
      assert share.name == "my_share"
      assert share.id == "share-123"
    end

    test "creates share from map with only required fields" do
      map = %{"name" => "my_share"}
      share = Share.from_map(map)

      assert share.name == "my_share"
      assert share.id == nil
    end
  end

  describe "Schema.from_map/2" do
    test "creates schema from map" do
      map = %{"name" => "public"}
      schema = Schema.from_map(map, "my_share")

      assert %Schema{} = schema
      assert schema.name == "public"
      assert schema.share == "my_share"
    end
  end

  describe "Table.from_map/1" do
    test "creates table from map with all fields" do
      map = %{
        "name" => "events",
        "schema" => "public",
        "share" => "my_share",
        "shareId" => "share-123",
        "id" => "table-456"
      }

      table = Table.from_map(map)

      assert %Table{} = table
      assert table.name == "events"
      assert table.schema == "public"
      assert table.share == "my_share"
      assert table.share_id == "share-123"
      assert table.id == "table-456"
    end

    test "creates table from map with only required fields" do
      map = %{
        "name" => "events",
        "schema" => "public",
        "share" => "my_share"
      }

      table = Table.from_map(map)

      assert table.name == "events"
      assert table.share_id == nil
      assert table.id == nil
    end
  end

  describe "File.from_map/1" do
    test "creates file from map with all fields" do
      stats_json = Jason.encode!(%{"numRecords" => 100, "minValues" => %{}, "maxValues" => %{}})

      map = %{
        "url" => "https://storage.example.com/file.parquet?token=abc",
        "id" => "file-789",
        "size" => 12_345,
        "stats" => stats_json,
        "partitionValues" => %{"date" => "2024-01-01"},
        "timestamp" => 1_704_067_200_000,
        "version" => 5,
        "expirationTimestamp" => 1_704_153_600_000
      }

      file = File.from_map(map)

      assert %File{} = file
      assert file.url == "https://storage.example.com/file.parquet?token=abc"
      assert file.id == "file-789"
      assert file.size == 12_345
      assert file.stats_raw == stats_json
      assert file.stats == %{"numRecords" => 100, "minValues" => %{}, "maxValues" => %{}}
      assert file.partition_values == %{"date" => "2024-01-01"}
      assert file.timestamp == 1_704_067_200_000
      assert file.version == 5
      assert file.expiration_timestamp == 1_704_153_600_000
    end

    test "creates file from map with only url" do
      map = %{"url" => "https://storage.example.com/file.parquet"}
      file = File.from_map(map)

      assert file.url == "https://storage.example.com/file.parquet"
      assert file.stats == nil
      assert file.stats_raw == nil
    end

    test "handles stats as already-parsed map" do
      map = %{
        "url" => "https://example.com/file.parquet",
        "stats" => %{"numRecords" => 50}
      }

      file = File.from_map(map)
      assert file.stats == %{"numRecords" => 50}
    end

    test "handles null stats field" do
      map = %{
        "url" => "https://example.com/file.parquet",
        "stats" => nil
      }

      file = File.from_map(map)
      assert file.stats == nil
      assert file.stats_raw == nil
    end

    test "handles empty stats object" do
      map = %{
        "url" => "https://example.com/file.parquet",
        "stats" => %{}
      }

      file = File.from_map(map)
      assert file.stats == %{}
    end

    test "handles malformed stats JSON string" do
      map = %{
        "url" => "https://example.com/file.parquet",
        "stats" => "not valid json"
      }

      assert_raise Jason.DecodeError, fn ->
        File.from_map(map)
      end
    end
  end

  describe "Protocol.from_map/1" do
    test "creates protocol from map" do
      map = %{"minReaderVersion" => 1}
      protocol = Protocol.from_map(map)

      assert %Protocol{} = protocol
      assert protocol.min_reader_version == 1
    end

    test "handles missing fields" do
      protocol = Protocol.from_map(%{})
      assert protocol.min_reader_version == nil
    end
  end

  describe "Metadata.from_map/1" do
    test "creates metadata from map with all fields" do
      map = %{
        "id" => "meta-123",
        "name" => "events",
        "description" => "Event log table",
        "format" => %{"provider" => "parquet"},
        "schemaString" => ~s({"type":"struct","fields":[]}),
        "partitionColumns" => ["date"],
        "configuration" => %{},
        "version" => 10,
        "size" => 1_000_000,
        "numFiles" => 25
      }

      metadata = Metadata.from_map(map)

      assert %Metadata{} = metadata
      assert metadata.id == "meta-123"
      assert metadata.name == "events"
      assert metadata.description == "Event log table"
      assert metadata.format == %{"provider" => "parquet"}
      assert metadata.schema_string == ~s({"type":"struct","fields":[]})
      assert metadata.partition_columns == ["date"]
      assert metadata.version == 10
      assert metadata.size == 1_000_000
      assert metadata.num_files == 25
    end
  end

  describe "EndStreamAction.check_for_error!/1" do
    test "returns :ok when nil" do
      assert EndStreamAction.check_for_error!(nil) == :ok
    end

    test "returns :ok when error_message is nil" do
      end_action = %EndStreamAction{
        refresh_token: "token",
        next_page_token: nil,
        min_url_expiration_timestamp: nil,
        error_message: nil
      }

      assert EndStreamAction.check_for_error!(end_action) == :ok
    end

    test "raises Error when error_message is present" do
      end_action = %EndStreamAction{
        refresh_token: nil,
        next_page_token: nil,
        min_url_expiration_timestamp: nil,
        error_message: "Server encountered an error"
      }

      assert_raise Error, fn ->
        EndStreamAction.check_for_error!(end_action)
      end
    end

    test "raised Error has correct fields" do
      end_action = %EndStreamAction{
        error_message: "Test error message"
      }

      try do
        EndStreamAction.check_for_error!(end_action)
        flunk("Expected Error to be raised")
      rescue
        e in Error ->
          assert e.message == "Test error message"
          assert e.code == "STREAM_ERROR"
          assert e.status == nil
      end
    end
  end
end
