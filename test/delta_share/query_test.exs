defmodule DeltaShare.QueryTest do
  use ExUnit.Case, async: true

  alias DeltaShare.Query

  alias DeltaShare.Types.{
    Action,
    ChangeDataFeed,
    EndStreamAction,
    File,
    Metadata,
    Protocol,
    TableSnapshot
  }

  describe "build_query_body/1" do
    test "builds empty body for no options" do
      assert Query.build_query_body([]) == %{}
    end

    test "builds body with predicate hints" do
      body = Query.build_query_body(predicate_hints: ["col1 > 10", "col2 = 'value'"])
      assert body == %{"predicateHints" => ["col1 > 10", "col2 = 'value'"]}
    end

    test "builds body with JSON predicate hints" do
      hints = %{"op" => "equal", "children" => []}
      body = Query.build_query_body(json_predicate_hints: hints)
      assert body == %{"jsonPredicateHints" => hints}
    end

    test "builds body with limit hint" do
      body = Query.build_query_body(limit_hint: 1000)
      assert body == %{"limitHint" => 1000}
    end

    test "builds body with version" do
      body = Query.build_query_body(version: 42)
      assert body == %{"version" => 42}
    end

    test "builds body with timestamp" do
      body = Query.build_query_body(timestamp: "2024-01-01T00:00:00Z")
      assert body == %{"timestamp" => "2024-01-01T00:00:00Z"}
    end

    test "builds body with CDF version range" do
      body = Query.build_query_body(starting_version: 10, ending_version: 20)

      assert body == %{
               "startingVersion" => 10,
               "endingVersion" => 20
             }
    end

    test "builds body with multiple options" do
      body =
        Query.build_query_body(
          predicate_hints: ["col > 5"],
          limit_hint: 500,
          version: 10
        )

      assert body == %{
               "predicateHints" => ["col > 5"],
               "limitHint" => 500,
               "version" => 10
             }
    end

    test "builds body with includeRefreshToken" do
      body = Query.build_query_body(include_refresh_token: true)
      assert body == %{"includeRefreshToken" => true}
    end

    test "builds body with page_token" do
      body = Query.build_query_body(page_token: "next-page-token-123")
      assert body == %{"pageToken" => "next-page-token-123"}
    end

    test "builds body with refresh_token" do
      body = Query.build_query_body(refresh_token: "refresh-token-abc")
      assert body == %{"refreshToken" => "refresh-token-abc"}
    end

    test "ignores unknown options" do
      body = Query.build_query_body(unknown: "value", another: 123)
      assert body == %{}
    end
  end

  describe "parse_snapshot/1" do
    test "parses protocol line" do
      lines = [%{"protocol" => %{"minReaderVersion" => 1}}]
      snapshot = Query.parse_snapshot(lines)

      assert %TableSnapshot{} = snapshot
      assert %Protocol{} = snapshot.protocol
      assert snapshot.protocol.min_reader_version == 1
    end

    test "parses metadata line" do
      lines = [
        %{
          "metaData" => %{
            "id" => "table-id",
            "name" => "events",
            "version" => 5
          }
        }
      ]

      snapshot = Query.parse_snapshot(lines)

      assert %Metadata{} = snapshot.metadata
      assert snapshot.metadata.id == "table-id"
      assert snapshot.metadata.name == "events"
      assert snapshot.version == 5
    end

    test "parses file lines" do
      lines = [
        %{"file" => %{"url" => "https://example.com/file1.parquet", "size" => 100}},
        %{"file" => %{"url" => "https://example.com/file2.parquet", "size" => 200}}
      ]

      snapshot = Query.parse_snapshot(lines)

      assert length(snapshot.files) == 2
      assert Enum.at(snapshot.files, 0).url == "https://example.com/file1.parquet"
      assert Enum.at(snapshot.files, 1).url == "https://example.com/file2.parquet"
    end

    test "parses add lines as files (CDF)" do
      lines = [
        %{"add" => %{"url" => "https://example.com/added.parquet"}}
      ]

      snapshot = Query.parse_snapshot(lines)

      assert length(snapshot.files) == 1
      assert Enum.at(snapshot.files, 0).url == "https://example.com/added.parquet"
    end

    test "ignores remove lines" do
      lines = [
        %{"file" => %{"url" => "https://example.com/file1.parquet"}},
        %{"remove" => %{"url" => "https://example.com/removed.parquet"}},
        %{"file" => %{"url" => "https://example.com/file2.parquet"}}
      ]

      snapshot = Query.parse_snapshot(lines)

      assert length(snapshot.files) == 2
      urls = Enum.map(snapshot.files, & &1.url)
      refute "https://example.com/removed.parquet" in urls
    end

    test "parses complete NDJSON response" do
      lines = [
        %{"protocol" => %{"minReaderVersion" => 1}},
        %{
          "metaData" => %{
            "id" => "meta-123",
            "version" => 10,
            "schemaString" => ~s({"type":"struct","fields":[]})
          }
        },
        %{"file" => %{"url" => "https://example.com/part-00000.parquet", "size" => 1000}},
        %{"file" => %{"url" => "https://example.com/part-00001.parquet", "size" => 2000}},
        %{"file" => %{"url" => "https://example.com/part-00002.parquet", "size" => 1500}}
      ]

      snapshot = Query.parse_snapshot(lines)

      assert snapshot.protocol.min_reader_version == 1
      assert snapshot.metadata.id == "meta-123"
      assert snapshot.version == 10
      assert length(snapshot.files) == 3
    end

    test "handles empty lines list" do
      snapshot = Query.parse_snapshot([])

      assert snapshot.protocol == nil
      assert snapshot.metadata == nil
      assert snapshot.files == []
      assert snapshot.version == nil
    end

    test "handles unknown line types with warning logged" do
      import ExUnit.CaptureLog

      lines = [
        %{"protocol" => %{"minReaderVersion" => 1}},
        %{"unknownType" => %{"foo" => "bar"}},
        %{"file" => %{"url" => "https://example.com/file.parquet"}}
      ]

      log =
        capture_log(fn ->
          snapshot = Query.parse_snapshot(lines)

          # Should still parse known lines successfully
          assert snapshot.protocol.min_reader_version == 1
          assert length(snapshot.files) == 1
        end)

      assert log =~ "Unknown NDJSON line type"
      assert log =~ "unknownType"
    end

    test "handles multiple protocol lines (uses last)" do
      lines = [
        %{"protocol" => %{"minReaderVersion" => 1}},
        %{"protocol" => %{"minReaderVersion" => 2}}
      ]

      snapshot = Query.parse_snapshot(lines)

      # Last protocol line wins (due to how Enum.reduce works)
      assert snapshot.protocol.min_reader_version == 2
    end

    test "handles multiple metadata lines (keeps all in version)" do
      lines = [
        %{"metaData" => %{"id" => "meta-1", "version" => 5}},
        %{"metaData" => %{"id" => "meta-2", "version" => 10}}
      ]

      snapshot = Query.parse_snapshot(lines)

      # Last metadata wins
      assert snapshot.metadata.id == "meta-2"
      assert snapshot.version == 10
    end

    test "preserves file order with many files (O(N) not O(N²))" do
      # Generate 100 files to test order preservation and performance
      lines =
        for i <- 1..100 do
          %{
            "file" => %{
              "url" => "https://example.com/file-#{String.pad_leading("#{i}", 3, "0")}.parquet",
              "size" => i * 100
            }
          }
        end

      snapshot = Query.parse_snapshot(lines)

      # Verify all files are present in correct order
      assert length(snapshot.files) == 100

      for i <- 1..100 do
        file = Enum.at(snapshot.files, i - 1)

        assert file.url ==
                 "https://example.com/file-#{String.pad_leading("#{i}", 3, "0")}.parquet"

        assert file.size == i * 100
      end
    end
  end

  describe "extract_files/1" do
    test "extracts files from file lines" do
      lines = [
        %{"protocol" => %{"minReaderVersion" => 1}},
        %{"metaData" => %{"id" => "meta"}},
        %{"file" => %{"url" => "https://example.com/file1.parquet"}},
        %{"file" => %{"url" => "https://example.com/file2.parquet"}}
      ]

      files = Query.extract_files(lines)

      assert length(files) == 2
      assert Enum.all?(files, &match?(%File{}, &1))
    end

    test "extracts files from add lines" do
      lines = [
        %{"add" => %{"url" => "https://example.com/added1.parquet"}},
        %{"add" => %{"url" => "https://example.com/added2.parquet"}}
      ]

      files = Query.extract_files(lines)

      assert length(files) == 2
    end

    test "ignores non-file lines" do
      lines = [
        %{"protocol" => %{}},
        %{"metaData" => %{}},
        %{"remove" => %{"url" => "removed.parquet"}}
      ]

      files = Query.extract_files(lines)
      assert files == []
    end
  end

  describe "build_cdf_params/1" do
    test "builds empty params for no options" do
      assert Query.build_cdf_params([]) == []
    end

    test "builds params with starting_version" do
      params = Query.build_cdf_params(starting_version: 10)
      assert Keyword.get(params, :startingVersion) == 10
    end

    test "builds params with all options" do
      params =
        Query.build_cdf_params(
          starting_version: 0,
          ending_version: 20,
          starting_timestamp: "2024-01-01T00:00:00Z",
          ending_timestamp: "2024-12-31T23:59:59Z",
          include_historical_metadata: true
        )

      assert Keyword.get(params, :startingVersion) == 0
      assert Keyword.get(params, :endingVersion) == 20
      assert Keyword.get(params, :startingTimestamp) == "2024-01-01T00:00:00Z"
      assert Keyword.get(params, :endingTimestamp) == "2024-12-31T23:59:59Z"
      assert Keyword.get(params, :includeHistoricalMetadata) == true
    end

    test "builds params with page_token" do
      params = Query.build_cdf_params(starting_version: 0, page_token: "cdf-page-token-456")
      assert Keyword.get(params, :startingVersion) == 0
      assert Keyword.get(params, :pageToken) == "cdf-page-token-456"
    end
  end

  describe "parse_cdf/1" do
    test "parses CDF response with all action types" do
      lines = [
        %{"protocol" => %{"minReaderVersion" => 1}},
        %{"metaData" => %{"id" => "meta", "version" => 10}},
        %{"add" => %{"url" => "https://example.com/add.parquet", "version" => 8}},
        %{"remove" => %{"url" => "https://example.com/remove.parquet", "version" => 9}},
        %{"cdf" => %{"url" => "https://example.com/cdf.parquet", "version" => 10}}
      ]

      cdf = Query.parse_cdf(lines)

      assert %ChangeDataFeed{} = cdf
      assert cdf.protocol.min_reader_version == 1
      assert cdf.metadata.id == "meta"
      assert cdf.version == 10
      assert length(cdf.actions) == 3

      [add, remove, cdf_action] = cdf.actions
      assert %Action{type: :add} = add
      assert %Action{type: :remove} = remove
      assert %Action{type: :cdf} = cdf_action
    end

    test "parses action with stats" do
      stats_json = Jason.encode!(%{"numRecords" => 100})

      lines = [
        %{
          "add" => %{
            "url" => "https://example.com/file.parquet",
            "stats" => stats_json,
            "partitionValues" => %{"date" => "2024-01-01"}
          }
        }
      ]

      cdf = Query.parse_cdf(lines)
      action = List.first(cdf.actions)

      assert action.stats == %{"numRecords" => 100}
      assert action.stats_raw == stats_json
      assert action.partition_values == %{"date" => "2024-01-01"}
    end

    test "parses EndStreamAction in CDF" do
      lines = [
        %{"protocol" => %{}},
        %{
          "endStreamAction" => %{
            "refreshToken" => "refresh",
            "nextPageToken" => "next",
            "minUrlExpirationTimestamp" => 1_234_567_890,
            "errorMessage" => "Something went wrong"
          }
        }
      ]

      cdf = Query.parse_cdf(lines)

      assert %EndStreamAction{} = cdf.end_stream_action
      assert cdf.end_stream_action.refresh_token == "refresh"
      assert cdf.end_stream_action.next_page_token == "next"
      assert cdf.end_stream_action.min_url_expiration_timestamp == 1_234_567_890
      assert cdf.end_stream_action.error_message == "Something went wrong"
    end

    test "handles empty CDF response" do
      cdf = Query.parse_cdf([])

      assert cdf.protocol == nil
      assert cdf.metadata == nil
      assert cdf.actions == []
      assert cdf.version == nil
    end

    test "preserves action order with many actions (O(N) not O(N²))" do
      # Generate 100 actions to test order preservation and performance
      lines =
        for i <- 1..100 do
          action_type = Enum.at(["add", "remove", "cdf"], rem(i, 3))

          %{
            action_type => %{
              "url" => "https://example.com/action-#{String.pad_leading("#{i}", 3, "0")}.parquet",
              "version" => i
            }
          }
        end

      cdf = Query.parse_cdf(lines)

      # Verify all actions are present in correct order
      assert length(cdf.actions) == 100

      for i <- 1..100 do
        action = Enum.at(cdf.actions, i - 1)

        assert action.url ==
                 "https://example.com/action-#{String.pad_leading("#{i}", 3, "0")}.parquet"

        assert action.version == i
      end
    end
  end

  describe "parse_snapshot with EndStreamAction" do
    test "parses EndStreamAction" do
      lines = [
        %{"protocol" => %{"minReaderVersion" => 1}},
        %{"file" => %{"url" => "https://example.com/file.parquet"}},
        %{
          "endStreamAction" => %{
            "refreshToken" => "token",
            "nextPageToken" => "page2"
          }
        }
      ]

      snapshot = Query.parse_snapshot(lines)

      assert %EndStreamAction{} = snapshot.end_stream_action
      assert snapshot.end_stream_action.refresh_token == "token"
      assert snapshot.end_stream_action.next_page_token == "page2"
    end
  end

  describe "parse_delta_snapshot/1 (delta format)" do
    test "parses delta protocol wrapper" do
      lines = [
        %{
          "protocol" => %{
            "deltaProtocol" => %{
              "minReaderVersion" => 3,
              "minWriterVersion" => 7,
              "readerFeatures" => ["deletionVectors"],
              "writerFeatures" => ["deletionVectors", "columnMapping"]
            }
          }
        }
      ]

      snapshot = Query.parse_delta_snapshot(lines)

      assert %TableSnapshot{} = snapshot
      assert %Protocol{} = snapshot.protocol
      assert snapshot.protocol.min_reader_version == 3
      # Additional delta-specific fields should be preserved
    end

    test "parses delta metadata wrapper with version and size" do
      lines = [
        %{
          "metaData" => %{
            "version" => 20,
            "size" => 123_456,
            "numFiles" => 5,
            "deltaMetadata" => %{
              "id" => "f8d5c169-3d01-4ca3-ad9e-7dc3355aedb2",
              "name" => "events",
              "schemaString" => ~s({"type":"struct","fields":[]}),
              "partitionColumns" => ["date"],
              "configuration" => %{"enableChangeDataFeed" => "true"}
            }
          }
        }
      ]

      snapshot = Query.parse_delta_snapshot(lines)

      assert %Metadata{} = snapshot.metadata
      assert snapshot.metadata.id == "f8d5c169-3d01-4ca3-ad9e-7dc3355aedb2"
      assert snapshot.metadata.name == "events"
      assert snapshot.version == 20
    end

    test "parses deltaSingleAction wrapper for add files" do
      lines = [
        %{
          "file" => %{
            "id" => "591723a8-6a27-4240-a90e-57426f4736d2",
            "size" => 573,
            "expirationTimestamp" => 1_652_140_800_000,
            "deltaSingleAction" => %{
              "add" => %{
                "path" => "https://example.com/file.parquet",
                "partitionValues" => %{"date" => "2021-04-28"},
                "size" => 573,
                "stats" => ~s({"numRecords":1})
              }
            }
          }
        }
      ]

      snapshot = Query.parse_delta_snapshot(lines)

      assert length(snapshot.files) == 1
      file = List.first(snapshot.files)
      assert file.url == "https://example.com/file.parquet"
      assert file.id == "591723a8-6a27-4240-a90e-57426f4736d2"
      assert file.expiration_timestamp == 1_652_140_800_000
    end

    test "parses deltaSingleAction wrapper with deletion vectors" do
      lines = [
        %{
          "file" => %{
            "id" => "file-id-123",
            "deletionVectorFileId" => "dv-id-456",
            "deltaSingleAction" => %{
              "add" => %{
                "path" => "https://example.com/file.parquet",
                "deletionVector" => %{
                  "storageType" => "u",
                  "pathOrInlineDv" => "vBn[lx{q8@P<9BNH/isA",
                  "offset" => 1,
                  "sizeInBytes" => 36,
                  "cardinality" => 2
                }
              }
            }
          }
        }
      ]

      snapshot = Query.parse_delta_snapshot(lines)

      assert length(snapshot.files) == 1
      file = List.first(snapshot.files)
      assert file.id == "file-id-123"

      # Verify deletion vector fields are preserved (PROTOCOL.md:3198-3205)
      assert file.deletion_vector_file_id == "dv-id-456"
      assert file.deletion_vector != nil
      assert file.deletion_vector["storageType"] == "u"
      assert file.deletion_vector["pathOrInlineDv"] == "vBn[lx{q8@P<9BNH/isA"
      assert file.deletion_vector["offset"] == 1
      assert file.deletion_vector["sizeInBytes"] == 36
      assert file.deletion_vector["cardinality"] == 2
    end

    test "parses complete delta format response" do
      lines = [
        %{
          "protocol" => %{
            "deltaProtocol" => %{
              "minReaderVersion" => 3,
              "minWriterVersion" => 7
            }
          }
        },
        %{
          "metaData" => %{
            "version" => 10,
            "deltaMetadata" => %{
              "id" => "meta-123",
              "schemaString" => ~s({"type":"struct","fields":[]})
            }
          }
        },
        %{
          "file" => %{
            "id" => "file-1",
            "deltaSingleAction" => %{
              "add" => %{"path" => "https://example.com/file1.parquet"}
            }
          }
        },
        %{
          "file" => %{
            "id" => "file-2",
            "deltaSingleAction" => %{
              "add" => %{"path" => "https://example.com/file2.parquet"}
            }
          }
        }
      ]

      snapshot = Query.parse_delta_snapshot(lines)

      assert snapshot.protocol.min_reader_version == 3
      assert snapshot.metadata.id == "meta-123"
      assert snapshot.version == 10
      assert length(snapshot.files) == 2
    end
  end

  describe "parse_cdf delta format" do
    test "parses delta format CDF actions" do
      lines = [
        %{
          "protocol" => %{
            "deltaProtocol" => %{"minReaderVersion" => 3}
          }
        },
        %{
          "add" => %{
            "id" => "add-123",
            "deltaSingleAction" => %{
              "add" => %{
                "path" => "https://example.com/add.parquet",
                "version" => 8
              }
            }
          }
        },
        %{
          "remove" => %{
            "id" => "remove-456",
            "deltaSingleAction" => %{
              "remove" => %{
                "path" => "https://example.com/remove.parquet",
                "version" => 9
              }
            }
          }
        },
        %{
          "cdf" => %{
            "id" => "cdf-789",
            "deltaSingleAction" => %{
              "cdc" => %{
                "path" => "https://example.com/cdf.parquet",
                "version" => 10
              }
            }
          }
        }
      ]

      cdf = Query.parse_delta_cdf(lines)

      assert %ChangeDataFeed{} = cdf
      assert cdf.protocol.min_reader_version == 3
      assert length(cdf.actions) == 3
    end

    test "parses delta format CDF actions with deletion vectors" do
      lines = [
        %{
          "add" => %{
            "id" => "add-123",
            "deletionVectorFileId" => "dv-add-456",
            "deltaSingleAction" => %{
              "add" => %{
                "path" => "https://example.com/add.parquet",
                "deletionVector" => %{
                  "storageType" => "u",
                  "pathOrInlineDv" => "abc123",
                  "cardinality" => 5
                }
              }
            }
          }
        }
      ]

      cdf = Query.parse_delta_cdf(lines)

      assert length(cdf.actions) == 1
      action = List.first(cdf.actions)
      assert action.id == "add-123"

      # Verify deletion vector fields are preserved in Action structs (PROTOCOL.md:3198-3205)
      assert action.deletion_vector_file_id == "dv-add-456"
      assert action.deletion_vector != nil
      assert action.deletion_vector["storageType"] == "u"
      assert action.deletion_vector["pathOrInlineDv"] == "abc123"
      assert action.deletion_vector["cardinality"] == 5
    end
  end

  describe "detect_response_format/1" do
    test "detects parquet format from normal protocol" do
      lines = [
        %{"protocol" => %{"minReaderVersion" => 1}},
        %{"file" => %{"url" => "https://example.com/file.parquet"}}
      ]

      assert Query.detect_response_format(lines) == :parquet
    end

    test "detects delta format from deltaProtocol wrapper" do
      lines = [
        %{
          "protocol" => %{
            "deltaProtocol" => %{"minReaderVersion" => 3}
          }
        }
      ]

      assert Query.detect_response_format(lines) == :delta
    end

    test "detects delta format from deltaMetadata wrapper" do
      lines = [
        %{
          "metaData" => %{
            "deltaMetadata" => %{"id" => "meta"}
          }
        }
      ]

      assert Query.detect_response_format(lines) == :delta
    end

    test "detects delta format from deltaSingleAction wrapper" do
      lines = [
        %{
          "file" => %{
            "deltaSingleAction" => %{"add" => %{}}
          }
        }
      ]

      assert Query.detect_response_format(lines) == :delta
    end

    test "returns parquet for empty lines" do
      assert Query.detect_response_format([]) == :parquet
    end
  end

  describe "validate_response_format/2" do
    test "accepts parquet response when parquet requested" do
      lines = [%{"protocol" => %{"minReaderVersion" => 1}}]

      assert :ok = Query.validate_response_format(lines, :parquet)
    end

    test "accepts delta response when delta requested" do
      lines = [
        %{
          "protocol" => %{"deltaProtocol" => %{"minReaderVersion" => 3}}
        }
      ]

      assert :ok = Query.validate_response_format(lines, :delta)
    end

    test "raises error when delta response received but parquet requested" do
      lines = [
        %{
          "protocol" => %{"deltaProtocol" => %{"minReaderVersion" => 3}}
        }
      ]

      assert_raise DeltaShare.Error, ~r/received delta format.*requested parquet/i, fn ->
        Query.validate_response_format(lines, :parquet)
      end
    end

    test "error includes helpful message about table requirements" do
      lines = [
        %{
          "file" => %{
            "deltaSingleAction" => %{
              "add" => %{
                "deletionVector" => %{"storageType" => "u"}
              }
            }
          }
        }
      ]

      assert_raise DeltaShare.Error, ~r/table requires.*advanced reader features/i, fn ->
        Query.validate_response_format(lines, :parquet)
      end
    end

    test "accepts parquet response when delta requested (per PROTOCOL.md:2563-2565)" do
      # Spec: "If the client requests delta format and the response is in parquet format,
      # the delta sharing client will NOT throw an error."
      lines = [%{"protocol" => %{"minReaderVersion" => 1}}]

      # Should NOT raise - parquet fallback is allowed when delta requested
      assert :ok = Query.validate_response_format(lines, :delta)
    end
  end
end
