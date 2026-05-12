defmodule DeltaShare.ProfileTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias DeltaShare.Profile

  @fixtures_path "test/fixtures"

  describe "from_file/1" do
    test "loads valid profile" do
      path = Path.join(@fixtures_path, "valid_profile.json")
      assert {:ok, profile} = Profile.from_file(path)

      assert profile.endpoint == "https://sharing.example.com/delta-sharing"
      assert profile.bearer_token == "test-token-12345"
      assert profile.share_credentials_version == 1
      assert profile.expiration_time == nil
    end

    test "loads profile with expiration time" do
      path = Path.join(@fixtures_path, "expired_profile.json")
      assert {:ok, profile} = Profile.from_file(path)

      assert profile.bearer_token == "expired-token"
      assert %DateTime{} = profile.expiration_time
      assert profile.expiration_time.year == 2020
    end

    test "normalizes endpoint by removing trailing slash" do
      json = %{
        "endpoint" => "https://example.com/api/",
        "bearerToken" => "token",
        "shareCredentialsVersion" => 1
      }

      assert {:ok, profile} = Profile.from_map(json)
      assert profile.endpoint == "https://example.com/api"
    end

    test "returns error for missing required fields" do
      path = Path.join(@fixtures_path, "invalid_profile.json")
      assert {:error, "Missing required field: endpoint"} = Profile.from_file(path)
    end

    test "returns error for non-existent file" do
      assert {:error, :enoent} = Profile.from_file("non_existent.json")
    end

    test "returns error for invalid JSON" do
      # Write temporary invalid JSON file
      path = Path.join(System.tmp_dir!(), "invalid.json")
      File.write!(path, "not valid json {")

      assert {:error, %Jason.DecodeError{}} = Profile.from_file(path)

      File.rm!(path)
    end

    test "returns error for unsupported profile version from file" do
      path = Path.join(@fixtures_path, "unsupported_version_profile.json")

      assert {:error, %DeltaShare.Error{} = error} = Profile.from_file(path)
      assert error.code == "UNSUPPORTED_PROFILE_VERSION"
      assert error.message =~ "shareCredentialsVersion: 2"
      assert error.message =~ "only supports shareCredentialsVersion 1"
    end
  end

  describe "from_file!/1" do
    test "raises on invalid profile" do
      assert_raise RuntimeError, ~r/Failed to load profile/, fn ->
        Profile.from_file!("non_existent.json")
      end
    end
  end

  describe "new/1" do
    test "creates profile from valid keyword arguments" do
      assert {:ok, profile} =
               Profile.new(
                 endpoint: "https://sharing.example.com/delta-sharing",
                 bearer_token: "test-token-12345",
                 share_credentials_version: 1
               )

      assert profile.endpoint == "https://sharing.example.com/delta-sharing"
      assert profile.bearer_token == "test-token-12345"
      assert profile.share_credentials_version == 1
      assert profile.expiration_time == nil
    end

    test "creates profile with only required fields" do
      assert {:ok, profile} =
               Profile.new(
                 endpoint: "https://example.com",
                 bearer_token: "token",
                 share_credentials_version: 1
               )

      assert profile.endpoint == "https://example.com"
      assert profile.bearer_token == "token"
    end

    test "normalizes endpoint by removing trailing slash" do
      assert {:ok, profile} =
               Profile.new(
                 endpoint: "https://example.com/api/",
                 bearer_token: "token",
                 share_credentials_version: 1
               )

      assert profile.endpoint == "https://example.com/api"
    end

    test "accepts expiration_time as DateTime" do
      expiration = DateTime.utc_now() |> DateTime.add(3600, :second)

      assert {:ok, profile} =
               Profile.new(
                 endpoint: "https://example.com",
                 bearer_token: "token",
                 share_credentials_version: 1,
                 expiration_time: expiration
               )

      assert profile.expiration_time == expiration
    end

    test "accepts expiration_time as ISO8601 string" do
      assert {:ok, profile} =
               Profile.new(
                 endpoint: "https://example.com",
                 bearer_token: "token",
                 share_credentials_version: 1,
                 expiration_time: "2025-12-31T23:59:59Z"
               )

      assert %DateTime{} = profile.expiration_time
      assert profile.expiration_time.year == 2025
      assert profile.expiration_time.month == 12
    end

    test "returns error for missing endpoint" do
      assert {:error, "Missing required field: endpoint"} =
               Profile.new(bearer_token: "token", share_credentials_version: 1)
    end

    test "returns error for missing bearer_token" do
      assert {:error, "Missing required field: bearerToken"} =
               Profile.new(endpoint: "https://example.com", share_credentials_version: 1)
    end

    test "returns error for empty endpoint" do
      assert {:error, "endpoint must be a non-empty string"} =
               Profile.new(endpoint: "", bearer_token: "token", share_credentials_version: 1)
    end

    test "returns error for empty bearer_token" do
      assert {:error, "bearerToken must be a non-empty string"} =
               Profile.new(
                 endpoint: "https://example.com",
                 bearer_token: "",
                 share_credentials_version: 1
               )
    end

    test "returns error for unsupported version" do
      assert {:error, %DeltaShare.Error{code: "UNSUPPORTED_PROFILE_VERSION"}} =
               Profile.new(
                 endpoint: "https://example.com",
                 bearer_token: "token",
                 share_credentials_version: 2
               )
    end

    test "works from environment variables pattern" do
      # Simulate loading from env vars
      endpoint = "https://sharing.production.com/delta-sharing"
      token = "prod-token-abcdef"

      assert {:ok, profile} =
               Profile.new(
                 endpoint: endpoint,
                 bearer_token: token,
                 share_credentials_version: 1
               )

      assert profile.endpoint == endpoint
      assert profile.bearer_token == token
    end
  end

  describe "new!/1" do
    test "creates profile successfully" do
      profile =
        Profile.new!(
          endpoint: "https://example.com",
          bearer_token: "token",
          share_credentials_version: 1
        )

      assert profile.endpoint == "https://example.com"
      assert profile.bearer_token == "token"
    end

    test "raises on missing required field" do
      assert_raise RuntimeError, ~r/Failed to create profile/, fn ->
        Profile.new!(bearer_token: "token", share_credentials_version: 1)
      end
    end

    test "raises DeltaShare.Error on unsupported version" do
      assert_raise DeltaShare.Error, ~r/Unsupported shareCredentialsVersion: 999/, fn ->
        Profile.new!(
          endpoint: "https://example.com",
          bearer_token: "token",
          share_credentials_version: 999
        )
      end
    end
  end

  describe "from_map/1 - version validation" do
    test "accepts shareCredentialsVersion 1" do
      json = %{
        "endpoint" => "https://example.com",
        "bearerToken" => "token",
        "shareCredentialsVersion" => 1
      }

      assert {:ok, profile} = Profile.from_map(json)
      assert profile.share_credentials_version == 1
    end

    test "rejects missing shareCredentialsVersion" do
      json = %{
        "endpoint" => "https://example.com",
        "bearerToken" => "token"
      }

      assert {:error, %DeltaShare.Error{code: "UNSUPPORTED_PROFILE_VERSION"}} =
               Profile.from_map(json)
    end

    test "rejects unsupported version 2" do
      json = %{
        "endpoint" => "https://example.com",
        "bearerToken" => "token",
        "shareCredentialsVersion" => 2
      }

      assert {:error, %DeltaShare.Error{} = error} = Profile.from_map(json)
      assert error.code == "UNSUPPORTED_PROFILE_VERSION"
      assert error.message =~ "shareCredentialsVersion: 2"
      assert error.message =~ "only supports shareCredentialsVersion 1"
    end

    test "rejects unsupported version 999" do
      json = %{
        "endpoint" => "https://example.com",
        "bearerToken" => "token",
        "shareCredentialsVersion" => 999
      }

      assert {:error, %DeltaShare.Error{code: "UNSUPPORTED_PROFILE_VERSION"}} =
               Profile.from_map(json)
    end

    test "version validation error message is clear about unsupported version" do
      json = %{
        "endpoint" => "https://example.com",
        "bearerToken" => "token",
        "shareCredentialsVersion" => 5
      }

      assert {:error, %DeltaShare.Error{message: message}} = Profile.from_map(json)
      assert message =~ "Unsupported shareCredentialsVersion: 5"
      assert message =~ "only supports shareCredentialsVersion 1"
    end
  end

  describe "expired?/1" do
    test "returns false for profile without expiration" do
      profile = %Profile{
        endpoint: "https://example.com",
        bearer_token: "token",
        expiration_time: nil
      }

      refute Profile.expired?(profile)
    end

    test "returns false for non-expired profile" do
      future = DateTime.add(DateTime.utc_now(), 3600, :second)

      profile = %Profile{
        endpoint: "https://example.com",
        bearer_token: "token",
        expiration_time: future
      }

      refute Profile.expired?(profile)
    end

    test "returns true for expired profile" do
      past = DateTime.add(DateTime.utc_now(), -3600, :second)

      profile = %Profile{
        endpoint: "https://example.com",
        bearer_token: "token",
        expiration_time: past
      }

      assert Profile.expired?(profile)
    end
  end

  describe "ensure_not_expired!/1" do
    test "returns :ok for non-expired profile" do
      profile = %Profile{
        endpoint: "https://example.com",
        bearer_token: "token",
        expiration_time: nil
      }

      assert :ok = Profile.ensure_not_expired!(profile)
    end

    test "raises for expired profile" do
      past = DateTime.add(DateTime.utc_now(), -3600, :second)

      profile = %Profile{
        endpoint: "https://example.com",
        bearer_token: "token",
        expiration_time: past
      }

      assert_raise DeltaShare.Error, ~r/expired/, fn ->
        Profile.ensure_not_expired!(profile)
      end
    end
  end

  describe "endpoint validation" do
    # Happy paths

    test "accepts https endpoint" do
      assert {:ok, profile} =
               Profile.new(
                 endpoint: "https://sharing.example.com",
                 bearer_token: "token",
                 share_credentials_version: 1
               )

      assert profile.endpoint == "https://sharing.example.com"
    end

    test "accepts https endpoint with port and path" do
      assert {:ok, profile} =
               Profile.new(
                 endpoint: "https://example.com:443/delta-sharing/api",
                 bearer_token: "token",
                 share_credentials_version: 1
               )

      assert profile.endpoint == "https://example.com:443/delta-sharing/api"
    end

    test "accepts http endpoint but emits a cleartext warning" do
      log =
        capture_log(fn ->
          assert {:ok, profile} =
                   Profile.new(
                     endpoint: "http://localhost:8080",
                     bearer_token: "token",
                     share_credentials_version: 1
                   )

          assert profile.endpoint == "http://localhost:8080"
        end)

      assert log =~ "cleartext"
      assert log =~ "http://localhost:8080"
    end

    # Rejection paths

    test "rejects file:// endpoint" do
      assert {:error, %DeltaShare.Error{code: "INVALID_PROFILE"} = error} =
               Profile.new(
                 endpoint: "file:///etc/passwd",
                 bearer_token: "token",
                 share_credentials_version: 1
               )

      assert error.message =~ ~s(scheme must be http or https)
      assert error.message =~ ~s("file")
    end

    test "rejects ftp:// endpoint" do
      assert {:error, %DeltaShare.Error{code: "INVALID_PROFILE"} = error} =
               Profile.new(
                 endpoint: "ftp://example.com",
                 bearer_token: "token",
                 share_credentials_version: 1
               )

      assert error.message =~ ~s(scheme must be http or https)
      assert error.message =~ ~s("ftp")
    end

    test "rejects endpoint without a scheme" do
      assert {:error, %DeltaShare.Error{code: "INVALID_PROFILE"} = error} =
               Profile.new(
                 endpoint: "not-a-url",
                 bearer_token: "token",
                 share_credentials_version: 1
               )

      assert error.message =~ "http(s) URL with a host"
    end

    test "rejects empty-string endpoint" do
      # fetch_required catches empty strings first; this still ends in
      # {:error, _} and never reaches the Profile struct.
      assert {:error, _} =
               Profile.new(
                 endpoint: "",
                 bearer_token: "token",
                 share_credentials_version: 1
               )
    end

    test "rejects endpoint with only a scheme" do
      assert {:error, %DeltaShare.Error{code: "INVALID_PROFILE"}} =
               Profile.new(
                 endpoint: "https://",
                 bearer_token: "token",
                 share_credentials_version: 1
               )
    end

    test "rejects non-binary endpoint via from_map/1" do
      # fetch_required also rejects non-binary values, but this documents the
      # validate_endpoint contract.
      assert {:error, _} =
               Profile.from_map(%{
                 "endpoint" => 42,
                 "bearerToken" => "token",
                 "shareCredentialsVersion" => 1
               })
    end

    test "from_map/1 rejects file:// endpoint with structured error" do
      assert {:error, %DeltaShare.Error{code: "INVALID_PROFILE"}} =
               Profile.from_map(%{
                 "endpoint" => "file:///etc/passwd",
                 "bearerToken" => "token",
                 "shareCredentialsVersion" => 1
               })
    end

    test "from_file/1 rejects fixture with file:// endpoint" do
      path = Path.join(@fixtures_path, "bad_endpoint_profile.json")

      assert {:error, %DeltaShare.Error{code: "INVALID_PROFILE"} = error} =
               Profile.from_file(path)

      assert error.message =~ ~s(scheme must be http or https)
    end

    test "new!/1 raises DeltaShare.Error for invalid endpoint" do
      assert_raise DeltaShare.Error, ~r/scheme must be http or https/, fn ->
        Profile.new!(
          endpoint: "file:///etc/passwd",
          bearer_token: "token",
          share_credentials_version: 1
        )
      end
    end

    test "from_file!/1 raises DeltaShare.Error for fixture with invalid endpoint" do
      path = Path.join(@fixtures_path, "bad_endpoint_profile.json")

      assert_raise DeltaShare.Error, ~r/scheme must be http or https/, fn ->
        Profile.from_file!(path)
      end
    end
  end
end
