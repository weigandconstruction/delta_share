defmodule DeltaShare.ProfileTest do
  use ExUnit.Case, async: true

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
end
