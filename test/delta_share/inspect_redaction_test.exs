defmodule DeltaShare.InspectRedactionTest do
  @moduledoc """
  Regression tests ensuring bearer tokens are never exposed through the default
  Inspect output of `%DeltaShare.Profile{}` or `%DeltaShare.Client{}`. These
  structs flow through logs and error output, so a leak here would expose
  credentials on any `IO.inspect`, `Logger.debug`, or unhandled exception.
  """
  use ExUnit.Case, async: true

  alias DeltaShare.{Client, Profile}

  @token "super-secret-bearer-token-xyz"

  test "inspect(Profile) does not leak bearer_token" do
    profile = %Profile{
      endpoint: "https://sharing.example.com",
      bearer_token: @token,
      share_credentials_version: 1
    }

    refute inspect(profile) =~ @token
    refute inspect(profile, limit: :infinity) =~ @token
    refute inspect(profile, limit: :infinity, printable_limit: :infinity) =~ @token
  end

  test "inspect(Client) does not leak bearer_token through nested Profile or Req headers" do
    profile = %Profile{
      endpoint: "https://sharing.example.com",
      bearer_token: @token,
      share_credentials_version: 1
    }

    client = Client.new(profile)

    refute inspect(client) =~ @token
    refute inspect(client, limit: :infinity) =~ @token
    refute inspect(client, limit: :infinity, printable_limit: :infinity) =~ @token
  end
end
