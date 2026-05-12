defmodule DeltaShare.Profile do
  @moduledoc """
  Handles Delta Sharing profile loading and validation.

  A Delta Sharing profile contains credentials for accessing a Delta Sharing server:
  - `shareCredentialsVersion` - Version of the profile format
  - `endpoint` - The Delta Sharing server URL
  - `bearerToken` - Authentication token
  - `expirationTime` (optional) - Token expiration timestamp

  ## Loading Profiles

  Profiles can be loaded from JSON files or created programmatically:

      # From a file (traditional approach)
      profile = DeltaShare.Profile.from_file!("config/profile.share")

      # From runtime configuration (ideal for Docker/containers)
      profile = DeltaShare.Profile.new!(
        endpoint: System.get_env("DELTA_SHARING_ENDPOINT"),
        bearer_token: System.get_env("DELTA_SHARING_TOKEN")
      )
  """

  require Logger

  @enforce_keys [:endpoint, :bearer_token]
  @derive {Inspect, except: [:bearer_token]}
  defstruct [
    :endpoint,
    :bearer_token,
    :expiration_time,
    :share_credentials_version
  ]

  @type t :: %__MODULE__{
          endpoint: String.t(),
          bearer_token: String.t(),
          expiration_time: DateTime.t() | nil,
          share_credentials_version: integer() | nil
        }

  @doc """
  Loads a Delta Sharing profile from a JSON file.

  ## Examples

      {:ok, profile} = DeltaShare.Profile.from_file("path/to/profile.share")
  """
  @spec from_file(String.t()) :: {:ok, t()} | {:error, term()}
  def from_file(path) do
    with {:ok, contents} <- File.read(path),
         {:ok, json} <- Jason.decode(contents) do
      from_map(json)
    end
  end

  @doc """
  Loads a Delta Sharing profile from a JSON file.
  Raises on error.

  ## Examples

      profile = DeltaShare.Profile.from_file!("path/to/profile.share")
  """
  @spec from_file!(String.t()) :: t()
  def from_file!(path) do
    case from_file(path) do
      {:ok, profile} -> profile
      {:error, %DeltaShare.Error{} = error} -> raise error
      {:error, reason} -> raise "Failed to load profile: #{inspect(reason)}"
    end
  end

  @doc """
  Creates a Profile from keyword arguments.

  This is ideal for runtime configuration without file I/O, such as in
  containerized environments where you load credentials from environment
  variables or secret managers.

  ## Options

    * `:endpoint` - (required) The Delta Sharing server URL
    * `:bearer_token` - (required) Authentication token
    * `:expiration_time` - (optional) Token expiration as DateTime or ISO8601 string
    * `:share_credentials_version` - (optional) Version number (must be 1 if provided)

  ## Examples

      # From keyword arguments
      {:ok, profile} = DeltaShare.Profile.new(
        endpoint: "https://sharing.example.com/delta-sharing",
        bearer_token: "your-token-here"
      )

      # From environment variables
      {:ok, profile} = DeltaShare.Profile.new(
        endpoint: System.get_env("DELTA_SHARING_ENDPOINT"),
        bearer_token: System.get_env("DELTA_SHARING_TOKEN")
      )
  """
  @spec new(keyword()) :: {:ok, t()} | {:error, term()}
  def new(opts) when is_list(opts) do
    # Convert keyword list to map with string keys for from_map/1
    map =
      opts
      |> Enum.into(%{}, fn
        {:endpoint, v} -> {"endpoint", v}
        {:bearer_token, v} -> {"bearerToken", v}
        {:expiration_time, v} -> {"expirationTime", format_expiration_time(v)}
        {:share_credentials_version, v} -> {"shareCredentialsVersion", v}
        {k, v} -> {to_string(k), v}
      end)

    from_map(map)
  end

  @doc """
  Creates a Profile from keyword arguments.
  Raises on error.

  ## Examples

      profile = DeltaShare.Profile.new!(
        endpoint: System.get_env("DELTA_SHARING_ENDPOINT"),
        bearer_token: System.get_env("DELTA_SHARING_TOKEN")
      )
  """
  @spec new!(keyword()) :: t()
  def new!(opts) do
    case new(opts) do
      {:ok, profile} -> profile
      {:error, %DeltaShare.Error{} = error} -> raise error
      {:error, reason} -> raise "Failed to create profile: #{inspect(reason)}"
    end
  end

  @doc """
  Creates a Profile from a map (parsed JSON).

  Validates that `shareCredentialsVersion` exists and equals 1 (the only supported version).
  Per the Delta Sharing protocol, unsupported versions should produce an error instructing
  the user to upgrade their client.
  """
  @spec from_map(map()) :: {:ok, t()} | {:error, term()}
  def from_map(map) do
    with {:ok, endpoint} <- fetch_required(map, "endpoint"),
         :ok <- validate_endpoint(endpoint),
         {:ok, bearer_token} <- fetch_required(map, "bearerToken"),
         :ok <- validate_credentials_version(map["shareCredentialsVersion"]) do
      expiration_time = parse_expiration_time(map["expirationTime"])

      profile = %__MODULE__{
        endpoint: normalize_endpoint(endpoint),
        bearer_token: bearer_token,
        expiration_time: expiration_time,
        share_credentials_version: map["shareCredentialsVersion"]
      }

      {:ok, profile}
    end
  end

  @doc """
  Checks if the profile's bearer token has expired.

  Returns `false` if no expiration time is set.

  ## Examples

      iex> DeltaShare.Profile.expired?(profile)
      false
  """
  @spec expired?(t()) :: boolean()
  def expired?(%__MODULE__{expiration_time: nil}), do: false

  def expired?(%__MODULE__{expiration_time: expiration_time}) do
    DateTime.compare(DateTime.utc_now(), expiration_time) == :gt
  end

  @doc """
  Ensures the profile is not expired.
  Raises `DeltaShare.Error` if expired.

  ## Examples

      DeltaShare.Profile.ensure_not_expired!(profile)
  """
  @spec ensure_not_expired!(t()) :: :ok
  def ensure_not_expired!(%__MODULE__{} = profile) do
    if expired?(profile) do
      raise DeltaShare.Error,
        status: nil,
        code: "EXPIRED_TOKEN",
        message: "Profile bearer token has expired"
    else
      :ok
    end
  end

  # Private helpers

  defp fetch_required(map, key) do
    case Map.fetch(map, key) do
      {:ok, value} when is_binary(value) and value != "" ->
        {:ok, value}

      {:ok, _} ->
        {:error, "#{key} must be a non-empty string"}

      :error ->
        {:error, "Missing required field: #{key}"}
    end
  end

  defp validate_credentials_version(1), do: :ok

  defp validate_credentials_version(nil) do
    {:error,
     %DeltaShare.Error{
       status: nil,
       code: "UNSUPPORTED_PROFILE_VERSION",
       message: """
       Missing shareCredentialsVersion in profile.

       The profile file is missing the required shareCredentialsVersion field.
       Please ensure you're using a valid Delta Sharing profile file.
       """
     }}
  end

  defp validate_credentials_version(version) do
    {:error,
     %DeltaShare.Error{
       status: nil,
       code: "UNSUPPORTED_PROFILE_VERSION",
       message: """
       Unsupported shareCredentialsVersion: #{version}.

       This library only supports shareCredentialsVersion 1.
       """
     }}
  end

  defp normalize_endpoint(endpoint) do
    # Remove trailing slash if present
    String.trim_trailing(endpoint, "/")
  end

  # Validates a profile endpoint URL. Accepts http(s) URLs with a non-empty
  # host; warns (but allows) plain-http endpoints because the bearer token
  # will be transmitted in cleartext. Rejects other schemes (file://, ftp://,
  # javascript:, etc.), missing schemes, and non-binaries to protect against
  # SSRF and malformed profile files.
  defp validate_endpoint(endpoint) when is_binary(endpoint) do
    case URI.parse(endpoint) do
      %URI{scheme: "https", host: host} when is_binary(host) and host != "" ->
        :ok

      %URI{scheme: "http", host: host} when is_binary(host) and host != "" ->
        Logger.warning(
          "Delta Sharing endpoint uses plain HTTP — bearer token will be sent in cleartext: " <>
            endpoint
        )

        :ok

      %URI{scheme: scheme} when is_binary(scheme) and scheme not in ["http", "https"] ->
        {:error,
         invalid_profile_error("Endpoint scheme must be http or https, got: #{inspect(scheme)}")}

      _ ->
        {:error,
         invalid_profile_error(
           "Endpoint must be an http(s) URL with a host, got: #{inspect(endpoint)}"
         )}
    end
  end

  defp validate_endpoint(other),
    do: {:error, invalid_profile_error("Endpoint must be a string, got: #{inspect(other)}")}

  defp invalid_profile_error(message) do
    %DeltaShare.Error{status: nil, code: "INVALID_PROFILE", message: message}
  end

  defp parse_expiration_time(nil), do: nil

  defp parse_expiration_time(timestamp) when is_binary(timestamp) do
    case DateTime.from_iso8601(timestamp) do
      {:ok, datetime, _offset} -> datetime
      {:error, _} -> nil
    end
  end

  defp parse_expiration_time(_), do: nil

  # Converts DateTime to ISO8601 string for new/1 function
  defp format_expiration_time(%DateTime{} = dt), do: DateTime.to_iso8601(dt)
  defp format_expiration_time(value), do: value
end
