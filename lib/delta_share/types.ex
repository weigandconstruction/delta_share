defmodule DeltaShare.Types do
  @moduledoc """
  Domain structs for Delta Sharing entities.
  """

  defmodule Share do
    @moduledoc """
    Represents a Delta Sharing share.
    """
    @enforce_keys [:name]
    defstruct [:name, :id]

    @type t :: %__MODULE__{
            name: String.t(),
            id: String.t() | nil
          }

    @doc """
    Creates a Share from a map (typically from JSON response).
    """
    @spec from_map(map()) :: t()
    def from_map(%{"name" => name} = map) do
      %__MODULE__{
        name: name,
        id: map["id"]
      }
    end
  end

  defmodule Schema do
    @moduledoc """
    Represents a schema within a Delta Sharing share.
    """
    @enforce_keys [:name, :share]
    defstruct [:name, :share]

    @type t :: %__MODULE__{
            name: String.t(),
            share: String.t()
          }

    @doc """
    Creates a Schema from a map (typically from JSON response).
    """
    @spec from_map(map(), String.t()) :: t()
    def from_map(%{"name" => name}, share) do
      %__MODULE__{
        name: name,
        share: share
      }
    end
  end

  defmodule Table do
    @moduledoc """
    Represents a table within a Delta Sharing schema.
    """
    @enforce_keys [:name, :schema, :share]
    defstruct [:name, :schema, :share, :share_id, :id]

    @type t :: %__MODULE__{
            name: String.t(),
            schema: String.t(),
            share: String.t(),
            share_id: String.t() | nil,
            id: String.t() | nil
          }

    @doc """
    Creates a Table from a map (typically from JSON response).
    """
    @spec from_map(map()) :: t()
    def from_map(%{"name" => name, "schema" => schema, "share" => share} = map) do
      %__MODULE__{
        name: name,
        schema: schema,
        share: share,
        share_id: map["shareId"],
        id: map["id"]
      }
    end
  end

  defmodule File do
    @moduledoc """
    Represents a Parquet file in a Delta Sharing table.

    For delta format responses, includes deletion vector metadata for advanced reader features.
    """
    @enforce_keys [:url]
    defstruct [
      :url,
      :id,
      :size,
      :stats_raw,
      :stats,
      :partition_values,
      :timestamp,
      :version,
      :expiration_timestamp,
      :deletion_vector_file_id,
      :deletion_vector
    ]

    @type t :: %__MODULE__{
            url: String.t(),
            id: String.t() | nil,
            size: non_neg_integer() | nil,
            stats_raw: String.t() | nil,
            stats: map() | nil,
            partition_values: map() | nil,
            timestamp: non_neg_integer() | nil,
            version: non_neg_integer() | nil,
            expiration_timestamp: non_neg_integer() | nil,
            deletion_vector_file_id: String.t() | nil,
            deletion_vector: map() | nil
          }

    @doc """
    Creates a File from a map (typically from NDJSON "file" or "add" line).

    Extracts deletion vector metadata when present (delta format responses).
    """
    @spec from_map(map()) :: t()
    def from_map(%{"url" => url} = map) do
      stats = parse_stats(map["stats"])

      %__MODULE__{
        url: url,
        id: map["id"],
        size: map["size"],
        stats_raw: map["stats"],
        stats: stats,
        partition_values: map["partitionValues"],
        timestamp: map["timestamp"],
        version: map["version"],
        expiration_timestamp: map["expirationTimestamp"],
        deletion_vector_file_id: map["deletionVectorFileId"],
        deletion_vector: map["deletionVector"]
      }
    end

    defp parse_stats(nil), do: nil
    defp parse_stats(stats) when is_binary(stats), do: Jason.decode!(stats)
    defp parse_stats(stats) when is_map(stats), do: stats
  end

  defmodule Protocol do
    @moduledoc """
    Represents the protocol information from a table query response.
    """
    defstruct [:min_reader_version]

    @type t :: %__MODULE__{
            min_reader_version: non_neg_integer() | nil
          }

    @spec from_map(map()) :: t()
    def from_map(map) do
      %__MODULE__{
        min_reader_version: map["minReaderVersion"]
      }
    end
  end

  defmodule Metadata do
    @moduledoc """
    Represents table metadata from a table query response.
    """
    defstruct [
      :id,
      :name,
      :description,
      :format,
      :schema_string,
      :partition_columns,
      :configuration,
      :version,
      :size,
      :num_files
    ]

    @type t :: %__MODULE__{
            id: String.t() | nil,
            name: String.t() | nil,
            description: String.t() | nil,
            format: map() | nil,
            schema_string: String.t() | nil,
            partition_columns: [String.t()] | nil,
            configuration: map() | nil,
            version: non_neg_integer() | nil,
            size: non_neg_integer() | nil,
            num_files: non_neg_integer() | nil
          }

    @spec from_map(map()) :: t()
    def from_map(map) do
      %__MODULE__{
        id: map["id"],
        name: map["name"],
        description: map["description"],
        format: map["format"],
        schema_string: map["schemaString"],
        partition_columns: map["partitionColumns"],
        configuration: map["configuration"],
        version: map["version"],
        size: map["size"],
        num_files: map["numFiles"]
      }
    end
  end

  defmodule TableSnapshot do
    @moduledoc """
    Represents a complete table snapshot including protocol, metadata, and files.
    """
    defstruct [:protocol, :metadata, :files, :version, :end_stream_action]

    @type t :: %__MODULE__{
            protocol: Protocol.t() | nil,
            metadata: Metadata.t() | nil,
            files: [File.t()],
            version: non_neg_integer() | nil,
            end_stream_action: EndStreamAction.t() | nil
          }
  end

  defmodule Action do
    @moduledoc """
    Represents a CDF action (add, remove, or cdf).

    For delta format responses, includes deletion vector metadata for advanced reader features.
    """
    @enforce_keys [:type, :url]
    defstruct [
      :type,
      :url,
      :id,
      :size,
      :partition_values,
      :timestamp,
      :version,
      :stats,
      :stats_raw,
      :expiration_timestamp,
      :deletion_vector_file_id,
      :deletion_vector
    ]

    @type action_type :: :add | :remove | :cdf
    @type t :: %__MODULE__{
            type: action_type(),
            url: String.t(),
            id: String.t() | nil,
            size: non_neg_integer() | nil,
            partition_values: map() | nil,
            timestamp: non_neg_integer() | nil,
            version: non_neg_integer() | nil,
            stats: map() | nil,
            stats_raw: String.t() | nil,
            expiration_timestamp: non_neg_integer() | nil,
            deletion_vector_file_id: String.t() | nil,
            deletion_vector: map() | nil
          }

    @doc """
    Creates an Action from a map with the given type.

    Extracts deletion vector metadata when present (delta format responses).
    """
    @spec from_map(action_type(), map()) :: t()
    def from_map(type, %{"url" => url} = map) do
      stats = parse_stats(map["stats"])

      %__MODULE__{
        type: type,
        url: url,
        id: map["id"],
        size: map["size"],
        partition_values: map["partitionValues"],
        timestamp: map["timestamp"],
        version: map["version"],
        stats: stats,
        stats_raw: map["stats"],
        expiration_timestamp: map["expirationTimestamp"],
        deletion_vector_file_id: map["deletionVectorFileId"],
        deletion_vector: map["deletionVector"]
      }
    end

    defp parse_stats(nil), do: nil
    defp parse_stats(stats) when is_binary(stats), do: Jason.decode!(stats)
    defp parse_stats(stats) when is_map(stats), do: stats
  end

  defmodule ChangeDataFeed do
    @moduledoc """
    Represents Change Data Feed response with add/remove/cdf actions.
    """
    defstruct [:protocol, :metadata, :actions, :version, :end_stream_action]

    @type t :: %__MODULE__{
            protocol: Protocol.t() | nil,
            metadata: Metadata.t() | nil,
            actions: [Action.t()],
            version: non_neg_integer() | nil,
            end_stream_action: EndStreamAction.t() | nil
          }
  end

  defmodule EndStreamAction do
    @moduledoc """
    Optional end-of-stream marker with pagination and error info.
    """
    defstruct [
      :refresh_token,
      :next_page_token,
      :min_url_expiration_timestamp,
      :error_message
    ]

    @type t :: %__MODULE__{
            refresh_token: String.t() | nil,
            next_page_token: String.t() | nil,
            min_url_expiration_timestamp: non_neg_integer() | nil,
            error_message: String.t() | nil
          }

    @spec from_map(map()) :: t()
    def from_map(map) do
      %__MODULE__{
        refresh_token: map["refreshToken"],
        next_page_token: map["nextPageToken"],
        min_url_expiration_timestamp: map["minUrlExpirationTimestamp"],
        error_message: map["errorMessage"]
      }
    end

    @doc """
    Checks if the EndStreamAction contains an error.
    Raises `DeltaShare.Error` if `error_message` is present.

    Per the Delta Sharing protocol specification, clients must fail
    the query when an error message is present in the EndStreamAction.

    ## Examples

        iex> EndStreamAction.check_for_error!(nil)
        :ok

        iex> EndStreamAction.check_for_error!(%EndStreamAction{error_message: nil})
        :ok

        iex> EndStreamAction.check_for_error!(%EndStreamAction{error_message: "Server error"})
        ** (DeltaShare.Error) Server error
    """
    @spec check_for_error!(t() | nil) :: :ok
    def check_for_error!(nil), do: :ok
    def check_for_error!(%__MODULE__{error_message: nil}), do: :ok

    def check_for_error!(%__MODULE__{error_message: msg}) when is_binary(msg) do
      raise DeltaShare.Error,
        status: nil,
        code: "STREAM_ERROR",
        message: msg
    end
  end
end
