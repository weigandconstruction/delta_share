defmodule DeltaShare.Error do
  @moduledoc """
  Unified error struct for Delta Sharing operations.
  """

  defexception [:status, :code, :message]

  @type t :: %__MODULE__{
          status: integer() | nil,
          code: String.t() | nil,
          message: String.t()
        }

  @impl true
  def message(%__MODULE__{status: status, code: code, message: msg}) do
    parts =
      [
        if(status, do: "status=#{status}"),
        if(code, do: "code=#{code}"),
        msg
      ]
      |> Enum.reject(&is_nil/1)

    Enum.join(parts, ", ")
  end

  @doc """
  Creates an error from an HTTP response.
  """
  @spec from_response(Req.Response.t()) :: t()
  def from_response(%Req.Response{status: status, body: body}) when is_map(body) do
    %__MODULE__{
      status: status,
      code: body["errorCode"],
      message: body["message"] || "Request failed"
    }
  end

  def from_response(%Req.Response{status: status, body: body}) when is_binary(body) do
    %__MODULE__{
      status: status,
      code: nil,
      message: body
    }
  end

  def from_response(%Req.Response{status: status}) do
    %__MODULE__{
      status: status,
      code: nil,
      message: "Request failed with status #{status}"
    }
  end
end
