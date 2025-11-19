defmodule DeltaShare.ErrorTest do
  use ExUnit.Case, async: true

  alias DeltaShare.Error

  describe "message/1" do
    test "formats error with all fields" do
      error = %Error{status: 404, code: "NOT_FOUND", message: "Resource not found"}
      msg = Exception.message(error)

      assert msg =~ "status=404"
      assert msg =~ "code=NOT_FOUND"
      assert msg =~ "Resource not found"
    end

    test "formats error without status" do
      error = %Error{status: nil, code: "ERROR", message: "Something failed"}
      msg = Exception.message(error)

      refute msg =~ "status="
      assert msg =~ "code=ERROR"
      assert msg =~ "Something failed"
    end

    test "formats error without code" do
      error = %Error{status: 500, code: nil, message: "Server error"}
      msg = Exception.message(error)

      assert msg =~ "status=500"
      refute msg =~ "code="
      assert msg =~ "Server error"
    end

    test "formats error with only message" do
      error = %Error{status: nil, code: nil, message: "Generic error"}
      msg = Exception.message(error)

      assert msg == "Generic error"
    end
  end

  describe "from_response/1" do
    test "creates error from JSON error response" do
      response = %Req.Response{
        status: 404,
        body: %{
          "errorCode" => "RESOURCE_DOES_NOT_EXIST",
          "message" => "Share 'unknown' not found"
        },
        headers: []
      }

      error = Error.from_response(response)

      assert error.status == 404
      assert error.code == "RESOURCE_DOES_NOT_EXIST"
      assert error.message == "Share 'unknown' not found"
    end

    test "creates error from JSON response without message" do
      response = %Req.Response{
        status: 400,
        body: %{"errorCode" => "INVALID_REQUEST"},
        headers: []
      }

      error = Error.from_response(response)

      assert error.status == 400
      assert error.code == "INVALID_REQUEST"
      assert error.message == "Request failed"
    end

    test "creates error from string response body" do
      response = %Req.Response{
        status: 500,
        body: "Internal Server Error",
        headers: []
      }

      error = Error.from_response(response)

      assert error.status == 500
      assert error.code == nil
      assert error.message == "Internal Server Error"
    end

    test "creates error from response without body" do
      response = %Req.Response{
        status: 503,
        body: nil,
        headers: []
      }

      error = Error.from_response(response)

      assert error.status == 503
      assert error.message =~ "503"
    end
  end

  describe "raise behavior" do
    test "can be raised as exception" do
      assert_raise Error, fn ->
        raise %Error{status: 500, code: "ERROR", message: "Test"}
      end
    end

    test "exception message is formatted correctly" do
      try do
        raise %Error{status: 401, code: "UNAUTHORIZED", message: "Invalid token"}
      rescue
        e in Error ->
          assert Exception.message(e) =~ "401"
          assert Exception.message(e) =~ "UNAUTHORIZED"
          assert Exception.message(e) =~ "Invalid token"
      end
    end
  end
end
