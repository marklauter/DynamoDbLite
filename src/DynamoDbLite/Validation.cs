using Amazon.DynamoDBv2;
using Amazon.Runtime;
using System.Net;

namespace DynamoDbLite;

// Builds the ValidationException real DynamoDB returns for a rejected request.
internal static class Validation
{
    internal const string ErrorCode = "ValidationException";

    internal static AmazonDynamoDBException Error(string message, Exception? innerException = null) =>
        new(message, innerException)
        {
            ErrorCode = ErrorCode,
            ErrorType = ErrorType.Sender,
            StatusCode = HttpStatusCode.BadRequest,
        };

    internal static bool IsError(Exception ex) =>
        ex is AmazonDynamoDBException { ErrorCode: ErrorCode };

    internal static T Required<T>(T? value, string member)
        where T : class =>
        value ?? throw Error($"1 validation error detected: Value null at '{member}' failed to satisfy constraint: Member must not be null");

    internal static string RequiredName(string? value, string member) =>
        string.IsNullOrWhiteSpace(Required(value, member))
            ? throw Error($"1 validation error detected: Value '{value}' at '{member}' failed to satisfy constraint: Member must have length greater than or equal to 1")
            : value!;

    internal static string TableName(string? tableName) =>
        Required(tableName, "tableName") is { Length: >= 3 and <= 255 } name && name.All(IsTableNameChar)
            ? name
            : throw Error("Invalid table/index name.  Table/index names must be between 3 and 255 characters long, and may contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'");

    private static bool IsTableNameChar(char c) =>
        char.IsAsciiLetterOrDigit(c) || c is '_' or '-' or '.';
}
