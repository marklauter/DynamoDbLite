using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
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

    // Checked when a table is created; other operations check a name only once it is not found, so a
    // table created before this rule stays reachable.
    internal static string TableName(string? tableName) =>
        IsTableName(Required(tableName, "tableName")) ? tableName! : throw InvalidTableName();

    internal static Exception TableNotFound(string tableName) =>
        IsTableName(tableName)
            ? new ResourceNotFoundException($"Requested resource not found: Table: {tableName} not found")
            : InvalidTableName();

    private static AmazonDynamoDBException InvalidTableName() =>
        Error("Invalid table/index name.  Table/index names must be between 3 and 255 characters long, and may contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'");

    private static bool IsTableName(string name) =>
        name is { Length: >= 3 and <= 255 } && name.All(IsTableNameChar);

    private static bool IsTableNameChar(char c) =>
        char.IsAsciiLetterOrDigit(c) || c is '_' or '-' or '.';
}
