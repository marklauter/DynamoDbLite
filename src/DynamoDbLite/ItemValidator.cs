using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.SqliteStores.Models;
using System.Text;

namespace DynamoDbLite;

// The item rules real DynamoDB enforces on every write, with its messages.
internal static class ItemValidator
{
    internal const int MaxItemSizeBytes = 400 * 1024;

    private const int MaxSignificantDigits = 38;
    private const int MaxMagnitudeExponent = 126; // largest magnitude is 9.99...E+125
    private const int MinMagnitudeExponent = -129; // smallest magnitude is 1E-130

    // A whole item: PutItem, a BatchWriteItem put, a TransactWriteItems put, an imported item.
    // A transaction cancels on an index key type mismatch instead of rejecting the request.
    internal static void ValidateItem(
        Dictionary<string, AttributeValue> item,
        KeySchemaInfo keyInfo,
        IReadOnlyList<IndexDefinition> indexes,
        bool indexTypeMismatchCancels = false)
    {
        ValidateAttributeValues(item);
        ValidateTableKey(item, keyInfo);
        if (FindInvalidIndexKey(item, keyInfo.AttributeDefinitions, indexes, updated: false) is { } violation
            && !(indexTypeMismatchCancels && violation.IsTypeMismatch))
            throw Validation.Error(violation.Message);

        ValidateSize(item, "Item size has exceeded the maximum allowed size");
    }

    // The Key of a request that names one item: exactly the table's key attributes.
    internal static void ValidateKey(Dictionary<string, AttributeValue> key, KeySchemaInfo keyInfo)
    {
        ValidateAttributeValues(key);
        if (key.Count != keyInfo.KeySchema.Count
            || !keyInfo.KeySchema.TrueForAll(k => key.ContainsKey(k.AttributeName)))
            throw Validation.Error("The provided key element does not match the schema");

        ValidateTableKey(key, keyInfo);
    }

    internal static void ValidateExpressionAttributeValues(Dictionary<string, AttributeValue>? values)
    {
        if (values is null)
            return;

        foreach (var (name, value) in values)
        {
            if (ExplainInvalidValue(value) is { } reason)
                throw Validation.Error($"ExpressionAttributeValues contains invalid value: {reason} for key {name}");
        }
    }

    // The item an update produces; its values were validated as request input.
    internal static void ValidateUpdatedItem(
        Dictionary<string, AttributeValue> item,
        List<AttributeDefinition> attributeDefinitions,
        IReadOnlyList<IndexDefinition> indexes)
    {
        if (FindInvalidIndexKey(item, attributeDefinitions, indexes, updated: true) is { } violation)
            throw Validation.Error(violation.Message);

        ValidateSize(item, "Item size to update has exceeded the maximum allowed size");
    }

    internal readonly record struct IndexKeyViolation(string Message, bool IsTypeMismatch);

    internal static IndexKeyViolation? FindInvalidIndexKey(
        Dictionary<string, AttributeValue> item,
        List<AttributeDefinition> attributeDefinitions,
        IReadOnlyList<IndexDefinition> indexes,
        bool updated)
    {
        foreach (var index in indexes)
        {
            foreach (var key in index.KeySchema)
            {
                if (!item.TryGetValue(key.AttributeName, out var value))
                    continue;

                var expected = ExpectedType(attributeDefinitions, key.AttributeName);
                var actual = TypeName(value);
                if (actual != expected)
                    return new($"One or more parameter values were invalid: Type mismatch for Index Key {key.AttributeName} Expected: {expected} Actual: {actual} IndexName: {index.IndexName}", true);

                if (EmptyKeyValueKind(value) is { } kind)
                    return new(updated
                        ? $"One or more parameter values are not valid. The update expression attempted to update a secondary index key to a value that is not supported. The AttributeValue for a key attribute cannot contain an empty {kind} value."
                        : $"One or more parameter values are not valid. A value specified for a secondary index key is not supported. The AttributeValue for a key attribute cannot contain an empty {kind} value. IndexName: {index.IndexName}, IndexKey: {key.AttributeName}", false);
            }
        }

        return null;
    }

    private static void ValidateAttributeValues(Dictionary<string, AttributeValue> item)
    {
        foreach (var value in item.Values)
        {
            if (ExplainInvalidValue(value) is { } reason)
                throw Validation.Error(reason);
        }
    }

    private static void ValidateTableKey(Dictionary<string, AttributeValue> item, KeySchemaInfo keyInfo)
    {
        foreach (var key in keyInfo.KeySchema)
        {
            if (!item.TryGetValue(key.AttributeName, out var value))
                throw Validation.Error(
                    $"One or more parameter values were invalid: Missing the key {key.AttributeName} in the item");

            var expected = ExpectedType(keyInfo.AttributeDefinitions, key.AttributeName);
            var actual = TypeName(value);
            if (actual != expected)
                throw Validation.Error(
                    $"One or more parameter values were invalid: Type mismatch for key {key.AttributeName} expected: {expected} actual: {actual}");

            if (EmptyKeyValueKind(value) is { } kind)
                throw Validation.Error(
                    $"One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty {kind} value. Key: {key.AttributeName}");
        }
    }

    private static void ValidateSize(Dictionary<string, AttributeValue> item, string message)
    {
        if (MapSize(item) > MaxItemSizeBytes)
            throw Validation.Error(message);
    }

    private static string ExpectedType(List<AttributeDefinition> attributeDefinitions, string attributeName) =>
        attributeDefinitions.First(a => a.AttributeName == attributeName).AttributeType.Value;

    private static string? EmptyKeyValueKind(AttributeValue value) =>
        value switch
        {
            { S.Length: 0 } => "string",
            { B.Length: 0 } => "binary",
            _ => null,
        };

    // The type the serializer stores the value as; an empty set is still its set type.
    internal static string TypeName(AttributeValue value) =>
        value switch
        {
            { S: not null } => "S",
            { N: not null } => "N",
            { B: not null } => "B",
            { BOOL: not null } => "BOOL",
            { NULL: true } => "NULL",
            { SS.Count: > 0 } => "SS",
            { NS.Count: > 0 } => "NS",
            { BS.Count: > 0 } => "BS",
            { L: not null } => "L",
            { M: not null } => "M",
            { SS: not null } => "SS",
            { NS: not null } => "NS",
            { BS: not null } => "BS",
            _ => "NULL",
        };

    private static string? ExplainInvalidValue(AttributeValue value)
    {
        switch (TypeName(value))
        {
            case "N":
                return ExplainInvalidNumber(value.N);
            case "SS" when value.SS.Count == 0:
                return "One or more parameter values were invalid: An string set  may not be empty";
            case "NS" when value.NS.Count == 0:
                return "One or more parameter values were invalid: An number set  may not be empty";
            case "BS" when value.BS.Count == 0:
                return "One or more parameter values were invalid: Binary sets should not be empty";
            case "NS":
                foreach (var n in value.NS)
                {
                    if (ExplainInvalidNumber(n) is { } reason)
                        return reason;
                }

                return null;
            case "L":
                foreach (var element in value.L)
                {
                    if (ExplainInvalidValue(element) is { } reason)
                        return reason;
                }

                return null;
            case "M":
                foreach (var element in value.M.Values)
                {
                    if (ExplainInvalidValue(element) is { } reason)
                        return reason;
                }

                return null;
            default:
                return null;
        }
    }

    internal static string? ExplainInvalidNumber(string number) =>
        ParseNumber(number) switch
        {
            null => "A value provided cannot be converted into a number",
            { IsZero: true } => null,
            { SignificantDigits: > MaxSignificantDigits } => "Attempting to store more than 38 significant digits in a Number",
            { MagnitudeExponent: > MaxMagnitudeExponent } => "Number overflow. Attempting to store a number with magnitude larger than supported range",
            { MagnitudeExponent: < MinMagnitudeExponent } => "Number underflow. Attempting to store a number with magnitude smaller than supported range",
            _ => null,
        };

    // SignificantDigits excludes leading and trailing zeros; the value lies in
    // [10^(MagnitudeExponent-1), 10^MagnitudeExponent).
    private readonly record struct ParsedNumber(bool IsZero, bool IsNegative, int SignificantDigits, long MagnitudeExponent);

    private static ParsedNumber? ParseNumber(string text)
    {
        var span = text.AsSpan();
        var i = 0;
        var isNegative = false;
        if (i < span.Length && span[i] is '+' or '-')
            isNegative = span[i++] == '-';

        var digitCount = 0;
        var integerDigits = 0;
        var leadingZeros = 0;
        var lastNonZero = -1;
        var seenNonZero = false;
        var seenPoint = false;

        for (; i < span.Length; i++)
        {
            var c = span[i];
            if (c == '.' && !seenPoint)
            {
                seenPoint = true;
                continue;
            }

            if (!char.IsAsciiDigit(c))
                break;

            if (c != '0')
            {
                seenNonZero = true;
                lastNonZero = digitCount;
            }
            else if (!seenNonZero)
            {
                leadingZeros++;
            }

            digitCount++;
            if (!seenPoint)
                integerDigits++;
        }

        if (digitCount == 0)
            return null;

        long exponent = 0;
        if (i < span.Length && span[i] is 'e' or 'E')
        {
            i++;
            var negative = false;
            if (i < span.Length && span[i] is '+' or '-')
                negative = span[i++] == '-';

            var exponentStart = i;
            for (; i < span.Length && char.IsAsciiDigit(span[i]); i++)
                exponent = Math.Min(exponent * 10 + (span[i] - '0'), int.MaxValue);

            if (i == exponentStart)
                return null;

            if (negative)
                exponent = -exponent;
        }

        if (i != span.Length)
            return null;

        return seenNonZero
            ? new ParsedNumber(false, isNegative, lastNonZero - leadingZeros + 1, exponent + integerDigits - leadingZeros)
            : new ParsedNumber(true, false, 0, 0);
    }

    // Item size as documented for DynamoDB: attribute names and values, with 3 bytes for each
    // list or map and 1 byte for each of their elements.
    private static long MapSize(Dictionary<string, AttributeValue> map)
    {
        long size = 0;
        foreach (var (name, value) in map)
            size += Encoding.UTF8.GetByteCount(name) + ValueSize(value);
        return size;
    }

    private static long ValueSize(AttributeValue value) =>
        TypeName(value) switch
        {
            "S" => Encoding.UTF8.GetByteCount(value.S),
            "N" => NumberSize(value.N),
            "B" => value.B.Length,
            "SS" => value.SS.Sum(static s => (long)Encoding.UTF8.GetByteCount(s)),
            "NS" => value.NS.Sum(NumberSize),
            "BS" => value.BS.Sum(static b => b.Length),
            "L" => 3 + value.L.Sum(static e => 1 + ValueSize(e)),
            "M" => 3 + value.M.Sum(static e => 1 + Encoding.UTF8.GetByteCount(e.Key) + ValueSize(e.Value)),
            _ => 1,
        };

    // DynamoDB stores a number as base-100 digits aligned on the decimal point, plus one byte,
    // plus one more when negative.
    private static long NumberSize(string number)
    {
        if (ParseNumber(number) is not { IsZero: false } parsed)
            return 1;

        var highest = parsed.MagnitudeExponent - 1;
        var lowest = highest - parsed.SignificantDigits + 1;
        var pairs = FloorHalf(highest) - FloorHalf(lowest) + 1;
        return pairs + 1 + (parsed.IsNegative ? 1 : 0);
    }

    private static long FloorHalf(long value) => value >> 1;
}
