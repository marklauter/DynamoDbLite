using Amazon.DynamoDBv2.Model;
using DynamoDbLite.Expressions;
using DynamoDbLite.SqliteStores.Models;
using System.Text;

namespace DynamoDbLite;

// The item rules real DynamoDB enforces on every write, with its messages.
internal static class ItemValidator
{
    private const int MaxItemSizeBytes = 400 * 1024;
    private const int MaxSignificantDigits = 38;
    private const int MaxMagnitudeExponent = 126; // largest magnitude is 9.99...E+125
    private const int MinMagnitudeExponent = -129; // smallest magnitude is 1E-130

    // A whole item: PutItem, a BatchWriteItem put, an imported item. Returns its storage keys.
    internal static (string Pk, string Sk) ValidateItem(
        Dictionary<string, AttributeValue> item,
        KeySchemaInfo keyInfo,
        IReadOnlyList<IndexDefinition> indexes)
    {
        var keys = ValidateItemExceptIndexKeyTypes(item, keyInfo, indexes);
        if (FindIndexKeyTypeMismatch(item, keyInfo.AttributeDefinitions, indexes) is { } mismatch)
            throw Validation.Error(mismatch);

        return keys;
    }

    // A transaction cancels on an index key type mismatch instead of rejecting the request, so it
    // checks that apart with FindIndexKeyTypeMismatch.
    internal static (string Pk, string Sk) ValidateItemExceptIndexKeyTypes(
        Dictionary<string, AttributeValue> item,
        KeySchemaInfo keyInfo,
        IReadOnlyList<IndexDefinition> indexes)
    {
        var size = MeasureItem(item, out var reason);
        if (reason is not null)
            throw Validation.Error(reason);

        ValidateTableKey(item, keyInfo);
        if (FindEmptyIndexKey(item, indexes) is var (index, key, kind))
            throw Validation.Error(
                $"One or more parameter values are not valid. A value specified for a secondary index key is not supported. The AttributeValue for a key attribute cannot contain an empty {kind} value. IndexName: {index}, IndexKey: {key}");

        if (size > MaxItemSizeBytes)
            throw Validation.Error("Item size has exceeded the maximum allowed size");

        return KeyHelper.ExtractKeys(item, keyInfo.KeySchema, keyInfo.AttributeDefinitions);
    }

    // The Key of a request that names one item: exactly the table's key attributes. Returns its
    // storage keys.
    internal static (string Pk, string Sk) ValidateKey(Dictionary<string, AttributeValue> key, KeySchemaInfo keyInfo)
    {
        _ = MeasureItem(key, out var reason);
        if (reason is not null)
            throw Validation.Error(reason);

        if (key.Count != keyInfo.KeySchema.Count)
            throw Validation.Error("The provided key element does not match the schema");

        foreach (var element in keyInfo.KeySchema)
        {
            if (!key.ContainsKey(element.AttributeName))
                throw Validation.Error("The provided key element does not match the schema");
        }

        ValidateTableKey(key, keyInfo);
        return KeyHelper.ExtractKeys(key, keyInfo.KeySchema, keyInfo.AttributeDefinitions);
    }

    internal static void ValidateExpressionAttributeValues(Dictionary<string, AttributeValue>? values)
    {
        if (values is null)
            return;

        foreach (var (name, value) in values)
        {
            string? reason = null;
            _ = Measure(value, ref reason);
            if (reason is not null)
                throw Validation.Error($"ExpressionAttributeValues contains invalid value: {reason} for key {name}");
        }
    }

    // The values of the legacy UpdateItem AttributeUpdates parameter.
    internal static void ValidateAttributeUpdates(Dictionary<string, AttributeValueUpdate>? updates)
    {
        if (updates is null)
            return;

        foreach (var update in updates.Values)
        {
            if (update.Value is null)
                continue;

            string? reason = null;
            _ = Measure(update.Value, ref reason);
            if (reason is not null)
                throw Validation.Error(reason);
        }
    }

    // The item an update produces; its values were validated as request input.
    internal static void ValidateUpdatedItem(
        Dictionary<string, AttributeValue> item,
        List<AttributeDefinition> attributeDefinitions,
        IReadOnlyList<IndexDefinition> indexes)
    {
        if (FindIndexKeyTypeMismatch(item, attributeDefinitions, indexes) is { } mismatch)
            throw Validation.Error(mismatch);

        ValidateUpdatedItemExceptIndexKeyTypes(item, indexes);
    }

    internal static void ValidateUpdatedItemExceptIndexKeyTypes(
        Dictionary<string, AttributeValue> item,
        IReadOnlyList<IndexDefinition> indexes)
    {
        if (FindEmptyIndexKey(item, indexes) is var (_, _, kind))
            throw Validation.Error(
                $"One or more parameter values are not valid. The update expression attempted to update a secondary index key to a value that is not supported. The AttributeValue for a key attribute cannot contain an empty {kind} value.");

        if (MeasureItem(item, out _) > MaxItemSizeBytes)
            throw Validation.Error("Item size to update has exceeded the maximum allowed size");
    }

    internal static string? FindIndexKeyTypeMismatch(
        Dictionary<string, AttributeValue> item,
        List<AttributeDefinition> attributeDefinitions,
        IReadOnlyList<IndexDefinition> indexes)
    {
        foreach (var index in indexes)
        {
            foreach (var key in index.KeySchema)
            {
                if (!item.TryGetValue(key.AttributeName, out var value))
                    continue;

                var expected = ExpectedType(attributeDefinitions, key.AttributeName);
                var actual = ExpressionHelper.GetAttributeType(value);
                if (actual != expected)
                    return $"One or more parameter values were invalid: Type mismatch for Index Key {key.AttributeName} Expected: {expected} Actual: {actual} IndexName: {index.IndexName}";
            }
        }

        return null;
    }

    private static (string Index, string Key, string Kind)? FindEmptyIndexKey(
        Dictionary<string, AttributeValue> item,
        IReadOnlyList<IndexDefinition> indexes)
    {
        foreach (var index in indexes)
        {
            foreach (var key in index.KeySchema)
            {
                if (item.TryGetValue(key.AttributeName, out var value) && EmptyKeyValueKind(value) is { } kind)
                    return (index.IndexName, key.AttributeName, kind);
            }
        }

        return null;
    }

    private static void ValidateTableKey(Dictionary<string, AttributeValue> item, KeySchemaInfo keyInfo)
    {
        foreach (var key in keyInfo.KeySchema)
        {
            if (!item.TryGetValue(key.AttributeName, out var value))
                throw Validation.Error(
                    $"One or more parameter values were invalid: Missing the key {key.AttributeName} in the item");

            var expected = ExpectedType(keyInfo.AttributeDefinitions, key.AttributeName);
            var actual = ExpressionHelper.GetAttributeType(value);
            if (actual != expected)
                throw Validation.Error(
                    $"One or more parameter values were invalid: Type mismatch for key {key.AttributeName} expected: {expected} actual: {actual}");

            if (EmptyKeyValueKind(value) is { } kind)
                throw Validation.Error(
                    $"One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty {kind} value. Key: {key.AttributeName}");
        }
    }

    private static string ExpectedType(List<AttributeDefinition> attributeDefinitions, string attributeName)
    {
        foreach (var definition in attributeDefinitions)
        {
            if (definition.AttributeName == attributeName)
                return definition.AttributeType.Value;
        }

        throw new InvalidOperationException($"Attribute {attributeName} has no definition"); // defensive: CreateTable requires one
    }

    private static string? EmptyKeyValueKind(AttributeValue value) =>
        value switch
        {
            { S.Length: 0 } => "string",
            { B.Length: 0 } => "binary",
            _ => null,
        };

    // One pass over the item: its size as documented for DynamoDB (attribute names and values,
    // 3 bytes for each list or map and 1 byte for each of their elements), and the first value rule
    // it breaks, if any.
    private static long MeasureItem(Dictionary<string, AttributeValue> item, out string? reason)
    {
        reason = null;
        long size = 0;
        foreach (var (name, value) in item)
            size += Encoding.UTF8.GetByteCount(name) + Measure(value, ref reason);
        return size;
    }

    private static long Measure(AttributeValue value, ref string? reason)
    {
        long size = 0;
        switch (ExpressionHelper.GetAttributeType(value))
        {
            case "S":
                return Encoding.UTF8.GetByteCount(value.S);
            case "N":
                return MeasureNumber(value.N, ref reason);
            case "B":
                return value.B.Length;
            case "SS":
                if (value.SS.Count == 0)
                    reason ??= "One or more parameter values were invalid: An string set  may not be empty";
                foreach (var s in value.SS)
                    size += Encoding.UTF8.GetByteCount(s);
                return size;
            case "NS":
                if (value.NS.Count == 0)
                    reason ??= "One or more parameter values were invalid: An number set  may not be empty";
                foreach (var n in value.NS)
                    size += MeasureNumber(n, ref reason);
                return size;
            case "BS":
                if (value.BS.Count == 0)
                    reason ??= "One or more parameter values were invalid: Binary sets should not be empty";
                foreach (var b in value.BS)
                    size += b.Length;
                return size;
            case "L":
                size = 3;
                foreach (var element in value.L)
                    size += 1 + Measure(element, ref reason);
                return size;
            case "M":
                size = 3;
                foreach (var (name, element) in value.M)
                    size += 1 + Encoding.UTF8.GetByteCount(name) + Measure(element, ref reason);
                return size;
            case "NULL" when value.NULL is not true:
                reason ??= value.NULL is false
                    ? "One or more parameter values were invalid: Null attribute value types must have the value of true"
                    : "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes";
                return 1;
            default:
                return 1;
        }
    }

    // DynamoDB stores a number as base-100 digits aligned on the decimal point, plus one byte,
    // plus one more when negative.
    private static long MeasureNumber(string number, ref string? reason)
    {
        var parsed = ParseNumber(number);
        reason ??= parsed switch
        {
            null => "A value provided cannot be converted into a number",
            { IsZero: true } => null,
            { SignificantDigits: > MaxSignificantDigits } => "Attempting to store more than 38 significant digits in a Number",
            { MagnitudeExponent: > MaxMagnitudeExponent } => "Number overflow. Attempting to store a number with magnitude larger than supported range",
            { MagnitudeExponent: < MinMagnitudeExponent } => "Number underflow. Attempting to store a number with magnitude smaller than supported range",
            _ => null,
        };

        if (parsed is not { IsZero: false } n)
            return 1;

        var highest = n.MagnitudeExponent - 1;
        var lowest = highest - n.SignificantDigits + 1;
        return (highest >> 1) - (lowest >> 1) + 2 + (n.IsNegative ? 1 : 0);
    }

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
}
