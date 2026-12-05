using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.SqliteStores.Models;
using System.Globalization;

namespace DynamoDbLite.Expressions;

internal static class KeyHelper
{
    private static ReadOnlySpan<byte> GetSpan(MemoryStream ms) =>
        ms.TryGetBuffer(out var segment) ? segment.AsSpan() : ms.ToArray(); // defensive: AWS SDK MemoryStreams always expose buffer

    internal static (string Pk, string Sk) ExtractKeys(
        Dictionary<string, AttributeValue> item,
        List<KeySchemaElement> keySchema,
        List<AttributeDefinition> attributeDefinitions)
    {
        var hashKey = keySchema.First(static k => k.KeyType == KeyType.HASH);
        var rangeKey = keySchema.FirstOrDefault(static k => k.KeyType == KeyType.RANGE);

        var pk = ExtractKeyValue(item, hashKey.AttributeName, attributeDefinitions);
        var sk = rangeKey is not null
            ? ExtractKeyValue(item, rangeKey.AttributeName, attributeDefinitions)
            : string.Empty;

        return (pk, sk);
    }

    internal static (string Pk, string Sk)? TryExtractIndexKeys(
        Dictionary<string, AttributeValue> item,
        List<KeySchemaElement> keySchema,
        List<AttributeDefinition> attributeDefinitions)
    {
        var hashKey = keySchema.First(static k => k.KeyType == KeyType.HASH);
        if (!item.TryGetValue(hashKey.AttributeName, out _))
            return null;

        var rangeKey = keySchema.FirstOrDefault(static k => k.KeyType == KeyType.RANGE);
        if (rangeKey is not null && !item.TryGetValue(rangeKey.AttributeName, out _))
            return null;

        var pk = ExtractKeyValue(item, hashKey.AttributeName, attributeDefinitions);
        var sk = rangeKey is not null
            ? ExtractKeyValue(item, rangeKey.AttributeName, attributeDefinitions)
            : string.Empty;

        return (pk, sk);
    }

    private static string ExtractKeyValue(
        Dictionary<string, AttributeValue> item,
        string attributeName,
        List<AttributeDefinition> attributeDefinitions)
    {
        var value = item[attributeName];
        var attrDef = attributeDefinitions.First(a => a.AttributeName == attributeName);

        return attrDef.AttributeType.Value switch
        {
            "S" => value.S,
            "N" => CanonicalNumber(value.N),
            "B" => Convert.ToBase64String(GetSpan(value.B)),
            _ => throw Validation.Error($"Unsupported key type: {attrDef.AttributeType.Value}")
        };
    }

    // DynamoDB's form of a number, so equal numbers make one key: plain notation, no leading or
    // trailing zeros ("1.0", "1e0" and "01" are all "1"). Text that is not a number comes back as is.
    internal static string CanonicalNumber(string text)
    {
        var span = text.AsSpan();
        var i = 0;
        var isNegative = false;
        if (i < span.Length && span[i] is '+' or '-')
            isNegative = span[i++] == '-';

        var digits = span.Length <= 256 ? stackalloc char[span.Length] : new char[span.Length];
        var count = 0;
        var integerDigits = 0;
        var seenPoint = false;
        for (; i < span.Length; i++)
        {
            var c = span[i];
            if (c == '.' && !seenPoint)
                seenPoint = true;
            else if (char.IsAsciiDigit(c))
                digits[count++] = c;
            else
                break;

            if (!seenPoint)
                integerDigits = count;
        }

        var exponent = 0;
        if (count == 0
            || i < span.Length && (span[i] is not ('e' or 'E')
                || !int.TryParse(span[(i + 1)..], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out exponent)))
            return text;

        var leadingZeros = digits[..count].IndexOfAnyExcept('0');
        if (leadingZeros < 0)
            return "0";

        var significant = digits[leadingZeros..count].TrimEnd('0');

        // The decimal point sits after this many of the significant digits.
        var point = (long)integerDigits - leadingZeros + exponent;
        if (point is > 200 or < -200)
            return text;

        var sign = isNegative ? "-" : "";
        var digitText = significant.ToString();
        return point <= 0
            ? string.Concat(sign, "0.", new string('0', (int)-point), digitText)
            : point >= digitText.Length
            ? string.Concat(sign, digitText, new string('0', (int)point - digitText.Length))
            : string.Concat(sign, digitText.AsSpan(0, (int)point), ".", digitText.AsSpan((int)point));
    }

    // The item with its N-typed key attributes, table and index, in canonical form, as DynamoDB stores
    // them. Returns the item itself when none changes; never modifies it.
    internal static Dictionary<string, AttributeValue> WithCanonicalKeyNumbers(
        Dictionary<string, AttributeValue> item,
        List<AttributeDefinition> attributeDefinitions)
    {
        var result = item;
        foreach (var definition in attributeDefinitions)
        {
            if (definition.AttributeType != ScalarAttributeType.N
                || !item.TryGetValue(definition.AttributeName, out var value)
                || value.N is null)
                continue;

            var canonical = CanonicalNumber(value.N);
            if (canonical == value.N)
                continue;

            if (ReferenceEquals(result, item))
                result = new Dictionary<string, AttributeValue>(item);

            result[definition.AttributeName] = new AttributeValue { N = canonical };
        }

        return result;
    }

    internal static AttributeValue BuildKeyAttributeValue(string value, ScalarAttributeType type) =>
        type.Value switch
        {
            "S" => new AttributeValue { S = value },
            "N" => new AttributeValue { N = value },
            "B" => new AttributeValue { B = new MemoryStream(Convert.FromBase64String(value)) },
            _ => throw new ArgumentException($"Unsupported key attribute type: {type.Value}")
        };

    internal static Dictionary<string, AttributeValue> BuildLastEvaluatedKey(string pk, string sk, KeySchemaInfo keyInfo)
    {
        var hashKey = keyInfo.KeySchema.First(static k => k.KeyType == KeyType.HASH);
        var rangeKey = keyInfo.KeySchema.FirstOrDefault(static k => k.KeyType == KeyType.RANGE);

        var result = new Dictionary<string, AttributeValue>
        {
            [hashKey.AttributeName] = BuildKeyAttributeValue(pk, keyInfo.AttributeDefinitions.First(a => a.AttributeName == hashKey.AttributeName).AttributeType)
        };

        if (rangeKey is not null)
            result[rangeKey.AttributeName] = BuildKeyAttributeValue(sk, keyInfo.AttributeDefinitions.First(a => a.AttributeName == rangeKey.AttributeName).AttributeType);

        return result;
    }

    internal static Dictionary<string, AttributeValue> BuildIndexLastEvaluatedKey(
        IndexItemRow lastRow,
        KeySchemaInfo indexKeyInfo,
        KeySchemaInfo tableKeyInfo)
    {
        var result = new Dictionary<string, AttributeValue>();

        // Add index keys
        var indexHashKey = indexKeyInfo.KeySchema.First(static k => k.KeyType == KeyType.HASH);
        result[indexHashKey.AttributeName] = BuildKeyAttributeValue(
            lastRow.Pk,
            indexKeyInfo.AttributeDefinitions.First(a => a.AttributeName == indexHashKey.AttributeName).AttributeType);

        var indexRangeKey = indexKeyInfo.KeySchema.FirstOrDefault(static k => k.KeyType == KeyType.RANGE);
        if (indexRangeKey is not null)
            result[indexRangeKey.AttributeName] = BuildKeyAttributeValue(
                lastRow.Sk,
                indexKeyInfo.AttributeDefinitions.First(a => a.AttributeName == indexRangeKey.AttributeName).AttributeType);

        // Add table keys
        var tableHashKey = tableKeyInfo.KeySchema.First(static k => k.KeyType == KeyType.HASH);
        if (!result.ContainsKey(tableHashKey.AttributeName))
            result[tableHashKey.AttributeName] = BuildKeyAttributeValue(
                lastRow.TablePk,
                tableKeyInfo.AttributeDefinitions.First(a => a.AttributeName == tableHashKey.AttributeName).AttributeType);

        var tableRangeKey = tableKeyInfo.KeySchema.FirstOrDefault(static k => k.KeyType == KeyType.RANGE);
        if (tableRangeKey is not null && !result.ContainsKey(tableRangeKey.AttributeName))
            result[tableRangeKey.AttributeName] = BuildKeyAttributeValue(
                lastRow.TableSk,
                tableKeyInfo.AttributeDefinitions.First(a => a.AttributeName == tableRangeKey.AttributeName).AttributeType);

        return result;
    }
}
