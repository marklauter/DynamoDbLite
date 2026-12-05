using Amazon.DynamoDBv2.Model;
using System.Globalization;

namespace DynamoDbLite.Expressions;

internal static class UpdateExpressionEvaluator
{
    internal static (Dictionary<string, AttributeValue> Item, HashSet<string> ModifiedKeys) Apply(
        UpdateExpression expression,
        Dictionary<string, AttributeValue> item,
        Dictionary<string, string>? expressionAttributeNames,
        Dictionary<string, AttributeValue>? expressionAttributeValues)
    {
        var modifiedKeys = new HashSet<string>();

        // DynamoDB resolves every list index against the original item, so list elements are
        // removed only after all actions have run.
        var pendingListRemovals = new List<(List<AttributeValue> List, AttributeValue Element)>();

        foreach (var set in expression.Sets)
        {
            var value = ResolveUpdateValue(set.Value, item, expressionAttributeNames, expressionAttributeValues);
            ExpressionHelper.SetAtPath(item, set.Path, value, expressionAttributeNames);
            _ = modifiedKeys.Add(GetTopLevelKey(set.Path, expressionAttributeNames));
        }

        foreach (var remove in expression.Removes)
        {
            RemovePath(item, remove.Path, expressionAttributeNames, pendingListRemovals);
            _ = modifiedKeys.Add(GetTopLevelKey(remove.Path, expressionAttributeNames));
        }

        foreach (var add in expression.Adds)
        {
            var addValue = ResolveValueRef(add.ValueRef, expressionAttributeValues);
            ApplyAdd(item, add.Path, addValue, expressionAttributeNames);
            _ = modifiedKeys.Add(GetTopLevelKey(add.Path, expressionAttributeNames));
        }

        foreach (var delete in expression.Deletes)
        {
            var deleteValue = ResolveValueRef(delete.ValueRef, expressionAttributeValues);
            ApplyDelete(item, delete.Path, deleteValue, expressionAttributeNames, pendingListRemovals);
            _ = modifiedKeys.Add(GetTopLevelKey(delete.Path, expressionAttributeNames));
        }

        foreach (var (list, element) in pendingListRemovals)
        {
            var index = list.FindIndex(e => ReferenceEquals(e, element));
            if (index >= 0)
                list.RemoveAt(index);
        }

        return (item, modifiedKeys);
    }

    private static void RemovePath(
        Dictionary<string, AttributeValue> item,
        AttributePath path,
        Dictionary<string, string>? expressionAttributeNames,
        List<(List<AttributeValue> List, AttributeValue Element)> pendingListRemovals)
    {
        if (path.Elements[^1] is not ListIndexElement indexEl)
        {
            ExpressionHelper.RemoveAtPath(item, path, expressionAttributeNames);
            return;
        }

        var parent = ExpressionHelper.ResolvePath(item, new AttributePath([.. path.Elements.Take(path.Elements.Count - 1)]), expressionAttributeNames);
        if (parent?.L is { } list && indexEl.Index < list.Count)
            pendingListRemovals.Add((list, list[indexEl.Index]));
    }

    private static string GetTopLevelKey(AttributePath path, Dictionary<string, string>? expressionAttributeNames)
    {
        var first = path.Elements[0];
        return first is AttributeNameElement nameEl
            ? ExpressionHelper.ResolveAttributeName(nameEl.Name, expressionAttributeNames)
            : throw new ArgumentException("Expected attribute name as first path element");
    }

    private static AttributeValue ResolveValueRef(
        string valueRef,
        Dictionary<string, AttributeValue>? expressionAttributeValues) =>
        expressionAttributeValues?.TryGetValue(valueRef, out var v) is true
            ? v
            : throw Validation.Error($"An expression attribute value used in expression is not defined; attribute value: {valueRef}");

    private static AttributeValue ResolveUpdateValue(
        UpdateValue updateValue,
        Dictionary<string, AttributeValue> item,
        Dictionary<string, string>? expressionAttributeNames,
        Dictionary<string, AttributeValue>? expressionAttributeValues) =>
        updateValue switch
        {
            PathUpdateValue pathVal => ExpressionHelper.ResolvePath(item, pathVal.Path, expressionAttributeNames)
                ?? throw Validation.Error("The provided expression refers to an attribute that does not exist in the item"),
            ValueRefUpdateValue valueRef => ResolveValueRef(valueRef.ValueRef, expressionAttributeValues),
            ArithmeticUpdateValue arith => EvaluateArithmetic(arith, item, expressionAttributeNames, expressionAttributeValues),
            IfNotExistsUpdateValue ifne => EvaluateIfNotExists(ifne, item, expressionAttributeNames, expressionAttributeValues),
            ListAppendUpdateValue la => EvaluateListAppend(la, item, expressionAttributeNames, expressionAttributeValues),
            _ => throw new ArgumentException($"Unknown update value type: {updateValue.GetType().Name}") // defensive: unreachable from parser
        };

    private static AttributeValue EvaluateArithmetic(
        ArithmeticUpdateValue arith,
        Dictionary<string, AttributeValue> item,
        Dictionary<string, string>? expressionAttributeNames,
        Dictionary<string, AttributeValue>? expressionAttributeValues)
    {
        var left = ResolveUpdateValue(arith.Left, item, expressionAttributeNames, expressionAttributeValues);
        var right = ResolveUpdateValue(arith.Right, item, expressionAttributeNames, expressionAttributeValues);

        var leftNum = decimal.Parse(NumericOperand(left, arith.Operator), CultureInfo.InvariantCulture);
        var rightNum = decimal.Parse(NumericOperand(right, arith.Operator), CultureInfo.InvariantCulture);

        var result = arith.Operator switch
        {
            "+" => leftNum + rightNum,
            "-" => leftNum - rightNum,
            _ => throw new ArgumentException($"Unknown arithmetic operator: {arith.Operator}") // defensive: unreachable from parser
        };

        return new AttributeValue { N = result.ToString(CultureInfo.InvariantCulture) };
    }

    private static string NumericOperand(AttributeValue operand, string op) =>
        operand.N ?? throw Validation.Error(
            $"Invalid UpdateExpression: Incorrect operand type for operator or function; operator or function: {op}, operand type: {ExpressionHelper.GetAttributeType(operand)}");

    private static AttributeValue EvaluateIfNotExists(
        IfNotExistsUpdateValue ifne,
        Dictionary<string, AttributeValue> item,
        Dictionary<string, string>? expressionAttributeNames,
        Dictionary<string, AttributeValue>? expressionAttributeValues)
    {
        var existing = ExpressionHelper.ResolvePath(item, ifne.Path, expressionAttributeNames);
        return existing ?? ResolveUpdateValue(ifne.Default, item, expressionAttributeNames, expressionAttributeValues);
    }

    private static AttributeValue EvaluateListAppend(
        ListAppendUpdateValue la,
        Dictionary<string, AttributeValue> item,
        Dictionary<string, string>? expressionAttributeNames,
        Dictionary<string, AttributeValue>? expressionAttributeValues)
    {
        var first = ResolveUpdateValue(la.First, item, expressionAttributeNames, expressionAttributeValues);
        var second = ResolveUpdateValue(la.Second, item, expressionAttributeNames, expressionAttributeValues);

        var firstList = first.L ?? throw Validation.Error(
            "Invalid UpdateExpression: Incorrect operand type for operator or function; operator or function: list_append, operand type: " + ExpressionHelper.GetAttributeType(first));
        var secondList = second.L ?? throw Validation.Error(
            "Invalid UpdateExpression: Incorrect operand type for operator or function; operator or function: list_append, operand type: " + ExpressionHelper.GetAttributeType(second));

        return new AttributeValue { L = [.. firstList, .. secondList] };
    }

    private static void ApplyAdd(
        Dictionary<string, AttributeValue> item,
        AttributePath path,
        AttributeValue addValue,
        Dictionary<string, string>? expressionAttributeNames)
    {
        var existing = ExpressionHelper.ResolvePath(item, path, expressionAttributeNames);

        if (existing is null)
        {
            // Path doesn't exist — set the value
            ExpressionHelper.SetAtPath(item, path, addValue, expressionAttributeNames);
            return;
        }

        if (existing.N is not null && addValue.N is not null)
        {
            // Numeric add
            var result = decimal.Parse(existing.N, CultureInfo.InvariantCulture)
                       + decimal.Parse(addValue.N, CultureInfo.InvariantCulture);
            existing.N = result.ToString(CultureInfo.InvariantCulture);
        }
        else if (existing.SS is not null && addValue.SS is not null)
        {
            // String set union
            foreach (var s in addValue.SS)
                if (!existing.SS.Contains(s))
                    existing.SS.Add(s);
        }
        else if (existing.NS is not null && addValue.NS is not null)
        {
            // Number set union
            foreach (var n in addValue.NS)
                if (!existing.NS.Contains(n))
                    existing.NS.Add(n);
        }
        else if (existing.BS is not null && addValue.BS is not null)
        {
            // Binary set union
            foreach (var b in addValue.BS)
            {
                if (!ExpressionHelper.BinarySetContains(existing.BS, b))
                    existing.BS.Add(b);
            }
        }
        else
        {
            // ADD onto an existing attribute of an incompatible type — DynamoDB rejects this
            // rather than silently overwriting or ignoring it.
            throw Validation.Error(
                "An operand in the update expression has an incorrect data type");
        }
    }

    private static void ApplyDelete(
        Dictionary<string, AttributeValue> item,
        AttributePath path,
        AttributeValue deleteValue,
        Dictionary<string, string>? expressionAttributeNames,
        List<(List<AttributeValue> List, AttributeValue Element)> pendingListRemovals)
    {
        var existing = ExpressionHelper.ResolvePath(item, path, expressionAttributeNames);
        if (existing is null)
            return;

        int remaining;
        if (existing.SS is { Count: > 0 } && deleteValue.SS is { Count: > 0 })
        {
            foreach (var s in deleteValue.SS)
                _ = existing.SS.Remove(s);
            remaining = existing.SS.Count;
        }
        else if (existing.NS is { Count: > 0 } && deleteValue.NS is { Count: > 0 })
        {
            foreach (var n in deleteValue.NS)
                _ = existing.NS.Remove(n);
            remaining = existing.NS.Count;
        }
        else if (existing.BS is { Count: > 0 } && deleteValue.BS is { Count: > 0 })
        {
            foreach (var b in deleteValue.BS)
                ExpressionHelper.BinarySetRemoveAll(existing.BS, b);
            remaining = existing.BS.Count;
        }
        else
        {
            throw Validation.Error("An operand in the update expression has an incorrect data type");
        }

        // DynamoDB has no empty sets: deleting every element removes the attribute.
        if (remaining == 0)
            RemovePath(item, path, expressionAttributeNames, pendingListRemovals);
    }
}
