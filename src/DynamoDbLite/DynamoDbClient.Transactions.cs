using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.Expressions;
using DynamoDbLite.SqliteStores;
using DynamoDbLite.SqliteStores.Models;
using System.Net;

namespace DynamoDbLite;

public sealed partial class DynamoDbClient
{
    /// <inheritdoc/>
    public async Task<TransactWriteItemsResponse> TransactWriteItemsAsync(
        TransactWriteItemsRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);
        _ = Validation.Required(request.TransactItems, "transactItems");

        if (request.TransactItems.Count == 0)
            throw Validation.Error(
                "1 validation error detected: Value at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1");

        if (request.TransactItems.Count > MaxTransactItems)
            throw Validation.Error(
                $"1 validation error detected: Value at 'transactItems' failed to satisfy constraint: Member must have length less than or equal to {MaxTransactItems}");

        // Idempotency: check token cache
        if (!string.IsNullOrEmpty(request.ClientRequestToken))
        {
            PurgeExpiredTokens();
            if (transactWriteTokenCache.TryGetValue(request.ClientRequestToken, out var cached)
                && cached.Expiry > DateTime.UtcNow)
                return cached.Response;
        }

        var actions = request.TransactItems;
        var seenKeys = new HashSet<(string, string, string)>(actions.Count);
        var keyInfoByTable = new Dictionary<string, KeySchemaInfo>();
        var indexesByTable = new Dictionary<string, List<IndexDefinition>>();
        var resolvedActions = new List<ResolvedTransactWriteAction>(actions.Count);

        for (var i = 0; i < actions.Count; i++)
        {
            var item = actions[i];
            var actionCount = (item.Put is not null ? 1 : 0)
                + (item.Update is not null ? 1 : 0)
                + (item.Delete is not null ? 1 : 0)
                + (item.ConditionCheck is not null ? 1 : 0);

            if (actionCount != 1)
                throw Validation.Error(
                    "TransactItems can only contain one of ConditionCheck, Put, Update or Delete");

            var extracted = ExtractTransactWriteAction(item);
            _ = Validation.TableName(extracted.TableName);
            ItemValidator.ValidateExpressionAttributeValues(extracted.ExpressionAttributeValues);

            if (extracted.ActionType is TransactActionType.Update
                && string.IsNullOrEmpty(extracted.UpdateExpression))
                throw Validation.Error(
                    "One or more parameter values are not valid. An UpdateExpression is required for the Update action.");

            if (!keyInfoByTable.TryGetValue(extracted.TableName, out var keyInfo))
            {
                keyInfo = await store.GetKeySchemaAsync(extracted.TableName, cancellationToken)
                    ?? throw new ResourceNotFoundException(
                        $"Requested resource not found: Table: {extracted.TableName} not found");
                keyInfoByTable[extracted.TableName] = keyInfo;
                indexesByTable[extracted.TableName] = await store.GetIndexDefinitionsAsync(extracted.TableName, cancellationToken);
            }

            Dictionary<string, AttributeValue> keyDict;
            if (extracted.ActionType is TransactActionType.Put)
            {
                keyDict = Validation.Required(extracted.Item, "item");
                ItemValidator.ValidateItem(keyDict, keyInfo, indexesByTable[extracted.TableName], indexTypeMismatchCancels: true);
            }
            else
            {
                keyDict = Validation.Required(extracted.Key, "key");
                ItemValidator.ValidateKey(keyDict, keyInfo);
            }

            var (pk, sk) = KeyHelper.ExtractKeys(keyDict, keyInfo.KeySchema, keyInfo.AttributeDefinitions);

            if (!seenKeys.Add((extracted.TableName, pk, sk)))
                throw Validation.Error(
                    "Transaction request cannot include multiple operations on one item");

            resolvedActions.Add(new ResolvedTransactWriteAction(
                Index: i,
                TableName: extracted.TableName,
                Pk: pk,
                Sk: sk,
                KeyInfo: keyInfo,
                Key: extracted.Key,
                Item: extracted.Item,
                ConditionExpression: extracted.ConditionExpression,
                ExpressionAttributeNames: extracted.ExpressionAttributeNames,
                ExpressionAttributeValues: extracted.ExpressionAttributeValues,
                UpdateExpression: extracted.UpdateExpression,
                ReturnValuesOnConditionCheckFailure: extracted.ReturnValuesOnConditionCheckFailure,
                ActionType: extracted.ActionType));
        }

        var nowEpoch = SqliteStore.NowEpoch();
        var existingItems = new string?[actions.Count];
        for (var i = 0; i < resolvedActions.Count; i++)
        {
            var ra = resolvedActions[i];
            var needsExisting = ra.ActionType switch
            {
                TransactActionType.Put => !string.IsNullOrEmpty(ra.ConditionExpression),
                TransactActionType.Update => true,
                TransactActionType.Delete => !string.IsNullOrEmpty(ra.ConditionExpression),
                TransactActionType.ConditionCheck => true,
                _ => false
            };

            if (needsExisting)
                existingItems[i] = await store.GetItemAsync(ra.TableName, ra.Pk, ra.Sk, nowEpoch, cancellationToken);
        }

        var cancellationReasons = new CancellationReason[actions.Count];
        var anyFailed = false;

        for (var i = 0; i < resolvedActions.Count; i++)
        {
            var ra = resolvedActions[i];
            if (string.IsNullOrEmpty(ra.ConditionExpression))
            {
                cancellationReasons[i] = new CancellationReason { Code = "None" };
                continue;
            }

            var existingJson = existingItems[i];
            var existingItem = existingJson is not null
                ? AttributeValueSerializer.Deserialize(existingJson)
                : null;

            var conditionAst = Expressions.ConditionExpressionParser.Parse(ra.ConditionExpression);
            var conditionResult = Expressions.ConditionExpressionEvaluator.Evaluate(
                conditionAst, existingItem, ra.ExpressionAttributeNames, ra.ExpressionAttributeValues);

            if (conditionResult)
            {
                cancellationReasons[i] = new CancellationReason { Code = "None" };
            }
            else
            {
                anyFailed = true;
                cancellationReasons[i] = new CancellationReason
                {
                    Code = "ConditionalCheckFailed",
                    Message = "The conditional request failed"
                };

                if (ra.ReturnValuesOnConditionCheckFailure == ReturnValuesOnConditionCheckFailure.ALL_OLD
                    && existingItem is not null)
                    cancellationReasons[i].Item = existingItem;
            }
        }

        if (anyFailed)
            throw new TransactionCanceledException("Transaction cancelled, precondition failed.")
            {
                CancellationReasons = [.. cancellationReasons]
            };

        var computedItems = new Dictionary<string, AttributeValue>?[actions.Count];

        for (var i = 0; i < resolvedActions.Count; i++)
        {
            var ra = resolvedActions[i];
            if (ra.ActionType is TransactActionType.Update)
            {
                var existingJson = existingItems[i];
                // For new items, seed with key attributes from the Key dictionary
                var existingItem = existingJson is not null
                    ? AttributeValueSerializer.Deserialize(existingJson)
                    : new Dictionary<string, AttributeValue>(ra.Key!);

                var updateAst = Expressions.UpdateExpressionParser.Parse(ra.UpdateExpression!);
                var (newItem, modifiedKeys) = Expressions.UpdateExpressionEvaluator.Apply(
                    updateAst, existingItem, ra.ExpressionAttributeNames, ra.ExpressionAttributeValues);

                foreach (var key in ra.KeyInfo.KeySchema)
                {
                    if (modifiedKeys.Contains(key.AttributeName))
                        throw Validation.Error(
                            $"One or more parameter values were invalid: Cannot update attribute {key.AttributeName}. This attribute is part of the key");
                }

                computedItems[i] = newItem;
            }
            else if (ra.ActionType is TransactActionType.Put)
            {
                computedItems[i] = ra.Item;
            }
        }

        // DynamoDB cancels the transaction when a written item breaks an index key rule
        // that only the written item shows.
        var validationReasons = new CancellationReason[actions.Count];
        var anyInvalid = false;
        for (var i = 0; i < resolvedActions.Count; i++)
        {
            var ra = resolvedActions[i];
            var violation = computedItems[i] is { } written
                ? ItemValidator.FindInvalidIndexKey(written, ra.KeyInfo.AttributeDefinitions, indexesByTable[ra.TableName], ra.ActionType is TransactActionType.Update)
                : null;

            if (violation is { } v)
            {
                anyInvalid = true;
                validationReasons[i] = new CancellationReason { Code = "ValidationError", Message = v.Message };
            }
            else
            {
                validationReasons[i] = new CancellationReason { Code = "None" };
            }
        }

        if (anyInvalid)
            throw new TransactionCanceledException(
                $"Transaction cancelled, please refer cancellation reasons for specific reasons [{string.Join(", ", validationReasons.Select(static r => r.Code))}]")
            {
                CancellationReasons = [.. validationReasons]
            };

        for (var i = 0; i < resolvedActions.Count; i++)
        {
            if (resolvedActions[i].ActionType is TransactActionType.Update)
                ItemValidator.ValidateUpdatedItem(computedItems[i]!, resolvedActions[i].KeyInfo.AttributeDefinitions, []);
        }

        var operations = new List<TransactWriteOperation>(resolvedActions.Count);
        var ttlConfigByTable = new Dictionary<string, string?>();

        for (var i = 0; i < resolvedActions.Count; i++)
        {
            var ra = resolvedActions[i];

            if (ra.ActionType is TransactActionType.ConditionCheck)
                continue;

            if (ra.ActionType is TransactActionType.Delete)
            {
                operations.Add(new TransactWriteOperation(ra.TableName, ra.Pk, ra.Sk, null, null, null, IsDelete: true));
            }
            else
            {
                if (!ttlConfigByTable.TryGetValue(ra.TableName, out var ttlAttr))
                {
                    ttlAttr = await store.GetTtlAttributeNameAsync(ra.TableName, cancellationToken);
                    ttlConfigByTable[ra.TableName] = ttlAttr;
                }

                var itemToWrite = computedItems[i]!;
                double? ttlEpoch = ttlAttr is not null && TtlEpochParser.TryParse(itemToWrite, ttlAttr, out var epoch) ? epoch : null;
                var itemJson = AttributeValueSerializer.Serialize(itemToWrite);
                var skNum = ComputeSkNum(ra.Sk, ra.KeyInfo);
                operations.Add(new TransactWriteOperation(ra.TableName, ra.Pk, ra.Sk, skNum, ttlEpoch, itemJson, IsDelete: false));
            }
        }

        // Load index info for affected tables
        Dictionary<string, (List<IndexDefinition> Indexes, List<AttributeDefinition> AttrDefs)>? indexInfoByTable = null;
        var affectedTables = operations.Select(static o => o.TableName).Distinct();

        foreach (var tableName in affectedTables)
        {
            var indexes = indexesByTable[tableName];
            if (indexes.Count > 0)
            {
                indexInfoByTable ??= [];
                indexInfoByTable[tableName] = (indexes, keyInfoByTable[tableName].AttributeDefinitions);
            }
        }

        if (operations.Count > 0)
            await store.TransactWriteItemsAsync(operations, indexInfoByTable, nowEpoch, cancellationToken);

        var response = new TransactWriteItemsResponse { HttpStatusCode = HttpStatusCode.OK };

        // Idempotency: cache response
        if (!string.IsNullOrEmpty(request.ClientRequestToken))
            _ = transactWriteTokenCache.TryAdd(
                request.ClientRequestToken,
                (DateTime.UtcNow.AddMinutes(10), response));

        return response;
    }

    /// <inheritdoc/>
    public async Task<TransactGetItemsResponse> TransactGetItemsAsync(
        TransactGetItemsRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);
        _ = Validation.Required(request.TransactItems, "transactItems");

        if (request.TransactItems.Count == 0)
            throw Validation.Error(
                "1 validation error detected: Value at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1");

        if (request.TransactItems.Count > MaxTransactItems)
            throw Validation.Error(
                $"1 validation error detected: Value at 'transactItems' failed to satisfy constraint: Member must have length less than or equal to {MaxTransactItems}");

        var nowEpoch = SqliteStore.NowEpoch();
        var responses = new List<ItemResponse>(request.TransactItems.Count);
        var cleanedTables = new HashSet<string>();

        foreach (var transactItem in request.TransactItems)
        {
            var get = Validation.Required(transactItem.Get, "get");
            _ = Validation.TableName(get.TableName);
            _ = Validation.Required(get.Key, "key");

            var keyInfo = await store.GetKeySchemaAsync(get.TableName, cancellationToken)
                ?? throw new ResourceNotFoundException(
                    $"Requested resource not found: Table: {get.TableName} not found");

            // Parse the projection expression upfront so a malformed expression throws ValidationException
            // before any item lookup, matching GetItem behavior and real DynamoDB's validation order.
            IReadOnlyList<Expressions.AttributePath>? projectionPaths = null;
            if (!string.IsNullOrEmpty(get.ProjectionExpression))
                projectionPaths = Expressions.ProjectionExpressionParser.Parse(
                    get.ProjectionExpression, get.ExpressionAttributeNames);

            if (cleanedTables.Add(get.TableName))
                await CleanupExpiredItemsSafeAsync(get.TableName, cancellationToken);

            ItemValidator.ValidateKey(get.Key, keyInfo);
            var (pk, sk) = KeyHelper.ExtractKeys(get.Key, keyInfo.KeySchema, keyInfo.AttributeDefinitions);
            var itemJson = await store.GetItemAsync(get.TableName, pk, sk, nowEpoch, cancellationToken);

            if (itemJson is not null)
            {
                var item = AttributeValueSerializer.Deserialize(itemJson);

                if (projectionPaths is not null)
                    item = Expressions.ProjectionExpressionEvaluator.Apply(item, projectionPaths);

                responses.Add(new ItemResponse { Item = item });
            }
            else
            {
                responses.Add(new ItemResponse());
            }
        }

        return new TransactGetItemsResponse
        {
            Responses = responses,
            HttpStatusCode = HttpStatusCode.OK
        };
    }

    private void PurgeExpiredTokens()
    {
        var now = DateTime.UtcNow;
        foreach (var key in transactWriteTokenCache.Keys)
            if (transactWriteTokenCache.TryGetValue(key, out var entry) && entry.Expiry <= now)
                _ = transactWriteTokenCache.TryRemove(key, out _);
    }

    private static ExtractedTransactAction ExtractTransactWriteAction(TransactWriteItem item)
    {
        if (item.Put is not null)
        {
            var p = item.Put;
            return new ExtractedTransactAction(
                TableName: p.TableName,
                Key: null,
                Item: p.Item,
                ConditionExpression: p.ConditionExpression,
                ExpressionAttributeNames: p.ExpressionAttributeNames,
                ExpressionAttributeValues: p.ExpressionAttributeValues,
                UpdateExpression: null,
                ReturnValuesOnConditionCheckFailure: ParseReturnOnFail(p.ReturnValuesOnConditionCheckFailure),
                ActionType: TransactActionType.Put);
        }

        if (item.Update is not null)
        {
            var u = item.Update;
            return new ExtractedTransactAction(
                TableName: u.TableName,
                Key: u.Key,
                Item: null,
                ConditionExpression: u.ConditionExpression,
                ExpressionAttributeNames: u.ExpressionAttributeNames,
                ExpressionAttributeValues: u.ExpressionAttributeValues,
                UpdateExpression: u.UpdateExpression,
                ReturnValuesOnConditionCheckFailure: ParseReturnOnFail(u.ReturnValuesOnConditionCheckFailure),
                ActionType: TransactActionType.Update);
        }

        if (item.Delete is not null)
        {
            var d = item.Delete;
            return new ExtractedTransactAction(
                TableName: d.TableName,
                Key: d.Key,
                Item: null,
                ConditionExpression: d.ConditionExpression,
                ExpressionAttributeNames: d.ExpressionAttributeNames,
                ExpressionAttributeValues: d.ExpressionAttributeValues,
                UpdateExpression: null,
                ReturnValuesOnConditionCheckFailure: ParseReturnOnFail(d.ReturnValuesOnConditionCheckFailure),
                ActionType: TransactActionType.Delete);
        }

        var c = item.ConditionCheck!;
        return new ExtractedTransactAction(
            TableName: c.TableName,
            Key: c.Key,
            Item: null,
            ConditionExpression: c.ConditionExpression,
            ExpressionAttributeNames: c.ExpressionAttributeNames,
            ExpressionAttributeValues: c.ExpressionAttributeValues,
            UpdateExpression: null,
            ReturnValuesOnConditionCheckFailure: ParseReturnOnFail(c.ReturnValuesOnConditionCheckFailure),
            ActionType: TransactActionType.ConditionCheck);
    }

    private static ReturnValuesOnConditionCheckFailure? ParseReturnOnFail(string? value) =>
        string.IsNullOrEmpty(value) ? null
        : value == "ALL_OLD" ? ReturnValuesOnConditionCheckFailure.ALL_OLD
        : ReturnValuesOnConditionCheckFailure.NONE;

    private enum TransactActionType { Put, Update, Delete, ConditionCheck }

    private sealed record ExtractedTransactAction(
        string TableName,
        Dictionary<string, AttributeValue>? Key,
        Dictionary<string, AttributeValue>? Item,
        string? ConditionExpression,
        Dictionary<string, string>? ExpressionAttributeNames,
        Dictionary<string, AttributeValue>? ExpressionAttributeValues,
        string? UpdateExpression,
        ReturnValuesOnConditionCheckFailure? ReturnValuesOnConditionCheckFailure,
        TransactActionType ActionType);

    private sealed record ResolvedTransactWriteAction(
        int Index,
        string TableName,
        string Pk,
        string Sk,
        KeySchemaInfo KeyInfo,
        Dictionary<string, AttributeValue>? Key,
        Dictionary<string, AttributeValue>? Item,
        string? ConditionExpression,
        Dictionary<string, string>? ExpressionAttributeNames,
        Dictionary<string, AttributeValue>? ExpressionAttributeValues,
        string? UpdateExpression,
        ReturnValuesOnConditionCheckFailure? ReturnValuesOnConditionCheckFailure,
        TransactActionType ActionType);
}
