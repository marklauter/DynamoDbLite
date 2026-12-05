using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.SqliteStores.Models;

namespace DynamoDbLite;

public sealed partial class DynamoDbClient
{
    /// <inheritdoc/>
    public Task<CreateTableResponse> CreateTableAsync(
        string tableName,
        List<KeySchemaElement> keySchema,
        List<AttributeDefinition> attributeDefinitions,
        ProvisionedThroughput provisionedThroughput,
        CancellationToken cancellationToken = default) =>
        CreateTableAsync(new CreateTableRequest
        {
            TableName = tableName,
            KeySchema = keySchema,
            AttributeDefinitions = attributeDefinitions,
            ProvisionedThroughput = provisionedThroughput
        }, cancellationToken);

    /// <inheritdoc/>
    public async Task<CreateTableResponse> CreateTableAsync(
        CreateTableRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);
        _ = Validation.TableName(request.TableName);

        var (gsiDefs, lsiDefs) = ValidateTableDefinition(request);

        // Throws ResourceInUseException when the table exists.
        await store.CreateTableAsync(
            request.TableName,
            request.KeySchema,
            request.AttributeDefinitions,
            IsOnDemand(request.BillingMode) ? null : request.ProvisionedThroughput,
            gsiDefs,
            lsiDefs,
            cancellationToken);

        if (request.Tags is { Count: > 0 })
        {
            ValidateTags(request.Tags);
            if (request.Tags.Count > MaxTagsPerResource)
                throw Validation.Error(
                    $"One or more parameter values were invalid: Too many tags: {request.Tags.Count}, maximum is {MaxTagsPerResource}");
            await store.SetTagsAsync(request.TableName,
                [.. request.Tags.Select(static t => (t.Key, t.Value))], cancellationToken);
        }

        var description = await store.GetTableDescriptionAsync(request.TableName, cancellationToken);

        return new CreateTableResponse
        {
            TableDescription = description,
            HttpStatusCode = System.Net.HttpStatusCode.OK
        };
    }

    /// <inheritdoc/>
    public Task<DeleteTableResponse> DeleteTableAsync(
        string tableName,
        CancellationToken cancellationToken = default) =>
        DeleteTableAsync(new DeleteTableRequest { TableName = tableName }, cancellationToken);

    /// <inheritdoc/>
    public async Task<DeleteTableResponse> DeleteTableAsync(
        DeleteTableRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);
        _ = Validation.Required(request.TableName, "tableName");

        var description = await store.GetTableDescriptionAsync(request.TableName, cancellationToken)
            ?? throw Validation.TableNotFound(request.TableName);

        await store.DeleteTableAsync(request.TableName, cancellationToken);

        description.TableStatus = TableStatus.DELETING;

        return new DeleteTableResponse
        {
            TableDescription = description,
            HttpStatusCode = System.Net.HttpStatusCode.OK
        };
    }

    /// <inheritdoc/>
    public Task<DescribeTableResponse> DescribeTableAsync(
        string tableName,
        CancellationToken cancellationToken = default) =>
        DescribeTableAsync(new DescribeTableRequest { TableName = tableName }, cancellationToken);

    /// <inheritdoc/>
    public async Task<DescribeTableResponse> DescribeTableAsync(
        DescribeTableRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);
        _ = Validation.Required(request.TableName, "tableName");

        var description = await store.GetTableDescriptionAsync(request.TableName, cancellationToken)
            ?? throw Validation.TableNotFound(request.TableName);

        return new DescribeTableResponse
        {
            Table = description,
            HttpStatusCode = System.Net.HttpStatusCode.OK
        };
    }

    /// <inheritdoc/>
    public Task<ListTablesResponse> ListTablesAsync(
        CancellationToken cancellationToken = default) =>
        ListTablesAsync(new ListTablesRequest(), cancellationToken);

    /// <inheritdoc/>
    public Task<ListTablesResponse> ListTablesAsync(
        string exclusiveStartTableName,
        CancellationToken cancellationToken = default) =>
        ListTablesAsync(new ListTablesRequest
        {
            ExclusiveStartTableName = exclusiveStartTableName
        }, cancellationToken);

    /// <inheritdoc/>
    public Task<ListTablesResponse> ListTablesAsync(
        string exclusiveStartTableName,
        int? limit,
        CancellationToken cancellationToken = default) =>
        ListTablesAsync(new ListTablesRequest
        {
            ExclusiveStartTableName = exclusiveStartTableName,
            Limit = limit ?? DefaultListTablesLimit
        }, cancellationToken);

    /// <inheritdoc/>
    public Task<ListTablesResponse> ListTablesAsync(
        int? limit,
        CancellationToken cancellationToken = default) =>
        ListTablesAsync(new ListTablesRequest { Limit = limit ?? DefaultListTablesLimit }, cancellationToken);

    /// <inheritdoc/>
    public async Task<ListTablesResponse> ListTablesAsync(
        ListTablesRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);

        var limit = request.Limit is > 0 ? request.Limit.Value : DefaultListTablesLimit;
        var fetchLimit = limit + 1;

        var names = await store.ListTableNamesAsync(
            string.IsNullOrEmpty(request.ExclusiveStartTableName)
                ? null
                : request.ExclusiveStartTableName,
            fetchLimit,
            cancellationToken);

        string? lastEvaluatedTableName = null;
        if (names.Count > limit)
        {
            lastEvaluatedTableName = names[limit - 1];
            names = names.GetRange(0, limit);
        }

        return new ListTablesResponse
        {
            TableNames = names,
            LastEvaluatedTableName = lastEvaluatedTableName,
            HttpStatusCode = System.Net.HttpStatusCode.OK
        };
    }

    // The table definition checks of CreateTable, shared with ImportTable so that an import
    // rejects exactly the definitions CreateTable would, before it touches table state.
    private static (List<IndexDefinition>? Gsis, List<IndexDefinition>? Lsis) ValidateTableDefinition(
        CreateTableRequest request)
    {
        ValidateKeySchema(request.KeySchema, request.AttributeDefinitions);

        var gsiDefs = ValidateAndConvertGsiDefinitions(request.GlobalSecondaryIndexes, request.AttributeDefinitions);
        var lsiDefs = ValidateAndConvertLsiDefinitions(request.LocalSecondaryIndexes, request.KeySchema, request.AttributeDefinitions);

        ValidateAttributeDefinitionsCoverage(request.KeySchema, request.GlobalSecondaryIndexes, request.LocalSecondaryIndexes, request.AttributeDefinitions);

        if (!IsOnDemand(request.BillingMode))
        {
            ValidateThroughput(request.ProvisionedThroughput, TableThroughputError);
            foreach (var gsi in request.GlobalSecondaryIndexes ?? [])
                ValidateThroughput(gsi.ProvisionedThroughput, IndexThroughputError);
        }

        return (gsiDefs, lsiDefs);
    }

    private const string TableThroughputError = "Table read and write throughput must be at least 1, and cannot be null";
    private const string IndexThroughputError = "Global Secondary Index's read and write throughput must be at least 1, and cannot be null";

    // On-demand tables ignore ProvisionedThroughput, as DynamoDB Local does.
    private static bool IsOnDemand(BillingMode? billingMode) =>
        billingMode == BillingMode.PAY_PER_REQUEST;

    private static void ValidateThroughput(ProvisionedThroughput? throughput, string message)
    {
        if (throughput is not null
            && (throughput.ReadCapacityUnits is not >= 1 || throughput.WriteCapacityUnits is not >= 1))
            throw Validation.Error(message);
    }

    private static void ValidateKeySchema(
            List<KeySchemaElement> keySchema,
            List<AttributeDefinition> attributeDefinitions)
    {
        _ = Validation.Required(keySchema, "keySchema");
        _ = Validation.Required(attributeDefinitions, "attributeDefinitions");

        if (keySchema.Count is 0 or > 2)
            throw Validation.Error(
                "1 or 2 key schema elements are required.");

        var hashCount = 0;
        var rangeCount = 0;
        var keyAttributeNames = new HashSet<string>(keySchema.Count);

        foreach (var k in keySchema)
        {
            if (k.KeyType == KeyType.HASH)
                hashCount++;
            else if (k.KeyType == KeyType.RANGE)
                rangeCount++;
            _ = keyAttributeNames.Add(k.AttributeName);
        }

        if (hashCount is not 1)
            throw Validation.Error(
                "Exactly one HASH key is required in the key schema.");

        if (rangeCount > 1)
            throw Validation.Error(
                "At most one RANGE key is allowed in the key schema.");

        var definedAttributeNames = new HashSet<string>(attributeDefinitions.Count);
        foreach (var a in attributeDefinitions)
            _ = definedAttributeNames.Add(a.AttributeName);

        if (!keyAttributeNames.IsSubsetOf(definedAttributeNames))
        {
            var missing = keyAttributeNames.Except(definedAttributeNames);
            throw Validation.Error(
                $"Key schema attribute(s) not defined in attribute definitions: {string.Join(", ", missing)}");
        }
    }

    private static List<IndexDefinition>? ValidateAndConvertGsiDefinitions(
        List<GlobalSecondaryIndex>? gsis,
        List<AttributeDefinition> attributeDefinitions)
    {
        if (gsis is not { Count: > 0 })
            return null;

        if (gsis.Count > 5)
            throw Validation.Error(
                "One or more parameter values were invalid: GlobalSecondaryIndex count exceeds the per-table limit of 5");

        var indexNames = new HashSet<string>();
        var result = new List<IndexDefinition>(gsis.Count);

        foreach (var gsi in gsis)
        {
            _ = Validation.RequiredName(gsi.IndexName, "indexName");

            if (!indexNames.Add(gsi.IndexName))
                throw Validation.Error(
                    $"One or more parameter values were invalid: Duplicate index name: {gsi.IndexName}");

            ValidateIndexKeySchema(gsi.KeySchema, attributeDefinitions, gsi.IndexName);

            var projectionType = gsi.Projection?.ProjectionType?.Value ?? "ALL";
            var nonKeyAttrs = gsi.Projection?.NonKeyAttributes;

            result.Add(new IndexDefinition(
                gsi.IndexName,
                IsGlobal: true,
                gsi.KeySchema,
                projectionType,
                nonKeyAttrs));
        }

        return result;
    }

    private static List<IndexDefinition>? ValidateAndConvertLsiDefinitions(
        List<LocalSecondaryIndex>? lsis,
        List<KeySchemaElement> tableKeySchema,
        List<AttributeDefinition> attributeDefinitions)
    {
        if (lsis is not { Count: > 0 })
            return null;

        if (lsis.Count > 5)
            throw Validation.Error(
                "One or more parameter values were invalid: LocalSecondaryIndex count exceeds the per-table limit of 5");

        var tableHashKey = tableKeySchema.First(static k => k.KeyType == KeyType.HASH).AttributeName;
        var indexNames = new HashSet<string>();
        var result = new List<IndexDefinition>(lsis.Count);

        foreach (var lsi in lsis)
        {
            _ = Validation.RequiredName(lsi.IndexName, "indexName");

            if (!indexNames.Add(lsi.IndexName))
                throw Validation.Error(
                    $"One or more parameter values were invalid: Duplicate index name: {lsi.IndexName}");

            ValidateIndexKeySchema(lsi.KeySchema, attributeDefinitions, lsi.IndexName);

            var lsiHashKey = lsi.KeySchema.First(static k => k.KeyType == KeyType.HASH).AttributeName;
            if (lsiHashKey != tableHashKey)
                throw Validation.Error(
                    $"One or more parameter values were invalid: Table KeySchema: The AttributeValue for a key attribute for the table must match the AttributeValue for the LSI key schema. Key: {tableHashKey}");

            var projectionType = lsi.Projection?.ProjectionType?.Value ?? "ALL";
            var nonKeyAttrs = lsi.Projection?.NonKeyAttributes;

            result.Add(new IndexDefinition(
                lsi.IndexName,
                IsGlobal: false,
                lsi.KeySchema,
                projectionType,
                nonKeyAttrs));
        }

        return result;
    }

    private static void ValidateIndexKeySchema(
        List<KeySchemaElement> keySchema,
        List<AttributeDefinition> attributeDefinitions,
        string indexName)
    {
        if (keySchema is not { Count: > 0 and <= 2 })
            throw Validation.Error(
                $"One or more parameter values were invalid: Index {indexName} requires 1 or 2 key schema elements");

        var hashCount = 0;
        var definedNames = new HashSet<string>(attributeDefinitions.Count);
        foreach (var a in attributeDefinitions)
            _ = definedNames.Add(a.AttributeName);

        foreach (var key in keySchema)
        {
            if (key.KeyType == KeyType.HASH)
                hashCount++;

            if (!definedNames.Contains(key.AttributeName))
                throw Validation.Error(
                    $"One or more parameter values were invalid: Index key attribute {key.AttributeName} is not defined in AttributeDefinitions");
        }

        if (hashCount is not 1)
            throw Validation.Error(
                $"One or more parameter values were invalid: Index {indexName} requires exactly one HASH key");
    }

    private static void ValidateAttributeDefinitionsCoverage(
        List<KeySchemaElement> tableKeySchema,
        List<GlobalSecondaryIndex>? gsis,
        List<LocalSecondaryIndex>? lsis,
        List<AttributeDefinition> attributeDefinitions)
    {
        var referencedAttrs = new HashSet<string>(tableKeySchema.Select(static k => k.AttributeName));

        if (gsis is not null)
            foreach (var gsi in gsis)
                foreach (var key in gsi.KeySchema)
                    _ = referencedAttrs.Add(key.AttributeName);

        if (lsis is not null)
            foreach (var lsi in lsis)
                foreach (var key in lsi.KeySchema)
                    _ = referencedAttrs.Add(key.AttributeName);

        var definedAttrs = attributeDefinitions.Select(static a => a.AttributeName).ToHashSet();

        if (!definedAttrs.SetEquals(referencedAttrs))
        {
            var unused = definedAttrs.Except(referencedAttrs);
            if (unused.Any())
                throw Validation.Error(
                    $"One or more parameter values were invalid: Number of attributes in KeySchema does not match the number defined in AttributeDefinitions");
        }
    }

    /// <inheritdoc/>
    public Task<UpdateTableResponse> UpdateTableAsync(
        string tableName,
        ProvisionedThroughput provisionedThroughput,
        CancellationToken cancellationToken = default) =>
        UpdateTableAsync(new UpdateTableRequest
        {
            TableName = tableName,
            ProvisionedThroughput = provisionedThroughput
        }, cancellationToken);

    /// <inheritdoc/>
    public async Task<UpdateTableResponse> UpdateTableAsync(
        UpdateTableRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);
        _ = Validation.Required(request.TableName, "tableName");

        var description = await store.GetTableDescriptionAsync(request.TableName, cancellationToken)
            ?? throw Validation.TableNotFound(request.TableName);

        if (!HasUpdate(request))
            throw Validation.Error("Nothing to update");

        if (request.GlobalSecondaryIndexUpdates?.Exists(static u => u.Create is null && u.Update is null && u.Delete is null) == true)
            throw Validation.Error("Update global secondary index action is null");

        // Only a provisioned table stores throughput, so stored throughput marks one.
        if (description.ProvisionedThroughput is { ReadCapacityUnits: > 0 } or { WriteCapacityUnits: > 0 })
        {
            foreach (var update in request.GlobalSecondaryIndexUpdates ?? [])
                ValidateThroughput(update.Create?.ProvisionedThroughput, IndexThroughputError);
        }

        if (request.GlobalSecondaryIndexUpdates is { Count: > 0 })
        {
            var tableKeyInfo = await store.GetKeySchemaAsync(request.TableName, cancellationToken)!;
            var allIndexes = await store.GetIndexDefinitionsAsync(request.TableName, cancellationToken);
            var gsiDefs = allIndexes.Where(static i => i.IsGlobal).ToList();

            // Merge new attribute definitions if provided
            var attrDefs = request.AttributeDefinitions is { Count: > 0 }
                ? request.AttributeDefinitions
                : tableKeyInfo!.AttributeDefinitions;

            foreach (var update in request.GlobalSecondaryIndexUpdates)
            {
                if (update.Create is not null)
                {
                    if (gsiDefs.Count >= 5)
                        throw Validation.Error(
                            "One or more parameter values were invalid: GlobalSecondaryIndex count exceeds the per-table limit of 5");

                    if (gsiDefs.Any(g => g.IndexName == update.Create.IndexName))
                        throw Validation.Error(
                            $"One or more parameter values were invalid: Duplicate index name: {update.Create.IndexName}");

                    // Validate key schema attributes exist in attribute definitions
                    var definedNames = attrDefs.Select(static a => a.AttributeName).ToHashSet();
                    foreach (var key in update.Create.KeySchema)
                    {
                        if (!definedNames.Contains(key.AttributeName))
                            throw Validation.Error(
                                $"One or more parameter values were invalid: Index key attribute {key.AttributeName} is not defined in AttributeDefinitions");
                    }

                    var projectionType = update.Create.Projection?.ProjectionType?.Value ?? "ALL";
                    var nonKeyAttrs = update.Create.Projection?.NonKeyAttributes;
                    var newIdx = new IndexDefinition(
                        update.Create.IndexName, true, update.Create.KeySchema, projectionType, nonKeyAttrs);
                    gsiDefs.Add(newIdx);

                    var existingItems = await store.GetAllItemsAsync(request.TableName, cancellationToken);
                    var ttlAttrForBackfill = await store.GetTtlAttributeNameAsync(request.TableName, cancellationToken);
                    var updatedAttrDefs = request.AttributeDefinitions is { Count: > 0 }
                        ? request.AttributeDefinitions
                        : null;

                    await store.CreateGsiWithBackfillAsync(
                        request.TableName, newIdx, gsiDefs, attrDefs,
                        existingItems, ttlAttrForBackfill, updatedAttrDefs, cancellationToken);
                }
                else if (update.Delete is not null)
                {
                    var toRemove = gsiDefs.FirstOrDefault(g => g.IndexName == update.Delete.IndexName)
                        ?? throw Validation.Error(
                            $"The table does not have the specified index: {update.Delete.IndexName}");

                    _ = gsiDefs.Remove(toRemove);

                    await store.DeleteGsiAsync(
                        request.TableName, update.Delete.IndexName, gsiDefs, cancellationToken);
                }
                // Update (throughput changes) → no-op for local emulator
            }

            description = await store.GetTableDescriptionAsync(request.TableName, cancellationToken);
        }

        return new UpdateTableResponse
        {
            TableDescription = description,
            HttpStatusCode = System.Net.HttpStatusCode.OK
        };
    }

    // AttributeDefinitions and MultiRegionConsistency only qualify other updates.
    private static bool HasUpdate(UpdateTableRequest request) =>
        request.ProvisionedThroughput is not null
        || request.BillingMode is not null
        || request.StreamSpecification is not null
        || request.GlobalSecondaryIndexUpdates is { Count: > 0 }
        || request.SSESpecification is not null
        || request.ReplicaUpdates is { Count: > 0 }
        || request.GlobalTableWitnessUpdates is { Count: > 0 }
        || request.GlobalTableSettingsReplicationMode is not null
        || request.VectorIndexUpdates is { Count: > 0 }
        || request.TableClass is not null
        || request.DeletionProtectionEnabled is not null
        || request.DisassociationProtectionEnabled is not null
        || request.OnDemandThroughput is not null
        || request.WarmThroughput is not null;
}
