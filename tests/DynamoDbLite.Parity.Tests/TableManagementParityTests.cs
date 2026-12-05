using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.Parity.Tests.Fixtures;

namespace DynamoDbLite.Parity.Tests;

[Collection("DynamoDbFixtureCollection")]
public sealed class TableManagementParityTests(DynamoDbFixture fixture)
{
    [Theory]
    [BackendData]
    public async Task DescribeTableAsync_returns_ACTIVE_with_supplied_schema(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = await fixture.ClientAsync(backend, ct);
        var tableName = TestTables.UniqueName("desc_tbl");
        await TestTables.CreateAndWaitAsync(client, TestTables.HashKeyStringSortKeyString(tableName), ct);

        var response = await client.DescribeTableAsync(tableName, ct);

        Assert.Equal(tableName, response.Table.TableName);
        Assert.Equal(TableStatus.ACTIVE, response.Table.TableStatus);
        Assert.Equal(2, response.Table.KeySchema.Count);
        Assert.Equal(2, response.Table.AttributeDefinitions.Count);
        Assert.Contains(response.Table.KeySchema, k => k.AttributeName == "PK" && k.KeyType == KeyType.HASH);
        Assert.Contains(response.Table.KeySchema, k => k.AttributeName == "SK" && k.KeyType == KeyType.RANGE);
    }

    [Theory]
    [BackendData]
    public async Task DescribeTableAsync_provisioned_table_reports_throughput_without_change_history(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = await fixture.ClientAsync(backend, ct);
        var tableName = TestTables.UniqueName("pt_prov");
        var request = TestTables.HashKeyString(tableName);
        request.BillingMode = BillingMode.PROVISIONED;
        request.ProvisionedThroughput = new ProvisionedThroughput { ReadCapacityUnits = 5, WriteCapacityUnits = 7 };
        await TestTables.CreateAndWaitAsync(client, request, ct);

        var throughput = (await client.DescribeTableAsync(tableName, ct)).Table.ProvisionedThroughput;

        Assert.Equal(5L, throughput.ReadCapacityUnits);
        Assert.Equal(7L, throughput.WriteCapacityUnits);
        Assert.Equal(0L, throughput.NumberOfDecreasesToday);
        AssertNoThroughputChange(backend, throughput);
    }

    [Theory]
    [BackendData]
    public async Task DescribeTableAsync_on_demand_table_reports_zero_throughput(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = await fixture.ClientAsync(backend, ct);
        var tableName = TestTables.UniqueName("pt_ppr");
        await TestTables.CreateAndWaitAsync(client, TestTables.HashKeyString(tableName), ct);

        var throughput = (await client.DescribeTableAsync(tableName, ct)).Table.ProvisionedThroughput;

        Assert.Equal(0L, throughput.ReadCapacityUnits);
        Assert.Equal(0L, throughput.WriteCapacityUnits);
        Assert.Equal(0L, throughput.NumberOfDecreasesToday);
        AssertNoThroughputChange(backend, throughput);
    }

    // AWS omits LastIncrease/LastDecreaseDateTime until throughput changes;
    // DynamoDB Local always reports the Unix epoch instead.
    private static void AssertNoThroughputChange(ParityBackend backend, ProvisionedThroughputDescription throughput)
    {
        DateTime? expected = backend is ParityBackend.DynamoDbLocal ? DateTime.UnixEpoch : null;
        Assert.Equal(expected, throughput.LastIncreaseDateTime);
        Assert.Equal(expected, throughput.LastDecreaseDateTime);
    }

    [Theory]
    [BackendData]
    public async Task ListTablesAsync_pagination_with_ExclusiveStartTableName(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = await fixture.ClientAsync(backend, ct);

        // Shared prefix is load-bearing: amazon/dynamodb-local accumulates tables across the
        // entire parity run, so we filter the listing to just the two we created to avoid
        // depending on global table count.
        var prefix = TestTables.UniqueName("lst_pg");
        var table1 = $"{prefix}_a";
        var table2 = $"{prefix}_b";
        await TestTables.CreateAndWaitAsync(client, TestTables.HashKeyString(table1), ct);
        await TestTables.CreateAndWaitAsync(client, TestTables.HashKeyString(table2), ct);

        var seen = new HashSet<string>();
        string? cursor = null;
        for (var i = 0; i < 100; i++)
        {
            var request = new ListTablesRequest { Limit = 1 };
            if (cursor is not null)
                request.ExclusiveStartTableName = cursor;

            var page = await client.ListTablesAsync(request, ct);
            foreach (var name in page.TableNames)
            {
                if (name.StartsWith(prefix, StringComparison.Ordinal))
                    _ = seen.Add(name);
            }

            if (page.LastEvaluatedTableName is null)
                break;
            cursor = page.LastEvaluatedTableName;
        }

        Assert.Contains(table1, seen);
        Assert.Contains(table2, seen);
    }

    [Theory]
    [BackendData]
    public async Task UpdateTableAsync_adds_GSI_and_index_becomes_queryable(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = await fixture.ClientAsync(backend, ct);
        var tableName = TestTables.UniqueName("upd_gsi");
        const string indexName = "GsiAddedPostCreate";

        await TestTables.CreateAndWaitAsync(client, TestTables.HashKeyStringSortKeyString(tableName), ct);

        // Pre-existing item must be backfilled into the new GSI.
        _ = await client.PutItemAsync(new PutItemRequest
        {
            TableName = tableName,
            Item = new Dictionary<string, AttributeValue>
            {
                ["PK"] = new() { S = "pk1" },
                ["SK"] = new() { S = "sk1" },
                ["GsiPK"] = new() { S = "gpk1" },
                ["GsiSK"] = new() { S = "gsk1" },
            },
        }, ct);

        _ = await client.UpdateTableAsync(new UpdateTableRequest
        {
            TableName = tableName,
            AttributeDefinitions =
            [
                new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S },
                new AttributeDefinition { AttributeName = "SK", AttributeType = ScalarAttributeType.S },
                new AttributeDefinition { AttributeName = "GsiPK", AttributeType = ScalarAttributeType.S },
                new AttributeDefinition { AttributeName = "GsiSK", AttributeType = ScalarAttributeType.S },
            ],
            GlobalSecondaryIndexUpdates =
            [
                new GlobalSecondaryIndexUpdate
                {
                    Create = new CreateGlobalSecondaryIndexAction
                    {
                        IndexName = indexName,
                        KeySchema =
                        [
                            new KeySchemaElement { AttributeName = "GsiPK", KeyType = KeyType.HASH },
                            new KeySchemaElement { AttributeName = "GsiSK", KeyType = KeyType.RANGE },
                        ],
                        Projection = new Projection { ProjectionType = ProjectionType.ALL },
                    },
                },
            ],
        }, ct);

        await TestTables.WaitForGsiActiveAsync(client, tableName, indexName, ct);

        var describe = await client.DescribeTableAsync(tableName, ct);
        Assert.NotNull(describe.Table.GlobalSecondaryIndexes);
        Assert.Contains(describe.Table.GlobalSecondaryIndexes, g => g.IndexName == indexName);

        var query = await client.QueryAsync(new QueryRequest
        {
            TableName = tableName,
            IndexName = indexName,
            KeyConditionExpression = "GsiPK = :gpk",
            ExpressionAttributeValues = new Dictionary<string, AttributeValue>
            {
                [":gpk"] = new() { S = "gpk1" },
            },
        }, ct);

        _ = Assert.Single(query.Items);
        Assert.Equal("pk1", query.Items[0]["PK"].S);
    }

    [Theory]
    [BackendData]
    public async Task UpdateTableAsync_with_nothing_to_update_throws_ValidationException(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = await fixture.ClientAsync(backend, ct);
        var tableName = TestTables.UniqueName("upd_none");
        await TestTables.CreateAndWaitAsync(client, TestTables.HashKeyString(tableName), ct);

        var empty = await Assert.ThrowsAsync<AmazonDynamoDBException>(() =>
            client.UpdateTableAsync(new UpdateTableRequest { TableName = tableName }, ct));
        var attributesOnly = await Assert.ThrowsAsync<AmazonDynamoDBException>(() =>
            client.UpdateTableAsync(new UpdateTableRequest
            {
                TableName = tableName,
                AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }],
            }, ct));

        foreach (var ex in new[] { empty, attributesOnly })
        {
            Assert.Equal("ValidationException", ex.ErrorCode);
            Assert.Equal("Nothing to update", ex.Message);
        }
    }

    [Theory]
    [BackendData]
    public async Task UpdateTableAsync_with_only_empty_update_lists_throws_ValidationException(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = await fixture.ClientAsync(backend, ct);
        var tableName = TestTables.UniqueName("upd_lists");
        await TestTables.CreateAndWaitAsync(client, TestTables.HashKeyString(tableName), ct);

        UpdateTableRequest[] requests =
        [
            new() { TableName = tableName, GlobalSecondaryIndexUpdates = [] },
            new() { TableName = tableName, ReplicaUpdates = [] },
            new() { TableName = tableName, GlobalTableWitnessUpdates = [] },
            new() { TableName = tableName, VectorIndexUpdates = [] },
        ];

        foreach (var request in requests)
        {
            var ex = await Assert.ThrowsAsync<AmazonDynamoDBException>(() => client.UpdateTableAsync(request, ct));
            Assert.Equal("ValidationException", ex.ErrorCode);
            Assert.Equal("Nothing to update", ex.Message);
        }
    }

    [Theory]
    [BackendData]
    public async Task UpdateTableAsync_GSI_update_without_action_throws_ValidationException(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = await fixture.ClientAsync(backend, ct);
        var tableName = TestTables.UniqueName("upd_noact");
        await TestTables.CreateAndWaitAsync(client, TestTables.HashKeyString(tableName), ct);

        var ex = await Assert.ThrowsAsync<AmazonDynamoDBException>(() =>
            client.UpdateTableAsync(new UpdateTableRequest
            {
                TableName = tableName,
                GlobalSecondaryIndexUpdates = [new GlobalSecondaryIndexUpdate()],
            }, ct));

        Assert.Equal("ValidationException", ex.ErrorCode);
        Assert.Equal("Update global secondary index action is null", ex.Message);
    }

    [Theory]
    [BackendData]
    public async Task UpdateTableAsync_with_nothing_to_update_on_missing_table_throws_ResourceNotFound(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = await fixture.ClientAsync(backend, ct);

        _ = await Assert.ThrowsAsync<ResourceNotFoundException>(() =>
            client.UpdateTableAsync(new UpdateTableRequest { TableName = TestTables.UniqueName("upd_missing") }, ct));
    }

    [Theory]
    [BackendData]
    public async Task UpdateTableAsync_with_only_DeletionProtectionEnabled_is_accepted(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = await fixture.ClientAsync(backend, ct);
        var tableName = TestTables.UniqueName("upd_dp");
        await TestTables.CreateAndWaitAsync(client, TestTables.HashKeyString(tableName), ct);

        var response = await client.UpdateTableAsync(new UpdateTableRequest
        {
            TableName = tableName,
            DeletionProtectionEnabled = false,
        }, ct);

        Assert.Equal(tableName, response.TableDescription.TableName);
    }

    [Theory]
    [BackendData]
    public async Task DeleteTableAsync_removes_from_ListTables_and_DescribeTable_throws_ResourceNotFound(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = await fixture.ClientAsync(backend, ct);
        var tableName = TestTables.UniqueName("del_tbl");
        await TestTables.CreateAndWaitAsync(client, TestTables.HashKeyString(tableName), ct);

        var listBefore = await ListAllTableNamesAsync(client, ct);
        Assert.Contains(tableName, listBefore);

        _ = await client.DeleteTableAsync(tableName, ct);

        var listAfter = await ListAllTableNamesAsync(client, ct);
        Assert.DoesNotContain(tableName, listAfter);

        _ = await Assert.ThrowsAsync<ResourceNotFoundException>(() =>
            client.DescribeTableAsync(tableName, ct));
    }

    [Theory]
    [BackendData]
    public async Task CreateTableAsync_with_one_capacity_value_throws_ValidationException_and_creates_nothing(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = await fixture.ClientAsync(backend, ct);
        var readOnly = TestTables.UniqueName("pt_rcu");
        var zeroRead = TestTables.UniqueName("pt_zero");
        var gsiReadOnly = TestTables.UniqueName("pt_gsi");

        var readOnlyEx = await Assert.ThrowsAsync<AmazonDynamoDBException>(() =>
            client.CreateTableAsync(ProvisionedTable(readOnly, new ProvisionedThroughput { ReadCapacityUnits = 5 }), ct));
#pragma warning disable DynamoDB1003 // a value AWS rejects
        var zeroReadEx = await Assert.ThrowsAsync<AmazonDynamoDBException>(() =>
            client.CreateTableAsync(ProvisionedTable(zeroRead, new ProvisionedThroughput { ReadCapacityUnits = 0, WriteCapacityUnits = 5 }), ct));
#pragma warning restore DynamoDB1003
        var gsiRequest = TestTables.HashKeyStringSortKeyStringWithGsi(gsiReadOnly, "GsiReadOnly");
        gsiRequest.BillingMode = BillingMode.PROVISIONED;
        gsiRequest.ProvisionedThroughput = new ProvisionedThroughput { ReadCapacityUnits = 5, WriteCapacityUnits = 5 };
        gsiRequest.GlobalSecondaryIndexes[0].ProvisionedThroughput = new ProvisionedThroughput { ReadCapacityUnits = 5 };
        var gsiEx = await Assert.ThrowsAsync<AmazonDynamoDBException>(() => client.CreateTableAsync(gsiRequest, ct));

        Assert.Equal("ValidationException", readOnlyEx.ErrorCode);
        Assert.Equal("ValidationException", zeroReadEx.ErrorCode);
        Assert.Equal("ValidationException", gsiEx.ErrorCode);
        var tables = await ListAllTableNamesAsync(client, ct);
        Assert.DoesNotContain(readOnly, tables);
        Assert.DoesNotContain(zeroRead, tables);
        Assert.DoesNotContain(gsiReadOnly, tables);
    }

    [Theory]
    [BackendData]
    public async Task UpdateTableAsync_create_GSI_with_one_capacity_value_throws_ValidationException(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = await fixture.ClientAsync(backend, ct);
        var tableName = TestTables.UniqueName("pt_upd");
        await TestTables.CreateAndWaitAsync(client, ProvisionedTable(tableName, new ProvisionedThroughput { ReadCapacityUnits = 5, WriteCapacityUnits = 5 }), ct);

        var ex = await Assert.ThrowsAsync<AmazonDynamoDBException>(() =>
            client.UpdateTableAsync(new UpdateTableRequest
            {
                TableName = tableName,
                AttributeDefinitions = [new AttributeDefinition { AttributeName = "GsiPK", AttributeType = ScalarAttributeType.S }],
                GlobalSecondaryIndexUpdates =
                [
                    new GlobalSecondaryIndexUpdate
                    {
                        Create = new CreateGlobalSecondaryIndexAction
                        {
                            IndexName = "GsiReadOnly",
                            KeySchema = [new KeySchemaElement { AttributeName = "GsiPK", KeyType = KeyType.HASH }],
                            Projection = new Projection { ProjectionType = ProjectionType.ALL },
                            ProvisionedThroughput = new ProvisionedThroughput { ReadCapacityUnits = 5 },
                        },
                    },
                ],
            }, ct));

        Assert.Equal("ValidationException", ex.ErrorCode);
        Assert.Null((await client.DescribeTableAsync(tableName, ct)).Table.GlobalSecondaryIndexes);
    }

    [Theory]
    [BackendData]
    public async Task CreateTableAsync_on_demand_ignores_one_capacity_value(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = await fixture.ClientAsync(backend, ct);
        var tableName = TestTables.UniqueName("pt_ppr_rcu");
        var request = TestTables.HashKeyString(tableName);
        request.ProvisionedThroughput = new ProvisionedThroughput { ReadCapacityUnits = 5 };
        await TestTables.CreateAndWaitAsync(client, request, ct);

        var throughput = (await client.DescribeTableAsync(tableName, ct)).Table.ProvisionedThroughput;

        Assert.Equal(0L, throughput.ReadCapacityUnits);
        Assert.Equal(0L, throughput.WriteCapacityUnits);
        _ = await client.DeleteTableAsync(tableName, ct);
    }

    private static CreateTableRequest ProvisionedTable(string tableName, ProvisionedThroughput throughput)
    {
        var request = TestTables.HashKeyString(tableName);
        request.BillingMode = BillingMode.PROVISIONED;
        request.ProvisionedThroughput = throughput;
        return request;
    }

    private static async Task<HashSet<string>> ListAllTableNamesAsync(Amazon.DynamoDBv2.IAmazonDynamoDB client, CancellationToken ct)
    {
        var all = new HashSet<string>();
        string? cursor = null;
        for (var i = 0; i < 100; i++)
        {
            var request = new ListTablesRequest();
            if (cursor is not null)
                request.ExclusiveStartTableName = cursor;
            var page = await client.ListTablesAsync(request, ct);
            foreach (var name in page.TableNames)
                _ = all.Add(name);
            if (page.LastEvaluatedTableName is null)
                break;
            cursor = page.LastEvaluatedTableName;
        }

        return all;
    }
}
