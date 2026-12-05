using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.Tests.Fixtures;

namespace DynamoDbLite.Tests;

public sealed class TableManagementTests
    : DynamoDbClientFixture
{
    // ── CreateTableAsync ───────────────────────────────────────────────

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task CreateTableAsync_WithHashKey_ReturnsActiveTable(StoreType st)
    {
        var client = Client(st);

        var response = await client.CreateTableAsync(new CreateTableRequest
        {
            TableName = "Users",
            KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }],
            ProvisionedThroughput = new ProvisionedThroughput { ReadCapacityUnits = 5, WriteCapacityUnits = 5 }
        }, TestContext.Current.CancellationToken);

        Assert.Equal("Users", response.TableDescription.TableName);
        Assert.Equal(TableStatus.ACTIVE, response.TableDescription.TableStatus);
        Assert.Equal(System.Net.HttpStatusCode.OK, response.HttpStatusCode);
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task CreateTableAsync_WithHashAndRangeKey_ReturnsCorrectKeySchema(StoreType st)
    {
        var client = Client(st);

        var response = await client.CreateTableAsync(new CreateTableRequest
        {
            TableName = "Orders",
            KeySchema =
            [
                new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH },
                new KeySchemaElement { AttributeName = "SK", KeyType = KeyType.RANGE }
            ],
            AttributeDefinitions =
            [
                new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S },
                new AttributeDefinition { AttributeName = "SK", AttributeType = ScalarAttributeType.S }
            ],
            ProvisionedThroughput = new ProvisionedThroughput { ReadCapacityUnits = 5, WriteCapacityUnits = 5 }
        }, TestContext.Current.CancellationToken);

        Assert.Equal(2, response.TableDescription.KeySchema.Count);
        Assert.Contains(response.TableDescription.KeySchema, k => k.AttributeName == "PK" && k.KeyType == KeyType.HASH);
        Assert.Contains(response.TableDescription.KeySchema, k => k.AttributeName == "SK" && k.KeyType == KeyType.RANGE);
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task CreateTableAsync_WithSimpleOverload_Succeeds(StoreType st)
    {
        var client = Client(st);

        var response = await client.CreateTableAsync(
            "Products",
            [new KeySchemaElement { AttributeName = "Id", KeyType = KeyType.HASH }],
            [new AttributeDefinition { AttributeName = "Id", AttributeType = ScalarAttributeType.S }],
            new ProvisionedThroughput { ReadCapacityUnits = 1, WriteCapacityUnits = 1 },
            TestContext.Current.CancellationToken);

        Assert.Equal("Products", response.TableDescription.TableName);
        Assert.Equal(TableStatus.ACTIVE, response.TableDescription.TableStatus);
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task CreateTableAsync_DuplicateTable_ThrowsResourceInUseException(StoreType st)
    {
        var client = Client(st);
        _ = await CreateSimpleTableAsync(client, "Dupes");

        _ = await Assert.ThrowsAsync<ResourceInUseException>(() =>
            client.CreateTableAsync(new CreateTableRequest
            {
                TableName = "Dupes",
                KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
                AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }]
            }, TestContext.Current.CancellationToken));
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task CreateTableAsync_NoHashKey_ThrowsAmazonDynamoDBException(StoreType st)
        => _ = await Assert.ThrowsAsync<AmazonDynamoDBException>(() =>
            Client(st).CreateTableAsync(new CreateTableRequest
            {
                TableName = "Bad",
                KeySchema = [new KeySchemaElement { AttributeName = "SK", KeyType = KeyType.RANGE }],
                AttributeDefinitions = [new AttributeDefinition { AttributeName = "SK", AttributeType = ScalarAttributeType.S }]
            }, TestContext.Current.CancellationToken));

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task CreateTableAsync_KeyNotInAttributeDefinitions_ThrowsAmazonDynamoDBException(StoreType st)
        => _ = await Assert.ThrowsAsync<AmazonDynamoDBException>(() =>
            Client(st).CreateTableAsync(new CreateTableRequest
            {
                TableName = "Bad",
                KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
                AttributeDefinitions = [new AttributeDefinition { AttributeName = "Other", AttributeType = ScalarAttributeType.S }]
            }, TestContext.Current.CancellationToken));

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task CreateTableAsync_SetsProvisionedThroughput(StoreType st)
    {
        var client = Client(st);

        var response = await client.CreateTableAsync(new CreateTableRequest
        {
            TableName = "Throughput",
            KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }],
            ProvisionedThroughput = new ProvisionedThroughput { ReadCapacityUnits = 10, WriteCapacityUnits = 20 }
        }, TestContext.Current.CancellationToken);

        Assert.Equal(10, response.TableDescription.ProvisionedThroughput.ReadCapacityUnits);
        Assert.Equal(20, response.TableDescription.ProvisionedThroughput.WriteCapacityUnits);
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task CreateTableAsync_SetsTableArn(StoreType st)
    {
        var client = Client(st);

        var response = await client.CreateTableAsync(new CreateTableRequest
        {
            TableName = "ArnTest",
            KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }]
        }, TestContext.Current.CancellationToken);

        Assert.Equal("arn:aws:dynamodb:local:000000000000:table/ArnTest", response.TableDescription.TableArn);
    }

    // ── DeleteTableAsync ───────────────────────────────────────────────

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task DeleteTableAsync_ExistingTable_ReturnsDeletingStatus(StoreType st)
    {
        var client = Client(st);
        _ = await CreateSimpleTableAsync(client, "ToDelete");

        var response = await client.DeleteTableAsync("ToDelete", TestContext.Current.CancellationToken);

        Assert.Equal("ToDelete", response.TableDescription.TableName);
        Assert.Equal(TableStatus.DELETING, response.TableDescription.TableStatus);
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task DeleteTableAsync_ExistingTable_RemovesFromStore(StoreType st)
    {
        var client = Client(st);
        _ = await CreateSimpleTableAsync(client, "ToRemove");

        _ = await client.DeleteTableAsync("ToRemove", TestContext.Current.CancellationToken);

        _ = await Assert.ThrowsAsync<ResourceNotFoundException>(() =>
            client.DescribeTableAsync("ToRemove", TestContext.Current.CancellationToken));
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task DeleteTableAsync_NonExistentTable_ThrowsResourceNotFoundException(StoreType st)
        => _ = await Assert.ThrowsAsync<ResourceNotFoundException>(() =>
            Client(st).DeleteTableAsync("DoesNotExist", TestContext.Current.CancellationToken));

    // ── DescribeTableAsync ─────────────────────────────────────────────

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task DescribeTableAsync_ExistingTable_ReturnsDescription(StoreType st)
    {
        var client = Client(st);
        _ = await CreateSimpleTableAsync(client, "Described");

        var response = await client.DescribeTableAsync("Described", TestContext.Current.CancellationToken);

        Assert.Equal("Described", response.Table.TableName);
        Assert.Equal(TableStatus.ACTIVE, response.Table.TableStatus);
        _ = Assert.Single(response.Table.KeySchema);
        _ = Assert.Single(response.Table.AttributeDefinitions);
        Assert.True(response.Table.CreationDateTime > DateTime.MinValue);
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task DescribeTableAsync_NonExistentTable_ThrowsResourceNotFoundException(StoreType st)
        => _ = await Assert.ThrowsAsync<ResourceNotFoundException>(() =>
            Client(st).DescribeTableAsync("Ghost", TestContext.Current.CancellationToken));

    // ── ListTablesAsync ────────────────────────────────────────────────

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task ListTablesAsync_NoTables_ReturnsEmptyList(StoreType st)
    {
        var client = Client(st);

        var response = await client.ListTablesAsync(TestContext.Current.CancellationToken);

        Assert.Empty(response.TableNames);
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task ListTablesAsync_MultipleTables_ReturnsAlphabeticalOrder(StoreType st)
    {
        var client = Client(st);
        _ = await CreateSimpleTableAsync(client, "Charlie");
        _ = await CreateSimpleTableAsync(client, "Alpha");
        _ = await CreateSimpleTableAsync(client, "Bravo");

        var response = await client.ListTablesAsync(TestContext.Current.CancellationToken);

        Assert.Equal(["Alpha", "Bravo", "Charlie"], response.TableNames);
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task ListTablesAsync_WithLimit_RespectsLimit(StoreType st)
    {
        var client = Client(st);
        _ = await CreateSimpleTableAsync(client, "AAA");
        _ = await CreateSimpleTableAsync(client, "BBB");
        _ = await CreateSimpleTableAsync(client, "CCC");

        var response = await client.ListTablesAsync(2, TestContext.Current.CancellationToken);

        Assert.Equal(2, response.TableNames.Count);
        Assert.Equal(["AAA", "BBB"], response.TableNames);
        Assert.NotNull(response.LastEvaluatedTableName);
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task ListTablesAsync_Pagination_ReturnsNextPage(StoreType st)
    {
        var client = Client(st);
        _ = await CreateSimpleTableAsync(client, "AAA");
        _ = await CreateSimpleTableAsync(client, "BBB");
        _ = await CreateSimpleTableAsync(client, "CCC");

        var firstPage = await client.ListTablesAsync(2, TestContext.Current.CancellationToken);
        var secondPage = await client.ListTablesAsync(firstPage.LastEvaluatedTableName!, 2, TestContext.Current.CancellationToken);

        Assert.Equal(["CCC"], secondPage.TableNames);
        Assert.Null(secondPage.LastEvaluatedTableName);
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task ListTablesAsync_AllFitInOnePage_NoLastEvaluatedTableName(StoreType st)
    {
        var client = Client(st);
        _ = await CreateSimpleTableAsync(client, "Only");

        var response = await client.ListTablesAsync(TestContext.Current.CancellationToken);

        _ = Assert.Single(response.TableNames);
        Assert.Null(response.LastEvaluatedTableName);
    }

    // ── Disposal ───────────────────────────────────────────────────────

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task Operations_AfterDispose_ThrowObjectDisposedException(StoreType st)
    {
#pragma warning disable IDISP016, IDISP017
        var client = Client(st);
        client.Dispose();

        _ = await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            client.CreateTableAsync(new CreateTableRequest { TableName = "X" }, TestContext.Current.CancellationToken));

        _ = await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            client.DeleteTableAsync("X", TestContext.Current.CancellationToken));

        _ = await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            client.DescribeTableAsync("X", TestContext.Current.CancellationToken));

        _ = await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            client.ListTablesAsync(TestContext.Current.CancellationToken));
#pragma warning restore IDISP016, IDISP017
    }

    // ── ProvisionedThroughputDescription ────────────────────────────────

    [Theory]
    [InlineData(StoreType.DdbLiteFile, 10L, 20L)]
    [InlineData(StoreType.DdbLite, 10L, 20L)]
    [InlineData(StoreType.DdbLiteFile, null, null)]
    [InlineData(StoreType.DdbLite, null, null)]
    public async Task TableDescription_unchanged_throughput_omits_change_dates(StoreType st, long? rcu, long? wcu)
    {
        var client = Client(st);
        var ct = TestContext.Current.CancellationToken;
        var request = new CreateTableRequest
        {
            TableName = "Unchanged",
            KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }]
        };
        if (rcu is not null)
            request.ProvisionedThroughput = new ProvisionedThroughput { ReadCapacityUnits = rcu, WriteCapacityUnits = wcu };
        else
            request.BillingMode = BillingMode.PAY_PER_REQUEST;

        var created = await client.CreateTableAsync(request, ct);
        var described = await client.DescribeTableAsync("Unchanged", ct);
        var updated = await client.UpdateTableAsync(new UpdateTableRequest { TableName = "Unchanged", DeletionProtectionEnabled = false }, ct);
        var deleted = await client.DeleteTableAsync("Unchanged", ct);

        foreach (var throughput in new[]
        {
            created.TableDescription.ProvisionedThroughput,
            described.Table.ProvisionedThroughput,
            updated.TableDescription.ProvisionedThroughput,
            deleted.TableDescription.ProvisionedThroughput,
        })
        {
            Assert.Null(throughput.LastIncreaseDateTime);
            Assert.Null(throughput.LastDecreaseDateTime);
            Assert.Equal(0L, throughput.NumberOfDecreasesToday);
            Assert.Equal(rcu ?? 0, throughput.ReadCapacityUnits);
            Assert.Equal(wcu ?? 0, throughput.WriteCapacityUnits);
        }
    }

    // ── UpdateTableAsync ───────────────────────────────────────────────

    public static TheoryData<StoreType, string> EmptyUpdates()
    {
        var data = new TheoryData<StoreType, string>();
        foreach (var st in new[] { StoreType.DdbLiteFile, StoreType.DdbLite })
        {
            data.Add(st, "none");
            data.Add(st, "attribute definitions only");
            data.Add(st, "empty GSI updates");
            data.Add(st, "empty replica updates");
            data.Add(st, "empty witness updates");
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(EmptyUpdates))]
    public async Task UpdateTableAsync_nothing_to_update_throws_ValidationException(StoreType st, string shape)
    {
        var client = Client(st);
        _ = await CreateSimpleTableAsync(client, "Empty");
        var request = new UpdateTableRequest { TableName = "Empty" };
        switch (shape)
        {
            case "attribute definitions only":
                request.AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }];
                break;
            case "empty GSI updates":
                request.GlobalSecondaryIndexUpdates = [];
                break;
            case "empty replica updates":
                request.ReplicaUpdates = [];
                break;
            case "empty witness updates":
                request.GlobalTableWitnessUpdates = [];
                break;
        }

        var ex = await Assert.ThrowsAsync<AmazonDynamoDBException>(() =>
            client.UpdateTableAsync(request, TestContext.Current.CancellationToken));

        Assert.Equal("ValidationException", ex.ErrorCode);
        Assert.Equal("Nothing to update", ex.Message);
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task UpdateTableAsync_throughput_overload_without_throughput_throws_ValidationException(StoreType st)
    {
        var client = Client(st);
        _ = await CreateSimpleTableAsync(client, "Empty");

        var ex = await Assert.ThrowsAsync<AmazonDynamoDBException>(() =>
            client.UpdateTableAsync("Empty", null!, TestContext.Current.CancellationToken));

        Assert.Equal("ValidationException", ex.ErrorCode);
        Assert.Equal("Nothing to update", ex.Message);
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task UpdateTableAsync_nothing_to_update_on_missing_table_throws_ResourceNotFound(StoreType st)
    {
        var client = Client(st);

        _ = await Assert.ThrowsAsync<ResourceNotFoundException>(() =>
            client.UpdateTableAsync(new UpdateTableRequest { TableName = "Missing" }, TestContext.Current.CancellationToken));
    }

    public static TheoryData<StoreType, string> SingleFieldUpdates()
    {
        var data = new TheoryData<StoreType, string>();
        foreach (var st in new[] { StoreType.DdbLiteFile, StoreType.DdbLite })
        {
            foreach (var field in new[]
            {
                "BillingMode", "ProvisionedThroughput", "StreamSpecification", "SSESpecification",
                "ReplicaUpdates", "GlobalTableWitnessUpdates", "TableClass", "DeletionProtectionEnabled",
                "OnDemandThroughput", "WarmThroughput",
            })
            {
                data.Add(st, field);
            }
        }

        return data;
    }

    // Each field AWS accepts as an update on its own; DynamoDbLite accepts them all, applied or not.
    [Theory]
    [MemberData(nameof(SingleFieldUpdates))]
    public async Task UpdateTableAsync_single_field_update_is_accepted(StoreType st, string field)
    {
        var client = Client(st);
        _ = await CreateSimpleTableAsync(client, "Single");
        var request = new UpdateTableRequest { TableName = "Single" };
        switch (field)
        {
            case "BillingMode":
                request.BillingMode = BillingMode.PAY_PER_REQUEST;
                break;
            case "ProvisionedThroughput":
                request.ProvisionedThroughput = new ProvisionedThroughput { ReadCapacityUnits = 1, WriteCapacityUnits = 1 };
                break;
            case "StreamSpecification":
                request.StreamSpecification = new StreamSpecification { StreamEnabled = true, StreamViewType = StreamViewType.NEW_IMAGE };
                break;
            case "SSESpecification":
                request.SSESpecification = new SSESpecification { Enabled = true };
                break;
            case "ReplicaUpdates":
                request.ReplicaUpdates = [new ReplicationGroupUpdate { Create = new CreateReplicationGroupMemberAction { RegionName = "us-west-2" } }];
                break;
            case "GlobalTableWitnessUpdates":
                request.GlobalTableWitnessUpdates = [new GlobalTableWitnessGroupUpdate { Create = new CreateGlobalTableWitnessGroupMemberAction { RegionName = "us-west-2" } }];
                break;
            case "TableClass":
                request.TableClass = TableClass.STANDARD_INFREQUENT_ACCESS;
                break;
            case "DeletionProtectionEnabled":
                request.DeletionProtectionEnabled = false;
                break;
            case "OnDemandThroughput":
                request.OnDemandThroughput = new OnDemandThroughput { MaxReadRequestUnits = 10 };
                break;
            case "WarmThroughput":
                request.WarmThroughput = new WarmThroughput { ReadUnitsPerSecond = 13000 };
                break;
        }

        var response = await client.UpdateTableAsync(request, TestContext.Current.CancellationToken);

        Assert.Equal("Single", response.TableDescription.TableName);
    }

    // ── Helpers ─────────────────────────────────────────────────────────

    private static Task<CreateTableResponse> CreateSimpleTableAsync(DynamoDbClient client, string tableName) =>
        client.CreateTableAsync(new CreateTableRequest
        {
            TableName = tableName,
            KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }]
        }, TestContext.Current.CancellationToken);
}
