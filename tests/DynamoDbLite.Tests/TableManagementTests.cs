using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.SqliteStores;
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

    // ── Provisioned throughput validation ───────────────────────────────

    private const string TableThroughputError = "Table read and write throughput must be at least 1, and cannot be null";
    private const string IndexThroughputError = "Global Secondary Index's read and write throughput must be at least 1, and cannot be null";

    private static readonly Dictionary<string, ProvisionedThroughput> InvalidThroughputShapes = new()
    {
        ["read only"] = new() { ReadCapacityUnits = 5 },
        ["write only"] = new() { WriteCapacityUnits = 5 },
        ["neither"] = new(),
#pragma warning disable DynamoDB1003 // values AWS rejects
        ["zero read"] = new() { ReadCapacityUnits = 0, WriteCapacityUnits = 5 },
        ["negative write"] = new() { ReadCapacityUnits = 5, WriteCapacityUnits = -1 },
#pragma warning restore DynamoDB1003
    };

    public static TheoryData<StoreType, string> InvalidThroughputs() => PerStore(InvalidThroughputShapes.Keys);

    [Theory]
    [MemberData(nameof(InvalidThroughputs))]
    public async Task CreateTableAsync_invalid_throughput_throws_ValidationException_and_creates_nothing(StoreType st, string shape)
    {
        var client = Client(st);
        var ct = TestContext.Current.CancellationToken;
        var request = HashKeyRequest("Partial");
        request.ProvisionedThroughput = InvalidThroughputShapes[shape];

        var ex = await Assert.ThrowsAsync<AmazonDynamoDBException>(() => client.CreateTableAsync(request, ct));

        Assert.Equal("ValidationException", ex.ErrorCode);
        Assert.Equal(TableThroughputError, ex.Message);
        Assert.DoesNotContain("Partial", (await client.ListTablesAsync(ct)).TableNames);
    }

    [Theory]
    [MemberData(nameof(InvalidThroughputs))]
    public async Task CreateTableAsync_invalid_GSI_throughput_throws_ValidationException_and_creates_nothing(StoreType st, string shape)
    {
        var client = Client(st);
        var ct = TestContext.Current.CancellationToken;
        var request = HashKeyRequest("PartialGsi");
        request.ProvisionedThroughput = new ProvisionedThroughput { ReadCapacityUnits = 5, WriteCapacityUnits = 5 };
        request.AttributeDefinitions.Add(new AttributeDefinition { AttributeName = "G", AttributeType = ScalarAttributeType.S });
        request.GlobalSecondaryIndexes =
        [
            new GlobalSecondaryIndex
            {
                IndexName = "ByG",
                KeySchema = [new KeySchemaElement { AttributeName = "G", KeyType = KeyType.HASH }],
                Projection = new Projection { ProjectionType = ProjectionType.ALL },
                ProvisionedThroughput = InvalidThroughputShapes[shape],
            },
        ];

        var ex = await Assert.ThrowsAsync<AmazonDynamoDBException>(() => client.CreateTableAsync(request, ct));

        Assert.Equal("ValidationException", ex.ErrorCode);
        Assert.Equal(IndexThroughputError, ex.Message);
        Assert.DoesNotContain("PartialGsi", (await client.ListTablesAsync(ct)).TableNames);
    }

    [Theory]
    [MemberData(nameof(InvalidThroughputs))]
    public async Task CreateTableAsync_on_demand_ignores_throughput(StoreType st, string shape)
    {
        var client = Client(st);
        var ct = TestContext.Current.CancellationToken;
        var request = HashKeyRequest("OnDemand");
        request.BillingMode = BillingMode.PAY_PER_REQUEST;
        request.ProvisionedThroughput = InvalidThroughputShapes[shape];

        _ = await client.CreateTableAsync(request, ct);

        var throughput = (await client.DescribeTableAsync("OnDemand", ct)).Table.ProvisionedThroughput;
        Assert.Equal(0L, throughput.ReadCapacityUnits);
        Assert.Equal(0L, throughput.WriteCapacityUnits);
        _ = await client.DeleteTableAsync("OnDemand", ct);
    }

    [Theory]
    [MemberData(nameof(InvalidThroughputs))]
    public async Task UpdateTableAsync_create_GSI_with_invalid_throughput_throws_ValidationException_and_creates_nothing(StoreType st, string shape)
    {
        var client = Client(st);
        var ct = TestContext.Current.CancellationToken;
        var request = HashKeyRequest("Provisioned");
        request.ProvisionedThroughput = new ProvisionedThroughput { ReadCapacityUnits = 5, WriteCapacityUnits = 5 };
        _ = await client.CreateTableAsync(request, ct);

        var ex = await Assert.ThrowsAsync<AmazonDynamoDBException>(() =>
            client.UpdateTableAsync(CreateGsiUpdate("Provisioned", InvalidThroughputShapes[shape]), ct));

        Assert.Equal("ValidationException", ex.ErrorCode);
        Assert.Equal(IndexThroughputError, ex.Message);
        Assert.Null((await client.DescribeTableAsync("Provisioned", ct)).Table.GlobalSecondaryIndexes);
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task UpdateTableAsync_create_GSI_on_on_demand_table_ignores_throughput(StoreType st)
    {
        var client = Client(st);
        var ct = TestContext.Current.CancellationToken;
        _ = await CreateSimpleTableAsync(client, "OnDemand");

        var response = await client.UpdateTableAsync(
            CreateGsiUpdate("OnDemand", new ProvisionedThroughput { ReadCapacityUnits = 5 }), ct);

        Assert.Contains(response.TableDescription.GlobalSecondaryIndexes, static g => g.IndexName == "ByG");
    }

    // Tables stored before CreateTable validated throughput may hold a null capacity value.
    [Fact]
    public async Task Stored_null_capacity_value_describes_as_zero()
    {
        var ct = TestContext.Current.CancellationToken;
        using var store = new InMemorySqliteStore(
            new DynamoDbLiteOptions($"Data Source=Test_{Guid.NewGuid():N};Mode=Memory;Cache=Shared"));
        await store.CreateTableAsync(
            "Legacy",
            [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }],
            new ProvisionedThroughput { ReadCapacityUnits = 5 },
            null,
            null,
            ct);

        var description = await store.GetTableDescriptionAsync("Legacy", ct);

        Assert.Equal(5L, description!.ProvisionedThroughput.ReadCapacityUnits);
        Assert.Equal(0L, description.ProvisionedThroughput.WriteCapacityUnits);
    }

    [Fact]
    public async Task UpdateTableAsync_stored_write_capacity_alone_marks_table_provisioned()
    {
        var ct = TestContext.Current.CancellationToken;
        var options = new DynamoDbLiteOptions($"Data Source=Test_{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        using var store = new InMemorySqliteStore(options);
        using var client = new DynamoDbClient(options);
        await store.CreateTableAsync(
            "Legacy",
            [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }],
            new ProvisionedThroughput { WriteCapacityUnits = 5 },
            null,
            null,
            ct);

        var ex = await Assert.ThrowsAsync<AmazonDynamoDBException>(() =>
            client.UpdateTableAsync(CreateGsiUpdate("Legacy", new ProvisionedThroughput { ReadCapacityUnits = 5 }), ct));

        Assert.Equal(IndexThroughputError, ex.Message);
    }

    // ── UpdateTableAsync ───────────────────────────────────────────────

    private static readonly Dictionary<string, Action<UpdateTableRequest>> EmptyUpdateShapes = new()
    {
        ["none"] = static _ => { },
        ["attribute definitions only"] = static r => r.AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }],
        ["empty GSI updates"] = static r => r.GlobalSecondaryIndexUpdates = [],
        ["empty replica updates"] = static r => r.ReplicaUpdates = [],
        ["empty witness updates"] = static r => r.GlobalTableWitnessUpdates = [],
        ["empty vector index updates"] = static r => r.VectorIndexUpdates = [],
    };

    // Each field AWS accepts as an update on its own, keyed by UpdateTableRequest property name.
    private static readonly Dictionary<string, Action<UpdateTableRequest>> SingleFieldUpdateShapes = new()
    {
        [nameof(UpdateTableRequest.BillingMode)] = static r => r.BillingMode = BillingMode.PAY_PER_REQUEST,
        [nameof(UpdateTableRequest.ProvisionedThroughput)] = static r => r.ProvisionedThroughput = new ProvisionedThroughput { ReadCapacityUnits = 1, WriteCapacityUnits = 1 },
        [nameof(UpdateTableRequest.StreamSpecification)] = static r => r.StreamSpecification = new StreamSpecification { StreamEnabled = true, StreamViewType = StreamViewType.NEW_IMAGE },
        [nameof(UpdateTableRequest.SSESpecification)] = static r => r.SSESpecification = new SSESpecification { Enabled = true },
        [nameof(UpdateTableRequest.ReplicaUpdates)] = static r => r.ReplicaUpdates = [new ReplicationGroupUpdate { Create = new CreateReplicationGroupMemberAction { RegionName = "us-west-2" } }],
        [nameof(UpdateTableRequest.GlobalTableWitnessUpdates)] = static r => r.GlobalTableWitnessUpdates = [new GlobalTableWitnessGroupUpdate { Create = new CreateGlobalTableWitnessGroupMemberAction { RegionName = "us-west-2" } }],
        [nameof(UpdateTableRequest.GlobalSecondaryIndexUpdates)] = static r => r.GlobalSecondaryIndexUpdates = [new GlobalSecondaryIndexUpdate { Delete = new DeleteGlobalSecondaryIndexAction { IndexName = "Missing" } }],
        [nameof(UpdateTableRequest.GlobalTableSettingsReplicationMode)] = static r => r.GlobalTableSettingsReplicationMode = GlobalTableSettingsReplicationMode.ENABLED,
        [nameof(UpdateTableRequest.VectorIndexUpdates)] = static r => r.VectorIndexUpdates = [new VectorIndexUpdate { Delete = new DeleteVectorIndexAction { IndexName = "Missing" } }],
        [nameof(UpdateTableRequest.TableClass)] = static r => r.TableClass = TableClass.STANDARD_INFREQUENT_ACCESS,
        [nameof(UpdateTableRequest.DeletionProtectionEnabled)] = static r => r.DeletionProtectionEnabled = false,
        [nameof(UpdateTableRequest.DisassociationProtectionEnabled)] = static r => r.DisassociationProtectionEnabled = false,
        [nameof(UpdateTableRequest.OnDemandThroughput)] = static r => r.OnDemandThroughput = new OnDemandThroughput { MaxReadRequestUnits = 10 },
        [nameof(UpdateTableRequest.WarmThroughput)] = static r => r.WarmThroughput = new WarmThroughput { ReadUnitsPerSecond = 13000 },
    };

    private static TheoryData<StoreType, string> PerStore(IEnumerable<string> shapes)
    {
        var data = new TheoryData<StoreType, string>();
        foreach (var st in new[] { StoreType.DdbLiteFile, StoreType.DdbLite })
        {
            foreach (var shape in shapes)
                data.Add(st, shape);
        }

        return data;
    }

    public static TheoryData<StoreType, string> EmptyUpdates() => PerStore(EmptyUpdateShapes.Keys);

    // GSI updates have their own tests; that row only feeds the property guard.
    public static TheoryData<StoreType, string> SingleFieldUpdates() =>
        PerStore(SingleFieldUpdateShapes.Keys.Where(static k => k != nameof(UpdateTableRequest.GlobalSecondaryIndexUpdates)));

    [Theory]
    [MemberData(nameof(EmptyUpdates))]
    public async Task UpdateTableAsync_nothing_to_update_throws_ValidationException(StoreType st, string shape)
    {
        var client = Client(st);
        _ = await CreateSimpleTableAsync(client, "Empty");
        var request = new UpdateTableRequest { TableName = "Empty" };
        EmptyUpdateShapes[shape](request);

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
    public async Task UpdateTableAsync_GSI_update_without_action_throws_ValidationException(StoreType st)
    {
        var client = Client(st);
        _ = await CreateSimpleTableAsync(client, "NoAction");

        var ex = await Assert.ThrowsAsync<AmazonDynamoDBException>(() =>
            client.UpdateTableAsync(new UpdateTableRequest
            {
                TableName = "NoAction",
                GlobalSecondaryIndexUpdates = [new GlobalSecondaryIndexUpdate()],
            }, TestContext.Current.CancellationToken));

        Assert.Equal("ValidationException", ex.ErrorCode);
        Assert.Equal("Update global secondary index action is null", ex.Message);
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

    [Theory]
    [MemberData(nameof(SingleFieldUpdates))]
    public async Task UpdateTableAsync_single_field_update_is_accepted(StoreType st, string field)
    {
        var client = Client(st);
        _ = await CreateSimpleTableAsync(client, "Single");
        var request = new UpdateTableRequest { TableName = "Single" };
        SingleFieldUpdateShapes[field](request);

        var response = await client.UpdateTableAsync(request, TestContext.Current.CancellationToken);

        Assert.Equal("Single", response.TableDescription.TableName);
    }

    // Fails when an SDK upgrade adds an UpdateTableRequest field, so HasUpdate gets reviewed.
    [Fact]
    public void UpdateTableRequest_every_update_field_is_known()
    {
        string[] notUpdates =
        [
            nameof(UpdateTableRequest.TableName),
            nameof(UpdateTableRequest.AttributeDefinitions),
            nameof(UpdateTableRequest.MultiRegionConsistency),
        ];
        var declared = typeof(UpdateTableRequest)
            .GetProperties(System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.DeclaredOnly)
            .Select(static p => p.Name)
            .Except(notUpdates)
            .Order();

        Assert.Equal(SingleFieldUpdateShapes.Keys.Order(), declared);
    }

    // ── Helpers ─────────────────────────────────────────────────────────

    private static CreateTableRequest HashKeyRequest(string tableName) =>
        new()
        {
            TableName = tableName,
            KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }]
        };

    private static UpdateTableRequest CreateGsiUpdate(string tableName, ProvisionedThroughput throughput) =>
        new()
        {
            TableName = tableName,
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "G", AttributeType = ScalarAttributeType.S }],
            GlobalSecondaryIndexUpdates =
            [
                new GlobalSecondaryIndexUpdate
                {
                    Create = new CreateGlobalSecondaryIndexAction
                    {
                        IndexName = "ByG",
                        KeySchema = [new KeySchemaElement { AttributeName = "G", KeyType = KeyType.HASH }],
                        Projection = new Projection { ProjectionType = ProjectionType.ALL },
                        ProvisionedThroughput = throughput,
                    },
                },
            ],
        };

    private static Task<CreateTableResponse> CreateSimpleTableAsync(DynamoDbClient client, string tableName) =>
        client.CreateTableAsync(HashKeyRequest(tableName), TestContext.Current.CancellationToken);
}
