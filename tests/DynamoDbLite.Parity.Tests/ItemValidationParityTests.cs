using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.Parity.Tests.Fixtures;

namespace DynamoDbLite.Parity.Tests;

// Items that break DynamoDB's item rules are rejected with ValidationException on every write
// path. Messages are pinned where dynamodb-local words them as real DynamoDB does; where
// dynamodb-local drops the detail (type mismatch names), only the shared prefix is pinned.
[Collection("DynamoDbFixtureCollection")]
public sealed class ItemValidationParityTests(DynamoDbFixture fixture)
{
    private const string NotANumber = "A value provided cannot be converted into a number";

    private static async Task<(IAmazonDynamoDB Client, string TableName)> CreateTableAsync(
        DynamoDbFixture fixture, ParityBackend backend, CancellationToken ct)
    {
        var client = await fixture.ClientAsync(backend, ct);
        var tableName = TestTables.UniqueName("item_rules");
        var request = TestTables.HashKeyStringSortKeyNumber(tableName);
        request.AttributeDefinitions.Add(new AttributeDefinition { AttributeName = "GK", AttributeType = ScalarAttributeType.S });
        request.GlobalSecondaryIndexes =
        [
            new GlobalSecondaryIndex
            {
                IndexName = "GsiIndex",
                KeySchema = [new KeySchemaElement { AttributeName = "GK", KeyType = KeyType.HASH }],
                Projection = new Projection { ProjectionType = ProjectionType.ALL },
            },
        ];
        await TestTables.CreateAndWaitAsync(client, request, ct);
        return (client, tableName);
    }

    private static Dictionary<string, AttributeValue> Item(string sk, params (string Name, AttributeValue Value)[] attributes)
    {
        var item = new Dictionary<string, AttributeValue> { ["PK"] = new() { S = "pk" }, ["SK"] = new() { N = sk } };
        foreach (var (name, value) in attributes)
            item[name] = value;
        return item;
    }

    private static async Task<string> RejectedMessageAsync(Func<Task> action)
    {
        var ex = await Assert.ThrowsAsync<AmazonDynamoDBException>(action);
        Assert.Equal("ValidationException", ex.ErrorCode);
        return ex.Message;
    }

    public static TheoryData<ParityBackend, string> RejectedItems()
    {
        var data = new TheoryData<ParityBackend, string>();
        foreach (var backend in Enum.GetValues<ParityBackend>())
        {
            foreach (var name in new[] { "MalformedNumberKey", "MalformedNumber", "NumberOverflow", "NumberUnderflow", "EmptyKey", "EmptyIndexKey", "EmptyStringSet", "EmptyNumberSet", "EmptyValue", "NullFalse", "Oversized" })
                data.Add(backend, name);
        }

        return data;
    }

    private static (Dictionary<string, AttributeValue> Item, string Message) Rejected(string name) => name switch
    {
        "MalformedNumberKey" => (Item("abc"), NotANumber),
        "MalformedNumber" => (Item("1", ("n", new() { M = new() { ["x"] = new() { N = "1.2.3" } } })), NotANumber),
        "NumberOverflow" => (Item("1", ("n", new() { N = "1e126" })), "Number overflow. Attempting to store a number with magnitude larger than supported range"),
        "NumberUnderflow" => (Item("1", ("n", new() { N = "1e-131" })), "Number underflow. Attempting to store a number with magnitude smaller than supported range"),
        "EmptyKey" => (new() { ["PK"] = new() { S = "" }, ["SK"] = new() { N = "1" } },
            "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: PK"),
        "EmptyIndexKey" => (Item("1", ("GK", new() { S = "" })),
            "One or more parameter values are not valid. A value specified for a secondary index key is not supported. The AttributeValue for a key attribute cannot contain an empty string value. IndexName: GsiIndex, IndexKey: GK"),
        "EmptyStringSet" => (Item("1", ("s", new() { SS = [] })), "One or more parameter values were invalid: An string set  may not be empty"),
        "EmptyNumberSet" => (Item("1", ("s", new() { NS = [] })), "One or more parameter values were invalid: An number set  may not be empty"),
        "EmptyValue" => (Item("1", ("v", new() { L = [new()] })), "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes"),
        "NullFalse" => (Item("1", ("v", new() { NULL = false })), "One or more parameter values were invalid: Null attribute value types must have the value of true"),
        "Oversized" => (Item("1", ("f", new() { S = new string('x', 409592) })), "Item size has exceeded the maximum allowed size"),
        _ => throw new ArgumentOutOfRangeException(nameof(name), name, null),
    };

    [Theory]
    [MemberData(nameof(RejectedItems))]
    public async Task PutItem_rejects_item(ParityBackend backend, string name)
    {
        var ct = TestContext.Current.CancellationToken;
        var (client, tableName) = await CreateTableAsync(fixture, backend, ct);
        var (item, expected) = Rejected(name);

        var message = await RejectedMessageAsync(() => client.PutItemAsync(new PutItemRequest { TableName = tableName, Item = item }, ct));

        Assert.Equal(expected, message);
    }

    [Theory]
    [MemberData(nameof(RejectedItems))]
    public async Task BatchWriteItem_rejects_item(ParityBackend backend, string name)
    {
        var ct = TestContext.Current.CancellationToken;
        var (client, tableName) = await CreateTableAsync(fixture, backend, ct);
        var (item, expected) = Rejected(name);

        var message = await RejectedMessageAsync(() => client.BatchWriteItemAsync(new BatchWriteItemRequest
        {
            RequestItems = new() { [tableName] = [new WriteRequest { PutRequest = new PutRequest { Item = item } }] },
        }, ct));

        Assert.Equal(expected, message);
    }

    [Theory]
    [MemberData(nameof(RejectedItems))]
    public async Task TransactWriteItems_rejects_item(ParityBackend backend, string name)
    {
        var ct = TestContext.Current.CancellationToken;
        var (client, tableName) = await CreateTableAsync(fixture, backend, ct);
        var (item, expected) = Rejected(name);

        var message = await RejectedMessageAsync(() => client.TransactWriteItemsAsync(new TransactWriteItemsRequest
        {
            TransactItems = [new TransactWriteItem { Put = new Put { TableName = tableName, Item = item } }],
        }, ct));

        Assert.Equal(expected, message);
    }

    [Theory]
    [BackendData]
    public async Task PutItem_rejects_mistyped_index_key(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var (client, tableName) = await CreateTableAsync(fixture, backend, ct);

        var message = await RejectedMessageAsync(() => client.PutItemAsync(new PutItemRequest
        {
            TableName = tableName,
            Item = Item("1", ("GK", new() { N = "1" })),
        }, ct));

        Assert.StartsWith("One or more parameter values were invalid: Type mismatch for Index Key", message, StringComparison.Ordinal);
    }

    [Theory]
    [BackendData]
    public async Task TransactWriteItems_cancels_on_mistyped_index_key(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var (client, tableName) = await CreateTableAsync(fixture, backend, ct);

        var ex = await Assert.ThrowsAsync<TransactionCanceledException>(() => client.TransactWriteItemsAsync(new TransactWriteItemsRequest
        {
            TransactItems =
            [
                new TransactWriteItem { Put = new Put { TableName = tableName, Item = Item("1", ("GK", new() { N = "1" })) } },
                new TransactWriteItem { Put = new Put { TableName = tableName, Item = Item("2") } },
            ],
        }, ct));

        Assert.Equal(["ValidationError", "None"], ex.CancellationReasons.Select(static r => r.Code));
        Assert.StartsWith(
            "One or more parameter values were invalid: Type mismatch for Index Key",
            ex.CancellationReasons[0].Message,
            StringComparison.Ordinal);
    }

    [Theory]
    [BackendData]
    public async Task PutItem_accepts_item_of_exactly_400_KB(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var (client, tableName) = await CreateTableAsync(fixture, backend, ct);

        // PK "pk" (4) + SK 1 (4) + n -1.5 (1 + 4) + l [10.01] (1 + 3 + 1 + 3) + "f" (1) = 22 bytes
        _ = await client.PutItemAsync(new PutItemRequest
        {
            TableName = tableName,
            Item = Item("1",
                ("n", new() { N = "-1.5" }),
                ("l", new() { L = [new() { N = "10.01" }] }),
                ("f", new() { S = new string('x', 409600 - 22) })),
        }, ct);

        var message = await RejectedMessageAsync(() => client.PutItemAsync(new PutItemRequest
        {
            TableName = tableName,
            Item = Item("1",
                ("n", new() { N = "-1.5" }),
                ("l", new() { L = [new() { N = "10.01" }] }),
                ("f", new() { S = new string('x', 409600 - 21) })),
        }, ct));
        Assert.Equal("Item size has exceeded the maximum allowed size", message);
    }

    [Theory]
    [BackendData]
    public async Task UpdateItem_rejects_invalid_values(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var (client, tableName) = await CreateTableAsync(fixture, backend, ct);

        Task Update(Dictionary<string, AttributeValue> key, string expression, AttributeValue value) =>
            client.UpdateItemAsync(new UpdateItemRequest
            {
                TableName = tableName,
                Key = key,
                UpdateExpression = expression,
                ExpressionAttributeValues = new() { [":v"] = value },
            }, ct);

        var key = new Dictionary<string, AttributeValue> { ["PK"] = new() { S = "pk" }, ["SK"] = new() { N = "1" } };

        Assert.Equal(NotANumber, await RejectedMessageAsync(() => Update(new() { ["PK"] = new() { S = "pk" }, ["SK"] = new() { N = "x" } }, "SET a = :v", new() { S = "1" })));
        Assert.Equal(
            "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: PK",
            await RejectedMessageAsync(() => Update(new() { ["PK"] = new() { S = "" }, ["SK"] = new() { N = "1" } }, "SET a = :v", new() { S = "1" })));
        Assert.Equal(
            "ExpressionAttributeValues contains invalid value: A value provided cannot be converted into a number for key :v",
            await RejectedMessageAsync(() => Update(key, "SET a = :v", new() { N = "zz" })));
        Assert.Equal(
            "ExpressionAttributeValues contains invalid value: One or more parameter values were invalid: An string set  may not be empty for key :v",
            await RejectedMessageAsync(() => Update(key, "SET a = :v", new() { SS = [] })));
        Assert.Equal(
            "One or more parameter values are not valid. The update expression attempted to update a secondary index key to a value that is not supported. The AttributeValue for a key attribute cannot contain an empty string value.",
            await RejectedMessageAsync(() => Update(key, "SET GK = :v", new() { S = "" })));
        Assert.StartsWith(
            "One or more parameter values were invalid: Type mismatch for Index Key",
            await RejectedMessageAsync(() => Update(key, "SET GK = :v", new() { N = "1" })),
            StringComparison.Ordinal);
        Assert.Equal(
            "Item size to update has exceeded the maximum allowed size",
            await RejectedMessageAsync(() => Update(key, "SET a = :v", new() { S = new string('x', 409600) })));

        Task LegacyUpdate(AttributeValue value) =>
            client.UpdateItemAsync(new UpdateItemRequest
            {
                TableName = tableName,
                Key = key,
                AttributeUpdates = new() { ["a"] = new AttributeValueUpdate { Action = AttributeAction.PUT, Value = value } },
            }, ct);

        Assert.Equal(NotANumber, await RejectedMessageAsync(() => LegacyUpdate(new() { N = "abc" })));
        Assert.Equal(
            "One or more parameter values were invalid: An string set  may not be empty",
            await RejectedMessageAsync(() => LegacyUpdate(new() { SS = [] })));
    }

    [Theory]
    [BackendData]
    public async Task Missing_required_members_are_ValidationException(ParityBackend backend)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = await fixture.ClientAsync(backend, ct);

        Assert.Contains(
            "Value null at 'tableName' failed to satisfy constraint: Member must not be null",
            await RejectedMessageAsync(() => client.ScanAsync(new ScanRequest(), ct)),
            StringComparison.Ordinal);
        Assert.Contains(
            "Value null at 'transactItems' failed to satisfy constraint: Member must not be null",
            await RejectedMessageAsync(() => client.TransactWriteItemsAsync(new TransactWriteItemsRequest(), ct)),
            StringComparison.Ordinal);
        _ = await RejectedMessageAsync(() => client.CreateTableAsync(new CreateTableRequest
        {
            TableName = TestTables.UniqueName("no_keys"),
            KeySchema = [],
            AttributeDefinitions = [],
            BillingMode = BillingMode.PAY_PER_REQUEST,
        }, ct));
    }
}
