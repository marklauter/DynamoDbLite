using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.Tests.Fixtures;

namespace DynamoDbLite.Tests;

// DynamoDB treats equal numbers as one key, whatever form they are written in.
public sealed class NumberKeyCanonicalTests
    : DynamoDbClientFixture
{
    protected override async ValueTask SetupAsync(CancellationToken ct)
    {
        foreach (var st in new[] { StoreType.DdbLite, StoreType.DdbLiteFile })
        {
            await CreateNumericSortKeyTableAsync(Client(st), TestTableName, ct);
            _ = await Client(st).CreateTableAsync(new CreateTableRequest
            {
                TableName = SecondTableName,
                KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
                AttributeDefinitions =
                [
                    new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.N },
                    new AttributeDefinition { AttributeName = "G", AttributeType = ScalarAttributeType.N }
                ],
                GlobalSecondaryIndexes =
                [
                    new GlobalSecondaryIndex
                    {
                        IndexName = "gsi",
                        KeySchema = [new KeySchemaElement { AttributeName = "G", KeyType = KeyType.HASH }],
                        Projection = new Projection { ProjectionType = ProjectionType.ALL }
                    }
                ]
            }, ct);
        }
    }

    private Task<PutItemResponse> PutSkAsync(DynamoDbClient client, string sk, string value, CancellationToken ct) =>
        client.PutItemAsync(new PutItemRequest
        {
            TableName = TestTableName,
            Item = new Dictionary<string, AttributeValue>
            {
                ["PK"] = new() { S = "p" },
                ["SK"] = new() { N = sk },
                ["v"] = new() { S = value }
            },
            ReturnValues = ReturnValue.ALL_OLD
        }, ct);

    private Task<PutItemResponse> PutGsiAsync(DynamoDbClient client, string pk, string g, CancellationToken ct) =>
        client.PutItemAsync(new PutItemRequest
        {
            TableName = SecondTableName,
            Item = new Dictionary<string, AttributeValue>
            {
                ["PK"] = new() { N = pk },
                ["G"] = new() { N = g }
            }
        }, ct);

    [Theory]
    [InlineData(StoreType.DdbLite, "1.0")]
    [InlineData(StoreType.DdbLite, "1e0")]
    [InlineData(StoreType.DdbLite, "01")]
    [InlineData(StoreType.DdbLite, "0.1E1")]
    [InlineData(StoreType.DdbLiteFile, "1.0")]
    [InlineData(StoreType.DdbLiteFile, "1e0")]
    [InlineData(StoreType.DdbLiteFile, "01")]
    [InlineData(StoreType.DdbLiteFile, "0.1E1")]
    public async Task GetItemAsync_EqualNumberInOtherForm_FindsItem(StoreType st, string form)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = Client(st);
        _ = await PutSkAsync(client, "1", "first", ct);

        var response = await client.GetItemAsync(new GetItemRequest
        {
            TableName = TestTableName,
            Key = new Dictionary<string, AttributeValue>
            {
                ["PK"] = new() { S = "p" },
                ["SK"] = new() { N = form }
            }
        }, ct);

        Assert.True(response.IsItemSet);
        Assert.Equal("first", response.Item["v"].S);
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task PutItemAsync_EqualNumberInOtherForm_ReplacesItem(StoreType st)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = Client(st);
        _ = await PutSkAsync(client, "1", "first", ct);

        var second = await PutSkAsync(client, "1.0", "second", ct);

        Assert.Equal("first", second.Attributes["v"].S);
        var query = await client.QueryAsync(new QueryRequest
        {
            TableName = TestTableName,
            KeyConditionExpression = "PK = :pk",
            ExpressionAttributeValues = new Dictionary<string, AttributeValue> { [":pk"] = new() { S = "p" } }
        }, ct);
        var item = Assert.Single(query.Items);
        Assert.Equal("second", item["v"].S);
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task QueryAsync_LastEvaluatedKey_ReturnsCanonicalNumber(StoreType st)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = Client(st);
        _ = await PutSkAsync(client, "1.50", "a", ct);
        _ = await PutSkAsync(client, "1E+20", "b", ct);

        var response = await client.QueryAsync(new QueryRequest
        {
            TableName = TestTableName,
            KeyConditionExpression = "PK = :pk",
            ExpressionAttributeValues = new Dictionary<string, AttributeValue> { [":pk"] = new() { S = "p" } },
            Limit = 1
        }, ct);
        Assert.Equal("1.5", response.LastEvaluatedKey["SK"].N);

        var next = await client.QueryAsync(new QueryRequest
        {
            TableName = TestTableName,
            KeyConditionExpression = "PK = :pk",
            ExpressionAttributeValues = new Dictionary<string, AttributeValue> { [":pk"] = new() { S = "p" } },
            ExclusiveStartKey = response.LastEvaluatedKey,
            Limit = 1
        }, ct);
        Assert.Equal("100000000000000000000", next.LastEvaluatedKey["SK"].N);
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task QueryAsync_NumberPartitionKeyInOtherForm_FindsItem(StoreType st)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = Client(st);
        _ = await PutGsiAsync(client, "5", "7", ct);
        _ = await PutGsiAsync(client, "5.00", "7", ct);

        var response = await client.QueryAsync(new QueryRequest
        {
            TableName = SecondTableName,
            KeyConditionExpression = "PK = :pk",
            ExpressionAttributeValues = new Dictionary<string, AttributeValue> { [":pk"] = new() { N = "5e0" } }
        }, ct);

        _ = Assert.Single(response.Items);
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task QueryAsync_IndexKeyInOtherForm_FindsItem(StoreType st)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = Client(st);
        _ = await PutGsiAsync(client, "1", "5", ct);
        _ = await PutGsiAsync(client, "2", "5.00", ct);

        var response = await client.QueryAsync(new QueryRequest
        {
            TableName = SecondTableName,
            IndexName = "gsi",
            KeyConditionExpression = "G = :g",
            ExpressionAttributeValues = new Dictionary<string, AttributeValue> { [":g"] = new() { N = "5e0" } }
        }, ct);

        Assert.Equal(2, response.Count);
    }

    private async Task<Dictionary<string, AttributeValue>> GetSkAsync(DynamoDbClient client, CancellationToken ct) =>
        (await client.GetItemAsync(new GetItemRequest
        {
            TableName = TestTableName,
            Key = new Dictionary<string, AttributeValue>
            {
                ["PK"] = new() { S = "p" },
                ["SK"] = new() { N = "1" }
            }
        }, ct)).Item;

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task PutItemAsync_NumberKey_StoresCanonicalFormAndKeepsOtherNumbers(StoreType st)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = Client(st);
        _ = await client.PutItemAsync(new PutItemRequest
        {
            TableName = TestTableName,
            Item = new Dictionary<string, AttributeValue>
            {
                ["PK"] = new() { S = "p" },
                ["SK"] = new() { N = "1.0" },
                ["n"] = new() { N = "01.50" }
            }
        }, ct);

        var item = await GetSkAsync(client, ct);

        Assert.Equal("1", item["SK"].N);
        Assert.Equal("01.50", item["n"].N);
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task BatchWriteItemAsync_NumberKey_StoresCanonicalForm(StoreType st)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = Client(st);
        _ = await client.BatchWriteItemAsync(new BatchWriteItemRequest
        {
            RequestItems = new Dictionary<string, List<WriteRequest>>
            {
                [TestTableName] =
                [
                    new WriteRequest(new PutRequest(new Dictionary<string, AttributeValue>
                    {
                        ["PK"] = new() { S = "p" },
                        ["SK"] = new() { N = "1.0" }
                    }))
                ]
            }
        }, ct);

        Assert.Equal("1", (await GetSkAsync(client, ct))["SK"].N);
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task TransactWriteItemsAsync_NumberKey_StoresCanonicalForm(StoreType st)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = Client(st);
        _ = await client.TransactWriteItemsAsync(new TransactWriteItemsRequest
        {
            TransactItems =
            [
                new TransactWriteItem
                {
                    Put = new Put
                    {
                        TableName = TestTableName,
                        Item = new Dictionary<string, AttributeValue>
                        {
                            ["PK"] = new() { S = "p" },
                            ["SK"] = new() { N = "1.0" }
                        }
                    }
                }
            ]
        }, ct);

        Assert.Equal("1", (await GetSkAsync(client, ct))["SK"].N);
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task UpdateItemAsync_NewItemWithNumberKey_ReturnsCanonicalForm(StoreType st)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = Client(st);

        var response = await client.UpdateItemAsync(new UpdateItemRequest
        {
            TableName = TestTableName,
            Key = new Dictionary<string, AttributeValue>
            {
                ["PK"] = new() { S = "p" },
                ["SK"] = new() { N = "1.000" }
            },
            UpdateExpression = "SET x = :x",
            ExpressionAttributeValues = new Dictionary<string, AttributeValue> { [":x"] = new() { S = "y" } },
            ReturnValues = ReturnValue.ALL_NEW
        }, ct);

        Assert.Equal("1", response.Attributes["SK"].N);
        Assert.Equal("1", (await GetSkAsync(client, ct))["SK"].N);
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task UpdateItemAsync_SetIndexKeyNumber_StoresCanonicalForm(StoreType st)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = Client(st);

        var response = await client.UpdateItemAsync(new UpdateItemRequest
        {
            TableName = SecondTableName,
            Key = new Dictionary<string, AttributeValue> { ["PK"] = new() { N = "1" } },
            UpdateExpression = "SET G = :g",
            ExpressionAttributeValues = new Dictionary<string, AttributeValue> { [":g"] = new() { N = "5.00" } },
            ReturnValues = ReturnValue.UPDATED_NEW
        }, ct);

        Assert.Equal("5", response.Attributes["G"].N);
        var query = await client.QueryAsync(new QueryRequest
        {
            TableName = SecondTableName,
            IndexName = "gsi",
            KeyConditionExpression = "G = :g",
            ExpressionAttributeValues = new Dictionary<string, AttributeValue> { [":g"] = new() { N = "5" } }
        }, ct);
        Assert.Equal("5", Assert.Single(query.Items)["G"].N);
    }
}
