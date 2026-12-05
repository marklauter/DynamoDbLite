using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.SqliteStores;
using DynamoDbLite.Tests.Fixtures;

namespace DynamoDbLite.Tests;

// Issue #199: a rejected request is a ValidationException, as real DynamoDB reports it, never
// an ArgumentException or an AmazonDynamoDBException with no ErrorCode.
public sealed class ValidationErrorCodeTests
    : DynamoDbClientFixture
{
    protected override async ValueTask SetupAsync(CancellationToken ct)
    {
        await CreateTestTableAsync(Client(StoreType.DdbLite), ct);
        await CreateTestTableAsync(Client(StoreType.DdbLiteFile), ct);
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static Dictionary<string, AttributeValue> Key() =>
        new() { ["PK"] = new() { S = "pk" }, ["SK"] = new() { S = "sk" } };

    private static async Task<AmazonDynamoDBException> AssertValidationAsync(Func<Task> action)
    {
        var ex = await Assert.ThrowsAsync<AmazonDynamoDBException>(action);
        Assert.Equal("ValidationException", ex.ErrorCode);
        Assert.Equal(Amazon.Runtime.ErrorType.Sender, ex.ErrorType);
        Assert.Equal(System.Net.HttpStatusCode.BadRequest, ex.StatusCode);
        return ex;
    }

    private static async Task AssertValidationAsync(Func<Task> action, string expectedMessage) =>
        Assert.Equal(expectedMessage, (await AssertValidationAsync(action)).Message);

    private static string NotNull(string member) =>
        $"1 validation error detected: Value null at '{member}' failed to satisfy constraint: Member must not be null";

    // ── Missing required members ─────────────────────────────────────

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task PutItem_Missing_TableName_Or_Item(StoreType st)
    {
        var client = Client(st);
        await AssertValidationAsync(() => client.PutItemAsync(new PutItemRequest { Item = Key() }, Ct), NotNull("tableName"));
        await AssertValidationAsync(() => client.PutItemAsync(new PutItemRequest { TableName = TestTableName }, Ct), NotNull("item"));
        _ = await AssertValidationAsync(() => client.PutItemAsync(new PutItemRequest { TableName = " ", Item = Key() }, Ct));
        foreach (var name in new[] { "ab", "a b", new string('t', 256) })
        {
            await AssertValidationAsync(
                () => client.GetItemAsync(new GetItemRequest { TableName = name, Key = Key() }, Ct),
                "Invalid table/index name.  Table/index names must be between 3 and 255 characters long, and may contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'");
        }
    }

    // A store written before table names were checked can hold a name CreateTable now rejects.
    [Fact]
    public async Task Existing_Table_With_Nonconforming_Name_Stays_Reachable()
    {
        var options = new DynamoDbLiteOptions($"Data Source=Legacy_{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        using var store = new InMemorySqliteStore(options);
        using var client = new DynamoDbClient(options);
        await store.CreateTableAsync(
            "T",
            [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }],
            null,
            null,
            null,
            Ct);
        var key = new Dictionary<string, AttributeValue> { ["PK"] = new() { S = "pk" } };

        _ = await client.PutItemAsync(new PutItemRequest { TableName = "T", Item = key }, Ct);
        Assert.True((await client.GetItemAsync(new GetItemRequest { TableName = "T", Key = key }, Ct)).IsItemSet);
        _ = await client.BatchWriteItemAsync(new BatchWriteItemRequest
        {
            RequestItems = new() { ["T"] = [new WriteRequest { DeleteRequest = new DeleteRequest { Key = key } }] },
        }, Ct);
        _ = await client.DeleteTableAsync(new DeleteTableRequest { TableName = "T" }, Ct);
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task Batch_Operations_Reject_Invalid_Table_Name(StoreType st)
    {
        var client = Client(st);
        _ = await AssertValidationAsync(() => client.BatchWriteItemAsync(new BatchWriteItemRequest
        {
            RequestItems = new() { ["ab"] = [new WriteRequest { DeleteRequest = new DeleteRequest { Key = Key() } }] },
        }, Ct));
        _ = await AssertValidationAsync(() => client.BatchGetItemAsync(new BatchGetItemRequest
        {
            RequestItems = new() { ["ab"] = new KeysAndAttributes { Keys = [Key()] } },
        }, Ct));
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task Item_Operations_Missing_Key(StoreType st)
    {
        var client = Client(st);
        await AssertValidationAsync(() => client.GetItemAsync(new GetItemRequest { TableName = TestTableName }, Ct), NotNull("key"));
        await AssertValidationAsync(() => client.DeleteItemAsync(new DeleteItemRequest { TableName = TestTableName }, Ct), NotNull("key"));
        await AssertValidationAsync(() => client.UpdateItemAsync(new UpdateItemRequest { TableName = TestTableName }, Ct), NotNull("key"));
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task Query_And_Scan_Missing_Members(StoreType st)
    {
        var client = Client(st);
        await AssertValidationAsync(
            () => client.QueryAsync(new QueryRequest { TableName = TestTableName }, Ct),
            "Either the KeyConditions or KeyConditionExpression parameter must be specified in the request.");
        await AssertValidationAsync(() => client.ScanAsync(new ScanRequest(), Ct), NotNull("tableName"));
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task Batch_And_Transaction_Missing_Items(StoreType st)
    {
        var client = Client(st);
        await AssertValidationAsync(() => client.BatchWriteItemAsync(new BatchWriteItemRequest(), Ct), NotNull("requestItems"));
        await AssertValidationAsync(() => client.BatchGetItemAsync(new BatchGetItemRequest(), Ct), NotNull("requestItems"));
        await AssertValidationAsync(() => client.TransactWriteItemsAsync(new TransactWriteItemsRequest(), Ct), NotNull("transactItems"));
        await AssertValidationAsync(() => client.TransactGetItemsAsync(new TransactGetItemsRequest(), Ct), NotNull("transactItems"));
        _ = await AssertValidationAsync(() => client.TransactGetItemsAsync(new TransactGetItemsRequest
        {
            TransactItems = [new TransactGetItem()],
        }, Ct));
        _ = await AssertValidationAsync(() => client.BatchWriteItemAsync(new BatchWriteItemRequest { RequestItems = [] }, Ct));
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task Table_Operations_Missing_Members(StoreType st)
    {
        var client = Client(st);
        await AssertValidationAsync(() => client.DescribeTableAsync(new DescribeTableRequest(), Ct), NotNull("tableName"));
        await AssertValidationAsync(() => client.DeleteTableAsync(new DeleteTableRequest(), Ct), NotNull("tableName"));
        await AssertValidationAsync(() => client.UpdateTableAsync(new UpdateTableRequest(), Ct), NotNull("tableName"));
        await AssertValidationAsync(() => client.DescribeTimeToLiveAsync(new DescribeTimeToLiveRequest(), Ct), NotNull("tableName"));
        await AssertValidationAsync(
            () => client.UpdateTimeToLiveAsync(new UpdateTimeToLiveRequest { TableName = TestTableName }, Ct),
            NotNull("timeToLiveSpecification"));
    }

    // ── Table definition ─────────────────────────────────────────────

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task CreateTable_Invalid_Key_Schema(StoreType st)
    {
        var client = Client(st);
        _ = await AssertValidationAsync(() => client.CreateTableAsync(new CreateTableRequest
        {
            TableName = "NoKeys",
            KeySchema = [],
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }],
        }, Ct));
        await AssertValidationAsync(() => client.CreateTableAsync(new CreateTableRequest
        {
            TableName = "NoKeySchema",
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }],
        }, Ct), NotNull("keySchema"));
        await AssertValidationAsync(() => client.CreateTableAsync(new CreateTableRequest
        {
            TableName = "NoAttributes",
            KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
        }, Ct), NotNull("attributeDefinitions"));
        _ = await AssertValidationAsync(() => client.CreateTableAsync(new CreateTableRequest
        {
            TableName = "UnnamedIndex",
            KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }],
            GlobalSecondaryIndexes =
            [
                new GlobalSecondaryIndex
                {
                    KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
                    Projection = new Projection { ProjectionType = ProjectionType.ALL },
                },
            ],
        }, Ct));
    }

    // ── ImportTable ──────────────────────────────────────────────────

    private static ImportTableRequest ImportRequest() => new()
    {
        S3BucketSource = new S3BucketSource { S3Bucket = "nowhere" },
        InputFormat = InputFormat.DYNAMODB_JSON,
        TableCreationParameters = new TableCreationParameters
        {
            TableName = "ImportTarget",
            KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }],
        },
    };

    public static TheoryData<StoreType, string> ImportInvalidations()
    {
        var data = new TheoryData<StoreType, string>();
        foreach (var st in new[] { StoreType.DdbLite, StoreType.DdbLiteFile })
        {
            foreach (var member in new[] { "S3BucketSource", "S3Bucket", "TableCreationParameters", "TableName", "InputFormat", "KeySchema", "AttributeDefinitions" })
                data.Add(st, member);
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(ImportInvalidations))]
    public async Task ImportTable_Invalid_Request(StoreType st, string member)
    {
        var request = ImportRequest();
        switch (member)
        {
            case "S3BucketSource":
                request.S3BucketSource = null;
                break;
            case "S3Bucket":
                request.S3BucketSource.S3Bucket = null;
                break;
            case "TableCreationParameters":
                request.TableCreationParameters = null;
                break;
            case "TableName":
                request.TableCreationParameters.TableName = null;
                break;
            case "InputFormat":
                request.InputFormat = InputFormat.CSV;
                break;
            case "KeySchema":
                request.TableCreationParameters.KeySchema = [];
                break;
            case "AttributeDefinitions":
                request.TableCreationParameters.AttributeDefinitions = null;
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(member), member, null);
        }

        _ = await AssertValidationAsync(() => Client(st).ImportTableAsync(request, Ct));
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task Export_And_Import_Lookups_Missing_Arn(StoreType st)
    {
        var client = Client(st);
        await AssertValidationAsync(() => client.ExportTableToPointInTimeAsync(new ExportTableToPointInTimeRequest(), Ct), NotNull("tableArn"));
        await AssertValidationAsync(() => client.DescribeExportAsync(new DescribeExportRequest(), Ct), NotNull("exportArn"));
        await AssertValidationAsync(() => client.DescribeImportAsync(new DescribeImportRequest(), Ct), NotNull("importArn"));
        _ = await AssertValidationAsync(() => client.ExportTableToPointInTimeAsync(new ExportTableToPointInTimeRequest
        {
            TableArn = "not-an-arn",
            S3Bucket = "bucket",
        }, Ct));
    }

    // ── Expressions ──────────────────────────────────────────────────

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task UpdateItem_Expression_Errors(StoreType st)
    {
        var client = Client(st);

        Task Update(string expression, Dictionary<string, AttributeValue>? values = null, Dictionary<string, string>? names = null) =>
            client.UpdateItemAsync(new UpdateItemRequest
            {
                TableName = TestTableName,
                Key = Key(),
                UpdateExpression = expression,
                ExpressionAttributeValues = values,
                ExpressionAttributeNames = names,
            }, Ct);

        var s = new Dictionary<string, AttributeValue> { [":v"] = new() { S = "1" } };

        await AssertValidationAsync(
            () => Update("SET a = :q", s),
            "An expression attribute value used in expression is not defined; attribute value: :q");
        await AssertValidationAsync(
            () => Update("SET #a = :v", s),
            "An expression attribute name used in the document path is not defined; attribute name: #a");
        _ = await AssertValidationAsync(() => Update("SET a = = :v", s));
        _ = await AssertValidationAsync(() => Update("SET a = :v + :v", s));
        _ = await AssertValidationAsync(() => Update("SET a = list_append(:v, :v)", s));
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task Condition_And_KeyCondition_Expression_Errors(StoreType st)
    {
        var client = Client(st);

        await AssertValidationAsync(
            () => client.DeleteItemAsync(new DeleteItemRequest
            {
                TableName = TestTableName,
                Key = Key(),
                ConditionExpression = "a = :q",
            }, Ct),
            "An expression attribute value used in expression is not defined; attribute value: :q");
        _ = await AssertValidationAsync(() => client.QueryAsync(new QueryRequest
        {
            TableName = TestTableName,
            KeyConditionExpression = "PK = :q",
        }, Ct));
        _ = await AssertValidationAsync(() => client.QueryAsync(new QueryRequest
        {
            TableName = TestTableName,
            KeyConditionExpression = "PK = = :q",
        }, Ct));
        _ = await AssertValidationAsync(() => client.ScanAsync(new ScanRequest
        {
            TableName = TestTableName,
            FilterExpression = "a = (",
        }, Ct));
        _ = await AssertValidationAsync(() => client.GetItemAsync(new GetItemRequest
        {
            TableName = TestTableName,
            Key = Key(),
            ProjectionExpression = "a,,b",
        }, Ct));
    }

    // ── Validation errors raised past request checks keep the code ────

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task Key_Schema_And_Index_Errors(StoreType st)
    {
        var client = Client(st);
        _ = await AssertValidationAsync(() => client.PutItemAsync(new PutItemRequest
        {
            TableName = TestTableName,
            Item = new() { ["PK"] = new() { S = "pk" } },
        }, Ct));
        _ = await AssertValidationAsync(() => client.QueryAsync(new QueryRequest
        {
            TableName = TestTableName,
            IndexName = "Missing",
            KeyConditionExpression = "PK = :p",
            ExpressionAttributeValues = new() { [":p"] = new() { S = "pk" } },
        }, Ct));
        _ = await AssertValidationAsync(() => client.BatchWriteItemAsync(new BatchWriteItemRequest
        {
            RequestItems = new()
            {
                [TestTableName] =
                [
                    new WriteRequest { DeleteRequest = new DeleteRequest { Key = Key() } },
                    new WriteRequest { DeleteRequest = new DeleteRequest { Key = Key() } },
                ],
            },
        }, Ct));
    }
}
