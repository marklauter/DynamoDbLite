using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.Tests.Fixtures;

namespace DynamoDbLite.Tests;

// Issues #205 and #206: every item write enforces DynamoDB's item rules and rejects a breach
// with ValidationException and DynamoDB's message.
public sealed class ItemValidationTests
    : DynamoDbClientFixture
{
    private const string GsiName = "GsiIndex";
    private const string BinaryGsiName = "BinaryGsiIndex";
    private const string NotANumber = "A value provided cannot be converted into a number";

    protected override async ValueTask SetupAsync(CancellationToken ct)
    {
        await CreateTableAsync(Client(StoreType.DdbLite), ct);
        await CreateTableAsync(Client(StoreType.DdbLiteFile), ct);
    }

    private async Task CreateTableAsync(DynamoDbClient client, CancellationToken ct) =>
        _ = await client.CreateTableAsync(new CreateTableRequest
        {
            TableName = TestTableName,
            KeySchema =
            [
                new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH },
                new KeySchemaElement { AttributeName = "SK", KeyType = KeyType.RANGE },
            ],
            AttributeDefinitions =
            [
                new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S },
                new AttributeDefinition { AttributeName = "SK", AttributeType = ScalarAttributeType.N },
                new AttributeDefinition { AttributeName = "GK", AttributeType = ScalarAttributeType.S },
                new AttributeDefinition { AttributeName = "GN", AttributeType = ScalarAttributeType.N },
                new AttributeDefinition { AttributeName = "GB", AttributeType = ScalarAttributeType.B },
            ],
            GlobalSecondaryIndexes =
            [
                new GlobalSecondaryIndex
                {
                    IndexName = GsiName,
                    KeySchema =
                    [
                        new KeySchemaElement { AttributeName = "GK", KeyType = KeyType.HASH },
                        new KeySchemaElement { AttributeName = "GN", KeyType = KeyType.RANGE },
                    ],
                    Projection = new Projection { ProjectionType = ProjectionType.ALL },
                },
                new GlobalSecondaryIndex
                {
                    IndexName = BinaryGsiName,
                    KeySchema = [new KeySchemaElement { AttributeName = "GB", KeyType = KeyType.HASH }],
                    Projection = new Projection { ProjectionType = ProjectionType.ALL },
                },
            ],
        }, ct);

    private static Dictionary<string, AttributeValue> Item(string sk = "1", params (string Name, AttributeValue Value)[] attributes)
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "pk" },
            ["SK"] = new() { N = sk },
        };
        foreach (var (name, value) in attributes)
            item[name] = value;
        return item;
    }

    private static Dictionary<string, AttributeValue> Key(string sk = "1") =>
        new() { ["PK"] = new() { S = "pk" }, ["SK"] = new() { N = sk } };

    private static async Task<AmazonDynamoDBException> AssertValidationAsync(Func<Task> action, string expectedMessage)
    {
        var ex = await Assert.ThrowsAsync<AmazonDynamoDBException>(action);
        Assert.Equal("ValidationException", ex.ErrorCode);
        Assert.Equal(expectedMessage, ex.Message);
        return ex;
    }

    private async Task PutAsync(DynamoDbClient client, Dictionary<string, AttributeValue> item) =>
        _ = await client.PutItemAsync(new PutItemRequest { TableName = TestTableName, Item = item }, TestContext.Current.CancellationToken);

    private async Task<int> CountAsync(DynamoDbClient client) =>
        (await client.ScanAsync(new ScanRequest { TableName = TestTableName }, TestContext.Current.CancellationToken)).Count ?? 0;

    private static string Filler(int length) => new('x', length);

    // ── #205: malformed number key and mistyped index key ─────────────

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task PutItem_Malformed_Number_Sort_Key_Throws_ValidationException(StoreType st)
    {
        var client = Client(st);

        _ = await AssertValidationAsync(() => PutAsync(client, Item("abc")), NotANumber);
        Assert.Equal(0, await CountAsync(client));
    }

    [Theory]
    [InlineData(StoreType.DdbLite, "GK", "N", "1", "One or more parameter values were invalid: Type mismatch for Index Key GK Expected: S Actual: N IndexName: GsiIndex")]
    [InlineData(StoreType.DdbLiteFile, "GK", "N", "1", "One or more parameter values were invalid: Type mismatch for Index Key GK Expected: S Actual: N IndexName: GsiIndex")]
    [InlineData(StoreType.DdbLite, "GN", "S", "1", "One or more parameter values were invalid: Type mismatch for Index Key GN Expected: N Actual: S IndexName: GsiIndex")]
    [InlineData(StoreType.DdbLiteFile, "GN", "S", "1", "One or more parameter values were invalid: Type mismatch for Index Key GN Expected: N Actual: S IndexName: GsiIndex")]
    [InlineData(StoreType.DdbLite, "GN", "N", "zz", NotANumber)]
    [InlineData(StoreType.DdbLiteFile, "GN", "N", "zz", NotANumber)]
    public async Task PutItem_Invalid_Index_Key_Throws_ValidationException(
        StoreType st, string attribute, string type, string value, string expectedMessage)
    {
        var client = Client(st);
        var attributeValue = type == "N" ? new AttributeValue { N = value } : new AttributeValue { S = value };

        _ = await AssertValidationAsync(
            () => PutAsync(client, Item("1", ("GK", new() { S = "g" }), (attribute, attributeValue))),
            expectedMessage);
        Assert.Equal(0, await CountAsync(client));
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task PutItem_Table_Key_Type_Mismatch_Names_Types(StoreType st) =>
        _ = await AssertValidationAsync(
            () => PutAsync(Client(st), new Dictionary<string, AttributeValue> { ["PK"] = new() { N = "1" }, ["SK"] = new() { N = "1" } }),
            "One or more parameter values were invalid: Type mismatch for key PK expected: S actual: N");

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task BatchWriteItem_Malformed_Number_Key_Throws_ValidationException(StoreType st)
    {
        var client = Client(st);

        _ = await AssertValidationAsync(() => client.BatchWriteItemAsync(new BatchWriteItemRequest
        {
            RequestItems = new()
            {
                [TestTableName] =
                [
                    new WriteRequest { PutRequest = new PutRequest { Item = Item("2") } },
                    new WriteRequest { PutRequest = new PutRequest { Item = Item("x") } },
                ],
            },
        }, TestContext.Current.CancellationToken), NotANumber);
        Assert.Equal(0, await CountAsync(client));
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task BatchWriteItem_Mistyped_Index_Key_Throws_ValidationException(StoreType st)
    {
        var client = Client(st);

        _ = await AssertValidationAsync(() => client.BatchWriteItemAsync(new BatchWriteItemRequest
        {
            RequestItems = new()
            {
                [TestTableName] = [new WriteRequest { PutRequest = new PutRequest { Item = Item("1", ("GK", new() { N = "1" })) } }],
            },
        }, TestContext.Current.CancellationToken),
            "One or more parameter values were invalid: Type mismatch for Index Key GK Expected: S Actual: N IndexName: GsiIndex");
        Assert.Equal(0, await CountAsync(client));
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task TransactWriteItems_Put_Malformed_Number_Key_Throws_ValidationException(StoreType st) =>
        _ = await AssertValidationAsync(() => Client(st).TransactWriteItemsAsync(new TransactWriteItemsRequest
        {
            TransactItems = [new TransactWriteItem { Put = new Put { TableName = TestTableName, Item = Item("q") } }],
        }, TestContext.Current.CancellationToken), NotANumber);

    // DynamoDB cancels a transaction whose item mistypes an index key, with a ValidationError reason.
    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task TransactWriteItems_Put_Mistyped_Index_Key_Cancels_With_ValidationError(StoreType st)
    {
        var client = Client(st);

        var ex = await Assert.ThrowsAsync<TransactionCanceledException>(() => client.TransactWriteItemsAsync(new TransactWriteItemsRequest
        {
            TransactItems =
            [
                new TransactWriteItem { Put = new Put { TableName = TestTableName, Item = Item("1", ("GK", new() { N = "1" })) } },
                new TransactWriteItem { Put = new Put { TableName = TestTableName, Item = Item("2") } },
            ],
        }, TestContext.Current.CancellationToken));

        Assert.Equal(["ValidationError", "None"], ex.CancellationReasons.Select(static r => r.Code));
        Assert.Equal(
            "One or more parameter values were invalid: Type mismatch for Index Key GK Expected: S Actual: N IndexName: GsiIndex",
            ex.CancellationReasons[0].Message);
        Assert.Equal("Transaction cancelled, please refer cancellation reasons for specific reasons [ValidationError, None]", ex.Message);
        Assert.Equal(0, await CountAsync(client));
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task TransactWriteItems_Update_Mistyped_Index_Key_Cancels_With_ValidationError(StoreType st)
    {
        var client = Client(st);

        var ex = await Assert.ThrowsAsync<TransactionCanceledException>(() => client.TransactWriteItemsAsync(new TransactWriteItemsRequest
        {
            TransactItems =
            [
                new TransactWriteItem
                {
                    Update = new Update
                    {
                        TableName = TestTableName,
                        Key = Key(),
                        UpdateExpression = "SET GK = :v",
                        ExpressionAttributeValues = new() { [":v"] = new() { N = "1" } },
                    },
                },
            ],
        }, TestContext.Current.CancellationToken));

        Assert.Equal("ValidationError", Assert.Single(ex.CancellationReasons).Code);
        Assert.Equal(0, await CountAsync(client));
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task UpdateItem_Malformed_Number_Key_Throws_ValidationException(StoreType st) =>
        _ = await AssertValidationAsync(() => Client(st).UpdateItemAsync(new UpdateItemRequest
        {
            TableName = TestTableName,
            Key = Key("x"),
            UpdateExpression = "SET a = :v",
            ExpressionAttributeValues = new() { [":v"] = new() { S = "1" } },
        }, TestContext.Current.CancellationToken), NotANumber);

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task UpdateItem_Setting_Mistyped_Index_Key_Throws_ValidationException(StoreType st)
    {
        var client = Client(st);

        _ = await AssertValidationAsync(() => client.UpdateItemAsync(new UpdateItemRequest
        {
            TableName = TestTableName,
            Key = Key(),
            UpdateExpression = "SET GK = :v",
            ExpressionAttributeValues = new() { [":v"] = new() { N = "1" } },
        }, TestContext.Current.CancellationToken),
            "One or more parameter values were invalid: Type mismatch for Index Key GK Expected: S Actual: N IndexName: GsiIndex");
        Assert.Equal(0, await CountAsync(client));
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task UpdateItem_Malformed_Number_Value_Throws_ValidationException(StoreType st) =>
        _ = await AssertValidationAsync(() => Client(st).UpdateItemAsync(new UpdateItemRequest
        {
            TableName = TestTableName,
            Key = Key(),
            UpdateExpression = "SET a = :v",
            ExpressionAttributeValues = new() { [":v"] = new() { N = "zz" } },
        }, TestContext.Current.CancellationToken),
            "ExpressionAttributeValues contains invalid value: A value provided cannot be converted into a number for key :v");

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task Query_Malformed_Number_Value_Throws_ValidationException(StoreType st) =>
        _ = await AssertValidationAsync(() => Client(st).QueryAsync(new QueryRequest
        {
            TableName = TestTableName,
            KeyConditionExpression = "PK = :p AND SK > :n",
            ExpressionAttributeValues = new() { [":p"] = new() { S = "pk" }, [":n"] = new() { N = "x" } },
        }, TestContext.Current.CancellationToken),
            "ExpressionAttributeValues contains invalid value: A value provided cannot be converted into a number for key :n");

    // ── #206: empty key values, empty sets, malformed numbers, item size ─

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task PutItem_Empty_String_Table_Key_Throws_ValidationException(StoreType st)
    {
        var client = Client(st);
        var item = Item();
        item["PK"] = new AttributeValue { S = "" };

        _ = await AssertValidationAsync(
            () => PutAsync(client, item),
            "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: PK");
        Assert.Equal(0, await CountAsync(client));
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task PutItem_Empty_String_Index_Key_Throws_ValidationException(StoreType st) =>
        _ = await AssertValidationAsync(
            () => PutAsync(Client(st), Item("1", ("GK", new() { S = "" }))),
            "One or more parameter values are not valid. A value specified for a secondary index key is not supported. The AttributeValue for a key attribute cannot contain an empty string value. IndexName: GsiIndex, IndexKey: GK");

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task PutItem_Empty_Binary_Index_Key_Throws_ValidationException(StoreType st)
    {
        using var empty = new MemoryStream();
        _ = await AssertValidationAsync(
            () => PutAsync(Client(st), Item("1", ("GB", new() { B = empty }))),
            "One or more parameter values are not valid. A value specified for a secondary index key is not supported. The AttributeValue for a key attribute cannot contain an empty binary value. IndexName: BinaryGsiIndex, IndexKey: GB");
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task UpdateItem_Empty_Key_Throws_ValidationException(StoreType st)
    {
        var key = Key();
        key["PK"] = new AttributeValue { S = "" };

        _ = await AssertValidationAsync(() => Client(st).UpdateItemAsync(new UpdateItemRequest
        {
            TableName = TestTableName,
            Key = key,
            UpdateExpression = "SET a = :v",
            ExpressionAttributeValues = new() { [":v"] = new() { S = "1" } },
        }, TestContext.Current.CancellationToken),
            "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: PK");
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task UpdateItem_Setting_Empty_Index_Key_Throws_ValidationException(StoreType st) =>
        _ = await AssertValidationAsync(() => Client(st).UpdateItemAsync(new UpdateItemRequest
        {
            TableName = TestTableName,
            Key = Key(),
            UpdateExpression = "SET GK = :v",
            ExpressionAttributeValues = new() { [":v"] = new() { S = "" } },
        }, TestContext.Current.CancellationToken),
            "One or more parameter values are not valid. The update expression attempted to update a secondary index key to a value that is not supported. The AttributeValue for a key attribute cannot contain an empty string value.");

    [Theory]
    [InlineData(StoreType.DdbLite, "N", NotANumber)]
    [InlineData(StoreType.DdbLiteFile, "N", NotANumber)]
    [InlineData(StoreType.DdbLite, "SS", "One or more parameter values were invalid: An string set  may not be empty")]
    [InlineData(StoreType.DdbLiteFile, "SS", "One or more parameter values were invalid: An string set  may not be empty")]
    [InlineData(StoreType.DdbLite, "", "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes")]
    [InlineData(StoreType.DdbLiteFile, "", "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes")]
    public async Task UpdateItem_Invalid_AttributeUpdates_Value_Throws_ValidationException(StoreType st, string type, string expectedMessage)
    {
        var value = type switch
        {
            "N" => new AttributeValue { N = "abc" },
            "SS" => new AttributeValue { SS = [] },
            _ => new AttributeValue(),
        };

        _ = await AssertValidationAsync(() => Client(st).UpdateItemAsync(new UpdateItemRequest
        {
            TableName = TestTableName,
            Key = Key(),
            AttributeUpdates = new() { ["a"] = new AttributeValueUpdate { Action = AttributeAction.PUT, Value = value } },
        }, TestContext.Current.CancellationToken), expectedMessage);
        Assert.Equal(0, await CountAsync(Client(st)));
    }

    [Theory]
    [InlineData(StoreType.DdbLite, false, "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes")]
    [InlineData(StoreType.DdbLiteFile, false, "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes")]
    [InlineData(StoreType.DdbLite, true, "One or more parameter values were invalid: Null attribute value types must have the value of true")]
    [InlineData(StoreType.DdbLiteFile, true, "One or more parameter values were invalid: Null attribute value types must have the value of true")]
    public async Task PutItem_Empty_AttributeValue_Throws_ValidationException(StoreType st, bool nullFalse, string expectedMessage)
    {
        var value = nullFalse ? new AttributeValue { NULL = false } : new AttributeValue();

        _ = await AssertValidationAsync(
            () => PutAsync(Client(st), Item("1", ("x", new AttributeValue { L = [value] }))),
            expectedMessage);
        Assert.Equal(0, await CountAsync(Client(st)));
    }

    [Theory]
    [InlineData(StoreType.DdbLite, "SS", "One or more parameter values were invalid: An string set  may not be empty")]
    [InlineData(StoreType.DdbLiteFile, "SS", "One or more parameter values were invalid: An string set  may not be empty")]
    [InlineData(StoreType.DdbLite, "NS", "One or more parameter values were invalid: An number set  may not be empty")]
    [InlineData(StoreType.DdbLiteFile, "NS", "One or more parameter values were invalid: An number set  may not be empty")]
    [InlineData(StoreType.DdbLite, "BS", "One or more parameter values were invalid: Binary sets should not be empty")]
    [InlineData(StoreType.DdbLiteFile, "BS", "One or more parameter values were invalid: Binary sets should not be empty")]
    public async Task PutItem_Empty_Set_Throws_ValidationException(StoreType st, string setType, string expectedMessage)
    {
        var value = setType switch
        {
            "SS" => new AttributeValue { SS = [] },
            "NS" => new AttributeValue { NS = [] },
            _ => new AttributeValue { BS = [] },
        };

        _ = await AssertValidationAsync(() => PutAsync(Client(st), Item("1", ("set", value))), expectedMessage);
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task UpdateItem_Empty_Set_Value_Throws_ValidationException(StoreType st) =>
        _ = await AssertValidationAsync(() => Client(st).UpdateItemAsync(new UpdateItemRequest
        {
            TableName = TestTableName,
            Key = Key(),
            UpdateExpression = "SET a = :v",
            ExpressionAttributeValues = new() { [":v"] = new() { SS = [] } },
        }, TestContext.Current.CancellationToken),
            "ExpressionAttributeValues contains invalid value: One or more parameter values were invalid: An string set  may not be empty for key :v");

    public static TheoryData<StoreType, string, string> InvalidNumbers()
    {
        var data = new TheoryData<StoreType, string, string>();
        foreach (var st in new[] { StoreType.DdbLite, StoreType.DdbLiteFile })
        {
            data.Add(st, "abc", NotANumber);
            data.Add(st, "", NotANumber);
            data.Add(st, " 5", NotANumber);
            data.Add(st, "0x10", NotANumber);
            data.Add(st, "NaN", NotANumber);
            data.Add(st, "Infinity", NotANumber);
            data.Add(st, "1e", NotANumber);
            data.Add(st, "1e126", "Number overflow. Attempting to store a number with magnitude larger than supported range");
            data.Add(st, "1e-131", "Number underflow. Attempting to store a number with magnitude smaller than supported range");
            data.Add(st, "123456789012345678901234567890123456789", "Attempting to store more than 38 significant digits in a Number");
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(InvalidNumbers))]
    public async Task PutItem_Invalid_Number_Attribute_Throws_ValidationException(StoreType st, string number, string expectedMessage) =>
        _ = await AssertValidationAsync(() => PutAsync(Client(st), Item("1", ("n", new() { N = number }))), expectedMessage);

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task PutItem_Invalid_Number_In_Set_Or_Document_Throws_ValidationException(StoreType st)
    {
        var client = Client(st);

        _ = await AssertValidationAsync(() => PutAsync(client, Item("1", ("ns", new() { NS = ["1", "abc"] }))), NotANumber);
        _ = await AssertValidationAsync(
            () => PutAsync(client, Item("1", ("m", new() { M = new() { ["l"] = new() { L = [new() { N = "q" }] } } }))),
            NotANumber);
        _ = await AssertValidationAsync(
            () => PutAsync(client, Item("1", ("l", new() { L = [new() { SS = [] }] }))),
            "One or more parameter values were invalid: An string set  may not be empty");
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task PutItem_Accepts_Numbers_DynamoDB_Accepts(StoreType st)
    {
        var client = Client(st);
        string[] numbers = ["+5", ".5", "5.", "1.5E3", "-0", "0e999", "1E-130", "9.9999999999999999999999999999999999999E+125", "12345678901234567890123456789012345678000"];

        for (var i = 0; i < numbers.Length; i++)
            await PutAsync(client, Item(i.ToString(System.Globalization.CultureInfo.InvariantCulture), ("n", new() { N = numbers[i] })));

        Assert.Equal(numbers.Length, await CountAsync(client));
    }

    // PK "pk" (2 + 2) + SK 1 (2 + 2) + name "f" (1) leaves 409591 bytes for the value.
    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task PutItem_Item_Of_Exactly_400_KB_Is_Accepted(StoreType st)
    {
        var client = Client(st);

        await PutAsync(client, Item("1", ("f", new() { S = Filler(409591) })));

        Assert.Equal(1, await CountAsync(client));
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task PutItem_Item_Over_400_KB_Throws_ValidationException(StoreType st)
    {
        var client = Client(st);

        _ = await AssertValidationAsync(
            () => PutAsync(client, Item("1", ("f", new() { S = Filler(409592) }))),
            "Item size has exceeded the maximum allowed size");
        Assert.Equal(0, await CountAsync(client));
    }

    // Attribute names count toward the size, as do list and map overheads.
    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task PutItem_Item_Size_Counts_Names_And_Document_Overhead(StoreType st)
    {
        var client = Client(st);

        // "m" (1) + map (3) + element (1) + "k" (1) + value
        _ = await AssertValidationAsync(
            () => PutAsync(client, Item("1", ("m", new() { M = new() { ["k"] = new() { S = Filler(409587) } } }))),
            "Item size has exceeded the maximum allowed size");
        await PutAsync(client, Item("1", ("m", new() { M = new() { ["k"] = new() { S = Filler(409586) } } })));
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task BatchWriteItem_Item_Over_400_KB_Throws_ValidationException(StoreType st) =>
        _ = await AssertValidationAsync(() => Client(st).BatchWriteItemAsync(new BatchWriteItemRequest
        {
            RequestItems = new()
            {
                [TestTableName] = [new WriteRequest { PutRequest = new PutRequest { Item = Item("1", ("f", new() { S = Filler(409592) })) } }],
            },
        }, TestContext.Current.CancellationToken), "Item size has exceeded the maximum allowed size");

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task TransactWriteItems_Put_Empty_Key_Throws_ValidationException(StoreType st)
    {
        var item = Item();
        item["PK"] = new AttributeValue { S = "" };

        _ = await AssertValidationAsync(() => Client(st).TransactWriteItemsAsync(new TransactWriteItemsRequest
        {
            TransactItems = [new TransactWriteItem { Put = new Put { TableName = TestTableName, Item = item } }],
        }, TestContext.Current.CancellationToken),
            "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: PK");
    }

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task TransactWriteItems_Put_Item_Over_400_KB_Throws_ValidationException(StoreType st) =>
        _ = await AssertValidationAsync(() => Client(st).TransactWriteItemsAsync(new TransactWriteItemsRequest
        {
            TransactItems = [new TransactWriteItem { Put = new Put { TableName = TestTableName, Item = Item("1", ("f", new() { S = Filler(409592) })) } }],
        }, TestContext.Current.CancellationToken), "Item size has exceeded the maximum allowed size");

    [Theory]
    [InlineData(StoreType.DdbLite)]
    [InlineData(StoreType.DdbLiteFile)]
    public async Task UpdateItem_Result_Over_400_KB_Throws_ValidationException(StoreType st)
    {
        var client = Client(st);
        await PutAsync(client, Item("1", ("a", new() { S = Filler(1000) })));

        _ = await AssertValidationAsync(() => client.UpdateItemAsync(new UpdateItemRequest
        {
            TableName = TestTableName,
            Key = Key(),
            UpdateExpression = "SET b = :v",
            ExpressionAttributeValues = new() { [":v"] = new() { S = Filler(409000) } },
        }, TestContext.Current.CancellationToken), "Item size to update has exceeded the maximum allowed size");

        var stored = await client.GetItemAsync(TestTableName, Key(), TestContext.Current.CancellationToken);
        Assert.False(stored.Item.ContainsKey("b"));
    }
}
