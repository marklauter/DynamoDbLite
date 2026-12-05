using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Dapper;
using DynamoDbLite.Tests.Fixtures;
using Microsoft.Data.Sqlite;

namespace DynamoDbLite.Tests;

// A database written before number keys were canonical holds keys such as "1.0"; opening it rewrites them.
public sealed class NumberKeyMigrationTests
    : IDisposable
{
    private const string TableName = "nums";
    private readonly string dbPath = FileBasedTestHelper.NewDbPath();

    public void Dispose() => FileBasedTestHelper.Cleanup(dbPath);

    private async Task CreateLegacyDatabaseAsync(CancellationToken ct)
    {
        using (var client = FileBasedTestHelper.CreateFileBasedClient(dbPath))
        {
            _ = await client.CreateTableAsync(new CreateTableRequest
            {
                TableName = TableName,
                KeySchema =
                [
                    new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH },
                    new KeySchemaElement { AttributeName = "SK", KeyType = KeyType.RANGE }
                ],
                AttributeDefinitions =
                [
                    new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S },
                    new AttributeDefinition { AttributeName = "SK", AttributeType = ScalarAttributeType.N },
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

        // Rows as the earlier version wrote them: raw number text in the key columns.
        const string json = """{"PK":{"S":"p"},"SK":{"N":"1.0"},"G":{"N":"5.00"},"n":{"N":"01.50"}}""";
        await ExecuteAsync(
            "INSERT INTO items (table_name, pk, sk, sk_num, item_json) VALUES (@TableName, 'p', '1.0', 1.0, @json)",
            new { TableName, json }, ct);
        await ExecuteAsync(
            $"""INSERT INTO "idx_{TableName}_gsi" (pk, sk, table_pk, table_sk, item_json) VALUES ('5.00', '', 'p', '1.0', @json)""",
            new { json }, ct);
        await ExecuteAsync("PRAGMA user_version = 0", new { }, ct);
    }

    private async Task ExecuteAsync(string sql, object param, CancellationToken ct)
    {
        using var connection = new SqliteConnection($"Data Source={dbPath}");
        await connection.OpenAsync(ct);
        _ = await connection.ExecuteAsync(sql, param);
    }

    private async Task<T> ScalarAsync<T>(string sql, CancellationToken ct)
    {
        using var connection = new SqliteConnection($"Data Source={dbPath}");
        await connection.OpenAsync(ct);
        return (await connection.ExecuteScalarAsync<T>(sql))!;
    }

    [Fact]
    public async Task Open_LegacyNumberKeys_RewritesThemToCanonicalForm()
    {
        var ct = TestContext.Current.CancellationToken;
        await CreateLegacyDatabaseAsync(ct);

        using var client = FileBasedTestHelper.CreateFileBasedClient(dbPath);

        var get = await client.GetItemAsync(new GetItemRequest
        {
            TableName = TableName,
            Key = new Dictionary<string, AttributeValue>
            {
                ["PK"] = new() { S = "p" },
                ["SK"] = new() { N = "1" }
            }
        }, ct);
        Assert.Equal("1", get.Item["SK"].N);
        Assert.Equal("5", get.Item["G"].N);
        Assert.Equal("01.50", get.Item["n"].N);

        var query = await client.QueryAsync(new QueryRequest
        {
            TableName = TableName,
            IndexName = "gsi",
            KeyConditionExpression = "G = :g",
            ExpressionAttributeValues = new Dictionary<string, AttributeValue> { [":g"] = new() { N = "5" } }
        }, ct);
        Assert.Equal("1", Assert.Single(query.Items)["SK"].N);
        Assert.Equal(1, await ScalarAsync<long>("PRAGMA user_version", ct));
    }

    [Fact]
    public async Task Open_LegacyKeyEqualToCanonicalKey_KeepsOneItem()
    {
        var ct = TestContext.Current.CancellationToken;
        await CreateLegacyDatabaseAsync(ct);
        await ExecuteAsync(
            """INSERT INTO items (table_name, pk, sk, sk_num, item_json) VALUES (@TableName, 'p', '1', 1.0, '{"PK":{"S":"p"},"SK":{"N":"1"}}')""",
            new { TableName }, ct);

        using var client = FileBasedTestHelper.CreateFileBasedClient(dbPath);
        var query = await client.QueryAsync(new QueryRequest
        {
            TableName = TableName,
            KeyConditionExpression = "PK = :p",
            ExpressionAttributeValues = new Dictionary<string, AttributeValue> { [":p"] = new() { S = "p" } }
        }, ct);

        Assert.Equal("1", Assert.Single(query.Items)["SK"].N);
    }

    [Fact]
    public async Task Open_MigratedDatabase_RunsOnce()
    {
        var ct = TestContext.Current.CancellationToken;
        await CreateLegacyDatabaseAsync(ct);
        FileBasedTestHelper.CreateFileBasedClient(dbPath).Dispose();

        // A raw key written after the migration stays as written: the migration does not run again.
        await ExecuteAsync(
            """INSERT INTO items (table_name, pk, sk, sk_num, item_json) VALUES (@TableName, 'q', '2.0', 2.0, '{"PK":{"S":"q"},"SK":{"N":"2.0"}}')""",
            new { TableName }, ct);

        FileBasedTestHelper.CreateFileBasedClient(dbPath).Dispose();

        Assert.Equal("2.0", await ScalarAsync<string>("SELECT sk FROM items WHERE pk = 'q'", ct));
        Assert.Equal(1, await ScalarAsync<long>("PRAGMA user_version", ct));
    }

    [Fact]
    public async Task Open_NewDatabase_RecordsVersion()
    {
        FileBasedTestHelper.CreateFileBasedClient(dbPath).Dispose();

        Assert.Equal(1, await ScalarAsync<long>("PRAGMA user_version", TestContext.Current.CancellationToken));
    }
}
