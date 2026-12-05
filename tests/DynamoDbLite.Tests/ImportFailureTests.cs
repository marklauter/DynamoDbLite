using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.Tests.Fixtures;
using System.Text;

namespace DynamoDbLite.Tests;

// Import failure paths that real SQLite will not produce to order, reached through a store that
// fails on demand.
public sealed class ImportFailureTests
    : IDisposable
{
    private readonly string source = Path.Combine(Path.GetTempPath(), $"dynamo_import_fault_{Guid.NewGuid():N}");
    private readonly ImportFaults faults = new();
    private readonly DynamoDbClient client;

    public ImportFailureTests() =>
        client = new DynamoDbClient(
            o => new ImportFaultStore(o, faults),
            new DynamoDbLiteOptions($"Data Source=importfault_{Guid.NewGuid():N};Mode=Memory;Cache=Shared"));

    public void Dispose()
    {
        client.Dispose();
        try
        {
            if (Directory.Exists(source))
                Directory.Delete(source, true);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // Best-effort cleanup
        }
    }

    private async Task WriteSourceAsync(params string[] lines)
    {
        var dataDir = Path.Combine(source, "AWSDynamoDB", "export", "data");
        _ = Directory.CreateDirectory(dataDir);
        await File.WriteAllTextAsync(
            Path.Combine(dataDir, "data.json"), string.Join('\n', lines) + "\n", Encoding.UTF8,
            TestContext.Current.CancellationToken);
    }

    private ImportTableRequest ImportFrom(string tableName) =>
        new()
        {
            S3BucketSource = new S3BucketSource { S3Bucket = source },
            InputFormat = InputFormat.DYNAMODB_JSON,
            TableCreationParameters = new TableCreationParameters
            {
                TableName = tableName,
                KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
                AttributeDefinitions =
                    [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }]
            }
        };

    private async Task<ListImportsResponse> ListImportsAsync(string tableName) =>
        await client.ListImportsAsync(new ListImportsRequest
        {
            TableArn = $"arn:aws:dynamodb:local:000000000000:table/{tableName}"
        }, TestContext.Current.CancellationToken);

    // Issue #190: an unexpected failure is not an item validation error. It still ends FAILED,
    // and the counts reached before it are recorded.
    [Fact]
    public async Task Import_Write_Failure_Fails_With_Internal_Error_And_Counts()
    {
        const string tableName = "WriteFailureImportTable";
        await WriteSourceAsync(
            """{"Item":{"PK":{"S":"pk1"}}}""",
            """{"Item":{"PK":{"S":"pk2"}}}""",
            """{"Item":{"PK":{"S":"pk3"}}}""");
        faults.FailWritesAfter = 2;

        var response = await client.ImportTableAsync(ImportFrom(tableName), TestContext.Current.CancellationToken);
        var described = (await client.DescribeImportAsync(new DescribeImportRequest
        {
            ImportArn = response.ImportTableDescription.ImportArn
        }, TestContext.Current.CancellationToken)).ImportTableDescription;

        Assert.Equal(ImportStatus.FAILED, described.ImportStatus);
        Assert.Equal("INTERNAL_ERROR", described.FailureCode);
        Assert.Equal("simulated write failure", described.FailureMessage);
        Assert.Equal(2, described.ImportedItemCount);
        Assert.Equal(3, described.ProcessedItemCount);
        Assert.Equal(0, described.ErrorCount);

        faults.FailWritesAfter = null;
        var scan = await client.ScanAsync(new ScanRequest { TableName = tableName }, TestContext.Current.CancellationToken);
        Assert.Equal(2, scan.Count);
    }

    // Issue #195: a caller that loses the race to create the table (another caller creates it
    // between the existence check and the create) is rejected with ResourceInUseException and,
    // as in real DynamoDB, leaves no import behind.
    [Fact]
    public async Task Import_Losing_Create_Race_Throws_ResourceInUse_And_Records_No_Import()
    {
        const string tableName = "LostRaceImportTable";
        await WriteSourceAsync("""{"Item":{"PK":{"S":"pk1"}}}""");
        _ = await client.CreateTableAsync(new CreateTableRequest
        {
            TableName = tableName,
            KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }]
        }, TestContext.Current.CancellationToken);
        faults.HideTables = true;

        _ = await Assert.ThrowsAsync<ResourceInUseException>(() =>
            client.ImportTableAsync(ImportFrom(tableName), TestContext.Current.CancellationToken));

        faults.HideTables = false;
        Assert.Empty((await ListImportsAsync(tableName)).ImportSummaryList);
    }

    // A CreateTable that loses the same race is rejected with ResourceInUseException rather than
    // the store's constraint violation.
    [Fact]
    public async Task CreateTable_Losing_Create_Race_Throws_ResourceInUse()
    {
        var request = new CreateTableRequest
        {
            TableName = "LostRaceTable",
            KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }]
        };
        _ = await client.CreateTableAsync(request, TestContext.Current.CancellationToken);
        faults.HideTables = true;

        _ = await Assert.ThrowsAsync<ResourceInUseException>(() =>
            client.CreateTableAsync(request, TestContext.Current.CancellationToken));
    }
}
