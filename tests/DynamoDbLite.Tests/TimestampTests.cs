using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.Tests.Fixtures;

namespace DynamoDbLite.Tests;

// The SDK unmarshals timestamps as UTC with millisecond precision, so the client returns them the same way.
public abstract class TimestampTestsBase
    : IAsyncLifetime
{
    protected DynamoDbClient client = null!;

    protected abstract DynamoDbClient CreateClient();

    private readonly string tempDir = Path.Combine(Path.GetTempPath(), $"dynamo_timestamp_test_{Guid.NewGuid():N}");

    private const string TableName = "TimestampTable";
    private const string TableArn = "arn:aws:dynamodb:local:000000000000:table/TimestampTable";

    private DateTime before;

    public async ValueTask InitializeAsync()
    {
        client = CreateClient();
        before = TruncateToMilliseconds(DateTime.UtcNow);
        _ = await client.CreateTableAsync(new CreateTableRequest
        {
            TableName = TableName,
            KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }],
            ProvisionedThroughput = new ProvisionedThroughput { ReadCapacityUnits = 5, WriteCapacityUnits = 5 }
        }, TestContext.Current.CancellationToken);

        _ = await client.PutItemAsync(new PutItemRequest
        {
            TableName = TableName,
            Item = new Dictionary<string, AttributeValue> { ["PK"] = new() { S = "pk1" } }
        }, TestContext.Current.CancellationToken);
    }

    public virtual ValueTask DisposeAsync()
    {
        client.Dispose();
        try
        {
            if (Directory.Exists(tempDir))
                Directory.Delete(tempDir, true);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // best-effort cleanup
        }

        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    private static DateTime TruncateToMilliseconds(DateTime value) =>
        new(value.Ticks - (value.Ticks % TimeSpan.TicksPerMillisecond), value.Kind);

    private void AssertUtcInstant(DateTime? value)
    {
        var after = DateTime.UtcNow;
        _ = Assert.NotNull(value);
        Assert.Equal(DateTimeKind.Utc, value.Value.Kind);
        Assert.Equal(0, value.Value.Ticks % TimeSpan.TicksPerMillisecond);
        Assert.InRange(value.Value, before, after);
    }

    [Fact]
    public async Task TableDescription_Timestamps_Are_Utc()
    {
        var described = await client.DescribeTableAsync(TableName, TestContext.Current.CancellationToken);
        var table = described.Table;
        AssertUtcInstant(table.CreationDateTime);
        AssertUtcInstant(table.ProvisionedThroughput.LastIncreaseDateTime);
        AssertUtcInstant(table.ProvisionedThroughput.LastDecreaseDateTime);

        var deleted = await client.DeleteTableAsync(TableName, TestContext.Current.CancellationToken);
        AssertUtcInstant(deleted.TableDescription.CreationDateTime);
    }

    [Fact]
    public async Task CreateTable_Response_CreationDateTime_Is_Utc()
    {
        var created = await client.CreateTableAsync(new CreateTableRequest
        {
            TableName = "Other",
            KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }]
        }, TestContext.Current.CancellationToken);

        AssertUtcInstant(created.TableDescription.CreationDateTime);
    }

    [Fact]
    public async Task Export_And_Import_Timestamps_Are_Utc()
    {
        var exported = await client.ExportTableToPointInTimeAsync(new ExportTableToPointInTimeRequest
        {
            TableArn = TableArn,
            S3Bucket = tempDir,
            ExportFormat = ExportFormat.DYNAMODB_JSON
        }, TestContext.Current.CancellationToken);
        AssertUtcInstant(exported.ExportDescription.StartTime);

        var export = (await client.DescribeExportAsync(new DescribeExportRequest
        {
            ExportArn = exported.ExportDescription.ExportArn
        }, TestContext.Current.CancellationToken)).ExportDescription;
        Assert.Equal(ExportStatus.COMPLETED, export.ExportStatus);
        AssertUtcInstant(export.StartTime);
        AssertUtcInstant(export.EndTime);

        var imported = await client.ImportTableAsync(new ImportTableRequest
        {
            S3BucketSource = new S3BucketSource { S3Bucket = tempDir },
            InputFormat = InputFormat.DYNAMODB_JSON,
            TableCreationParameters = new TableCreationParameters
            {
                TableName = "ImportedTable",
                KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
                AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }]
            }
        }, TestContext.Current.CancellationToken);
        AssertUtcInstant(imported.ImportTableDescription.StartTime);

        var import = (await client.DescribeImportAsync(new DescribeImportRequest
        {
            ImportArn = imported.ImportTableDescription.ImportArn
        }, TestContext.Current.CancellationToken)).ImportTableDescription;
        Assert.Equal(ImportStatus.COMPLETED, import.ImportStatus);
        AssertUtcInstant(import.StartTime);
        AssertUtcInstant(import.EndTime);

        var summary = Assert.Single((await client.ListImportsAsync(new ListImportsRequest(),
            TestContext.Current.CancellationToken)).ImportSummaryList);
        AssertUtcInstant(summary.StartTime);
        AssertUtcInstant(summary.EndTime);
    }
}

public sealed class InMemoryTimestampTests : TimestampTestsBase
{
    protected override DynamoDbClient CreateClient() =>
        new(new DynamoDbLiteOptions($"Data Source=Test_{Guid.NewGuid():N};Mode=Memory;Cache=Shared"));
}

public sealed class FileBasedTimestampTests : TimestampTestsBase
{
    private string? dbPath;

    protected override DynamoDbClient CreateClient()
    {
        dbPath = FileBasedTestHelper.NewDbPath();
        return FileBasedTestHelper.CreateFileBasedClient(dbPath);
    }

    public override async ValueTask DisposeAsync()
    {
        await base.DisposeAsync();
        FileBasedTestHelper.Cleanup(dbPath);
    }
}
