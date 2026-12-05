using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.SqliteStores;
using DynamoDbLite.Tests.Fixtures;
using System.Globalization;
using System.Text.Json;

namespace DynamoDbLite.Tests;

// The SDK unmarshals timestamps as UTC with millisecond precision, so the client returns them the same way.
public sealed class TimestampTests
    : DynamoDbClientFixture
{
    private readonly string tempDir = Path.Combine(Path.GetTempPath(), $"dynamo_timestamp_test_{Guid.NewGuid():N}");
    private const string ManifestTimeFormat = "yyyy-MM-dd'T'HH:mm:ss.fff'Z'";
    private readonly DateTime before = TruncateToMilliseconds(DateTime.UtcNow);

    public override async ValueTask DisposeAsync()
    {
        await base.DisposeAsync();
        try
        {
            if (Directory.Exists(tempDir))
                Directory.Delete(tempDir, true);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // best-effort cleanup
        }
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

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task TableDescription_Timestamps_Are_Utc(StoreType st)
    {
        var client = Client(st);
        var ct = TestContext.Current.CancellationToken;
        var created = await client.CreateTableAsync(new CreateTableRequest
        {
            TableName = TestTableName,
            KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
            AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }]
        }, ct);
        AssertUtcInstant(created.TableDescription.CreationDateTime);

        var table = (await client.DescribeTableAsync(TestTableName, ct)).Table;
        AssertUtcInstant(table.CreationDateTime);

        var deleted = await client.DeleteTableAsync(TestTableName, ct);
        AssertUtcInstant(deleted.TableDescription.CreationDateTime);
    }

    [Theory]
    [InlineData(StoreType.DdbLiteFile)]
    [InlineData(StoreType.DdbLite)]
    public async Task Export_And_Import_Timestamps_Are_Utc(StoreType st)
    {
        var client = Client(st);
        var ct = TestContext.Current.CancellationToken;
        await CreateHashOnlyTableAsync(client, TestTableName, ct);
        _ = await client.PutItemAsync(new PutItemRequest
        {
            TableName = TestTableName,
            Item = new Dictionary<string, AttributeValue> { ["PK"] = new() { S = "pk1" } }
        }, ct);

        var exported = await client.ExportTableToPointInTimeAsync(new ExportTableToPointInTimeRequest
        {
            TableArn = $"arn:aws:dynamodb:local:000000000000:table/{TestTableName}",
            S3Bucket = tempDir,
            ExportFormat = ExportFormat.DYNAMODB_JSON
        }, ct);
        AssertUtcInstant(exported.ExportDescription.StartTime);

        var export = (await client.DescribeExportAsync(new DescribeExportRequest
        {
            ExportArn = exported.ExportDescription.ExportArn
        }, ct)).ExportDescription;
        Assert.Equal(ExportStatus.COMPLETED, export.ExportStatus);
        AssertUtcInstant(export.StartTime);
        AssertUtcInstant(export.EndTime);

        // The manifest carries the same instants the API returns, at the same millisecond precision.
        using var manifest = JsonDocument.Parse(await File.ReadAllTextAsync(export.ExportManifest, ct));
        Assert.Equal(export.StartTime!.Value.ToString(ManifestTimeFormat, CultureInfo.InvariantCulture),
            manifest.RootElement.GetProperty("startTime").GetString());
        Assert.Equal(export.EndTime!.Value.ToString(ManifestTimeFormat, CultureInfo.InvariantCulture),
            manifest.RootElement.GetProperty("endTime").GetString());

        var imported = await client.ImportTableAsync(new ImportTableRequest
        {
            S3BucketSource = new S3BucketSource { S3Bucket = tempDir },
            InputFormat = InputFormat.DYNAMODB_JSON,
            TableCreationParameters = new TableCreationParameters
            {
                TableName = SecondTableName,
                KeySchema = [new KeySchemaElement { AttributeName = "PK", KeyType = KeyType.HASH }],
                AttributeDefinitions = [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.S }]
            }
        }, ct);
        AssertUtcInstant(imported.ImportTableDescription.StartTime);

        var import = (await client.DescribeImportAsync(new DescribeImportRequest
        {
            ImportArn = imported.ImportTableDescription.ImportArn
        }, ct)).ImportTableDescription;
        Assert.Equal(ImportStatus.COMPLETED, import.ImportStatus);
        AssertUtcInstant(import.StartTime);
        AssertUtcInstant(import.EndTime);

        var summary = Assert.Single((await client.ListImportsAsync(new ListImportsRequest(), ct)).ImportSummaryList);
        AssertUtcInstant(summary.StartTime);
        AssertUtcInstant(summary.EndTime);
    }
}

public sealed class TimestampOrderingTests
{
    // Records created back to back must list newest first, even when their ARNs sort the other way,
    // so stored timestamps need enough precision to separate them.
    [Fact]
    public async Task Back_To_Back_Exports_List_Newest_First()
    {
        var ct = TestContext.Current.CancellationToken;
        using var store = new InMemorySqliteStore(
            new DynamoDbLiteOptions($"Data Source=Test_{Guid.NewGuid():N};Mode=Memory;Cache=Shared"));

        var created = new List<string>();
        for (var i = 0; i < 20; i++)
        {
            var arn = $"arn:aws:dynamodb:local:000000000000:table/T/export/{99 - i:D2}";
            await store.CreateExportRecordAsync(arn, "T", "DYNAMODB_JSON", "bucket", "", Timestamp.Now(), null, ct);
            created.Add(arn);
        }

        var listed = await store.ListExportRecordsAsync(null, null, null, ct);
        Assert.Equal(Enumerable.Reverse(created), listed.Select(static r => r.ExportArn));
    }
}
