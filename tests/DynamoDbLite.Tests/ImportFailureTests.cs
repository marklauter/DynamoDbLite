using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.Tests.Fixtures;

namespace DynamoDbLite.Tests;

// Import failure paths that real SQLite will not produce to order, reached through a store that
// fails on demand.
public sealed class ImportFailureTests
    : IDisposable
{
    private readonly string source = Path.Combine(Path.GetTempPath(), $"dynamo_import_fault_{Guid.NewGuid():N}");
    private readonly DynamoDbClient client = new(
        static o => new ImportFaultStore(o, failWritesAfter: 2),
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

    // Issue #190: an unexpected failure is not an item validation error. It still ends FAILED,
    // and the counts reached before it are recorded.
    [Fact]
    public async Task Import_Write_Failure_Fails_With_Internal_Error_And_Counts()
    {
        const string tableName = "WriteFailureImportTable";
        _ = await ImportTestsBase.WriteExportLayoutAsync(
            source,
            """{"Item":{"PK":{"S":"pk1"}}}""",
            """{"Item":{"PK":{"S":"pk2"}}}""",
            """{"Item":{"PK":{"S":"pk3"}}}""");

        var response = await client.ImportTableAsync(
            ImportTestsBase.ImportFrom(source, tableName), TestContext.Current.CancellationToken);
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

        var scan = await client.ScanAsync(new ScanRequest { TableName = tableName }, TestContext.Current.CancellationToken);
        Assert.Equal(2, scan.Count);
    }
}
