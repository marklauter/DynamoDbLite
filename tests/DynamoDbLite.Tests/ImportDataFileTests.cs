namespace DynamoDbLite.Tests;

public sealed class ImportDataFileTests
{
    // Sniffing a NONE file for a compression signature is best effort: a file that cannot be
    // opened is left for the import to fail on, not reported as a mismatch.
    [Fact]
    public void ExplainCompressionMismatch_Returns_Null_When_File_Cannot_Be_Opened()
    {
        var missing = Path.Combine(Path.GetTempPath(), $"dynamo_import_gone_{Guid.NewGuid():N}.json");

        Assert.Null(ImportDataFile.ExplainCompressionMismatch(missing, ImportDataFile.None));
    }
}
