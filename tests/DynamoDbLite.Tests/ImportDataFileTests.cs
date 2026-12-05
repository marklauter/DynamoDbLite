using System.Text.Json;

namespace DynamoDbLite.Tests;

public sealed class ImportDataFileTests
{
    // Review finding: explaining a JSON failure under NONE reopens the file to sniff for a
    // compression signature; if that reopen fails, its IOException must not replace the
    // original parse failure.
    [Fact]
    public void ExplainFailure_Keeps_Json_Failure_When_File_Cannot_Be_Reopened()
    {
        var missing = Path.Combine(Path.GetTempPath(), $"dynamo_import_gone_{Guid.NewGuid():N}.json");
        var parseFailure = new JsonException("'x' is an invalid start of a value.");

        var explained = ImportDataFile.ExplainFailure(missing, ImportDataFile.None, parseFailure);

        Assert.NotNull(explained);
        Assert.Same(parseFailure, explained.InnerException);
        Assert.Contains("is not valid JSON", explained.Message, StringComparison.Ordinal);
    }
}
