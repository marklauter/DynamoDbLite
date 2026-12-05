using DynamoDbLite.SqliteStores;
using DynamoDbLite.SqliteStores.Models;
using System.Text.Json;

namespace DynamoDbLite;

internal static class ExportHelper
{
    private const int ItemsPerFile = 10_000;

    internal static string GenerateExportArn(string tableName)
    {
        var timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var guid = Guid.NewGuid().ToString("N")[..8];
        return $"{SqliteStore.TableArn(tableName)}/export/{timestamp}-{guid}";
    }

    internal static string GenerateImportArn(string tableName)
    {
        var timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var guid = Guid.NewGuid().ToString("N")[..8];
        return $"{SqliteStore.TableArn(tableName)}/import/{timestamp}-{guid}";
    }

    internal static string ExtractExportId(string exportArn)
    {
        var lastSlash = exportArn.LastIndexOf('/');
        return exportArn[(lastSlash + 1)..];
    }

    internal static string GetExportDirectory(string s3Bucket, string s3Prefix, string exportId) =>
        Path.Combine(s3Bucket, s3Prefix, "AWSDynamoDB", exportId);

    private static readonly JsonSerializerOptions WriteManifestOptions = new() { WriteIndented = true };

    internal static async Task WriteManifestAsync(
        string exportDir, string exportArn, string tableName,
        long itemCount, long billedSize, string startTime, string endTime, string format)
    {
        startTime = Timestamp.ToMilliseconds(startTime);
        endTime = Timestamp.ToMilliseconds(endTime);
        var manifest = new
        {
            version = "2020-06-30",
            exportArn,
            tableArn = SqliteStore.TableArn(tableName),
            tableId = tableName,
            exportTime = startTime,
            startTime,
            endTime,
            exportFormat = format,
            billedSizeBytes = billedSize,
            itemCount,
            outputType = "DYNAMODB_JSON",
            dataFileCount = (int)Math.Ceiling((double)itemCount / ItemsPerFile)
        };

        var json = JsonSerializer.Serialize(manifest, WriteManifestOptions);
        await File.WriteAllTextAsync(Path.Combine(exportDir, "manifest-summary.json"), json);
    }

    internal static async Task<(long ItemCount, long BilledSize)> WriteDataFilesAsync(
        string dataDir, List<ItemRow> items)
    {
        _ = Directory.CreateDirectory(dataDir);
        long billedSize = 0;
        var fileIndex = 0;

        for (var i = 0; i < items.Count; i += ItemsPerFile)
        {
            var chunk = items.GetRange(i, Math.Min(ItemsPerFile, items.Count - i));
            var fileName = $"{fileIndex:D8}.json";
            var lines = new List<string>(chunk.Count);

            foreach (var item in chunk)
            {
                var line = $"{{\"Item\":{item.ItemJson}}}";
                lines.Add(line);
                billedSize += line.Length;
            }

            await File.WriteAllLinesAsync(Path.Combine(dataDir, fileName), lines);
            fileIndex++;
        }

        return (items.Count, billedSize);
    }

    internal static List<string> FindDataFiles(string basePath)
    {
        var awsDir = Path.Combine(basePath, "AWSDynamoDB");
        if (!Directory.Exists(awsDir))
            return [];

        var exportDirs = Directory.GetDirectories(awsDir);
        if (exportDirs.Length == 0)
            return [];

        var allFiles = new List<string>();
        foreach (var exportDir in exportDirs)
        {
            var dataDir = Path.Combine(exportDir, "data");
            if (!Directory.Exists(dataDir))
                continue;

            // Every file in an export's data directory is read whatever its extension: real
            // DynamoDB exports name data files *.json.gz, and import does not filter objects by
            // name. Dot-files and files flagged hidden or system (.DS_Store; Thumbs.db on
            // Windows) are local-filesystem litter with no S3 counterpart, so they are skipped.
            allFiles.AddRange(new DirectoryInfo(dataDir).EnumerateFiles()
                .Where(static f => !f.Name.StartsWith('.')
                    && (f.Attributes & (FileAttributes.Hidden | FileAttributes.System)) == 0)
                .Select(static f => f.FullName));
        }

        allFiles.Sort(StringComparer.Ordinal);
        return allFiles;
    }
}
