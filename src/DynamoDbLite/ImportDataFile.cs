using System.IO.Compression;
using ZstdSharp;

namespace DynamoDbLite;

// Reads an import data file as the caller's InputCompressionType declares it: GZIP, ZSTD, or
// NONE (plain JSON lines). A file that does not decompress as declared fails with a message
// naming the file and the declared compression, rather than surfacing as a JSON parse error.
internal static class ImportDataFile
{
    internal const string None = "NONE";
    internal const string Gzip = "GZIP";
    internal const string Zstd = "ZSTD";

    internal static bool IsSupported(string compression) =>
        compression is None or Gzip or Zstd;

    internal static Stream Open(string filePath, string compression)
    {
        var file = new FileStream(
            filePath, FileMode.Open, FileAccess.Read, FileShare.Read, bufferSize: 4096, useAsync: true);
        return compression switch
        {
            Gzip => new GZipStream(file, CompressionMode.Decompress),
            Zstd => new DecompressionStream(file),
            _ => file,
        };
    }

    internal static async Task<string?> ReadLineAsync(
        StreamReader reader, string filePath, string compression)
    {
        try
        {
            return await reader.ReadLineAsync();
        }
        catch (Exception ex) when (ex is InvalidDataException or ZstdException)
        {
            throw new InvalidDataException(
                $"Data file '{Path.GetFileName(filePath)}' could not be decompressed as {compression}: {ex.Message}",
                ex);
        }
    }
}
