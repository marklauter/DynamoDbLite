using System.IO.Compression;
using ZstdSharp;

namespace DynamoDbLite;

// Opens an import data file as the caller's InputCompressionType declares it: GZIP, ZSTD, or
// NONE (plain JSON lines).
internal static class ImportDataFile
{
    internal const string None = "NONE";
    internal const string Gzip = "GZIP";
    internal const string Zstd = "ZSTD";

    // Ordered as real DynamoDB lists the enum in its validation message.
    internal static readonly string[] Supported = [Zstd, None, Gzip];

    private const int ReaderBufferSize = 64 * 1024;

    internal static StreamReader OpenReader(string filePath, string compression)
    {
        // The decompressors read in large chunks of their own, so the file stream is unbuffered
        // for them and buffered only when it is read directly.
        var file = new FileStream(
            filePath, FileMode.Open, FileAccess.Read, FileShare.Read,
            bufferSize: compression == None ? 4096 : 0,
            FileOptions.Asynchronous | FileOptions.SequentialScan);
        Stream stream = compression switch
        {
            Gzip => new GZipStream(file, CompressionMode.Decompress),
            Zstd => new DecompressionStream(file),
            _ => file,
        };
        return new StreamReader(stream, bufferSize: ReaderBufferSize);
    }

    internal static bool IsDecompressionFailure(Exception ex) =>
        ex is InvalidDataException or ZstdException;

    internal static InvalidDataException DecompressionFailed(string filePath, string compression, Exception inner) =>
        new($"Data file '{Path.GetFileName(filePath)}' could not be decompressed as {compression}: {inner.Message}", inner);
}
