using System.Diagnostics.CodeAnalysis;
using System.IO.Compression;
using ZstdSharp;

namespace DynamoDbLite;

// Opens an import data file as the caller's InputCompressionType declares it: GZIP, ZSTD, or
// NONE (plain JSON lines), and explains a file that cannot be read as declared.
internal static class ImportDataFile
{
    internal const string None = "NONE";
    internal const string Gzip = "GZIP";
    internal const string Zstd = "ZSTD";

    // Ordered as real DynamoDB lists the enum in its validation message.
    internal static readonly string[] Supported = [Zstd, None, Gzip];

    private const int ReaderBufferSize = 64 * 1024;

    private static readonly byte[] GzipMagic = [0x1F, 0x8B];
    private static readonly byte[] ZstdMagic = [0x28, 0xB5, 0x2F, 0xFD];

    [SuppressMessage("Reliability", "CA2000:Dispose objects before losing scope", Justification = "Each stream takes ownership of the one it wraps and the returned reader owns the chain; the wrapper constructors do no I/O and throw only on out-of-memory")]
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
            // ZstdSharp defaults leaveOpen to true; the reader owns the file through this stream.
            Zstd => new DecompressionStream(file, leaveOpen: false),
            _ => file,
        };
        return new StreamReader(new ByteCountingStream(stream), bufferSize: ReaderBufferSize);
    }

    // Explains a failure to read the file as its declared compression, or returns null for one
    // that is not about the codec: the file is not in the declared compression, or is corrupt or
    // cut off. ZstdSharp reports a truncated frame as EndOfStreamException; GZipStream ends
    // quietly on a truncated member, so a cut-off GZIP file ends in an incomplete final line.
    internal static string? ExplainReadFailure(string filePath, string compression, Exception ex) =>
        compression != None && ex is InvalidDataException or ZstdException or EndOfStreamException
            ? $"Data file '{Path.GetFileName(filePath)}' could not be decompressed as {compression}: {ex.Message}"
            : null;

    // Explains a file declared NONE that starts with a GZIP or ZSTD signature: the caller left
    // InputCompressionType unset for a compressed file. Returns null otherwise.
    internal static string? ExplainCompressionMismatch(string filePath, string compression) =>
        compression == None && DetectCompression(filePath) is { } actual
            ? $"Data file '{Path.GetFileName(filePath)}' appears to be {actual}-compressed, but InputCompressionType is NONE"
            : null;

    // Best effort: a file that cannot be opened here fails when the import opens it.
    private static string? DetectCompression(string filePath)
    {
        Span<byte> header = stackalloc byte[4];
        int read;
        try
        {
            using var file = File.OpenRead(filePath);
            read = file.ReadAtLeast(header, header.Length, throwOnEndOfStream: false);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return null;
        }

        header = header[..read];
        return header.StartsWith(GzipMagic) ? Gzip
            : header.StartsWith(ZstdMagic) ? Zstd
            : null;
    }
}
