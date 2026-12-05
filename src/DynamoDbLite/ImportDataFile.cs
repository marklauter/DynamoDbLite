using System.Diagnostics.CodeAnalysis;
using System.IO.Compression;
using System.Text.Json;
using ZstdSharp;

namespace DynamoDbLite;

// Opens an import data file as the caller's InputCompressionType declares it: GZIP, ZSTD, or
// NONE (plain JSON lines), and explains a file that fails to read in terms of that file.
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

    [SuppressMessage("Reliability", "CA2000:Dispose objects before losing scope", Justification = "Each stream owns the one it wraps; the returned reader owns them all")]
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

    // The source bytes a reader from OpenReader has consumed, after decompression. Read to the
    // end, this is the file's uncompressed size, newlines and blank lines included.
    internal static long BytesRead(StreamReader reader) =>
        ((ByteCountingStream)reader.BaseStream).BytesRead;

    // Rewrites a read or parse failure so it names the file and the declared compression, or
    // returns null for failures that are not about reading the file (e.g. item validation).
    //   - The codec rejected the bytes: the file is not in the declared compression, or is
    //     corrupt or cut off. ZstdSharp reports a truncated frame as EndOfStreamException.
    //   - Declared NONE but the file starts with a GZIP or ZSTD signature: the caller left
    //     InputCompressionType unset for a compressed file.
    //   - Invalid JSON otherwise. GZipStream ends quietly on a truncated member, so a cut-off
    //     GZIP file surfaces here as an incomplete final line.
    internal static Exception? ExplainFailure(string filePath, string compression, Exception ex)
    {
        var name = Path.GetFileName(filePath);

        if (compression != None && ex is InvalidDataException or ZstdException or EndOfStreamException)
            return new InvalidDataException(
                $"Data file '{name}' could not be decompressed as {compression}: {ex.Message}", ex);

        if (ex is not JsonException)
            return null;

        if (compression == None && DetectCompression(filePath) is { } actual)
            return new InvalidDataException(
                $"Data file '{name}' appears to be {actual}-compressed, but InputCompressionType is NONE", ex);

        var truncationHint = compression == None ? string.Empty : "; a truncated compressed file also ends this way";
        return new InvalidDataException(
            $"Data file '{name}' ({compression}) contains a line that is not valid JSON{truncationHint}: {ex.Message}", ex);
    }

    // Best effort: if the file cannot be reopened, the caller reports the original JSON failure.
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
