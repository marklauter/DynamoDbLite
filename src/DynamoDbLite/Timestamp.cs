using System.Globalization;

namespace DynamoDbLite;

/// <summary>Stored timestamps: UTC strings at millisecond precision, returned as the SDK unmarshals them (Kind Utc).</summary>
internal static class Timestamp
{
    internal static string Now() => DateTime.UtcNow.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);

    // Truncation also covers rows stored at 100 ns precision by earlier versions.
    internal static DateTime Parse(string value)
    {
        var parsed = DateTime.Parse(
            value, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);
        return parsed.AddTicks(-(parsed.Ticks % TimeSpan.TicksPerMillisecond));
    }

    internal static DateTime? ParseOptional(string? value) => value is null ? null : Parse(value);
}
