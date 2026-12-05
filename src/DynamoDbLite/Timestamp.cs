using System.Globalization;

namespace DynamoDbLite;

/// <summary>
/// Stored timestamps: round-trip UTC strings at full precision, so records created back to back stay ordered.
/// Returned as the SDK unmarshals them: Kind Utc, millisecond precision.
/// </summary>
internal static class Timestamp
{
    internal static string Now() => DateTime.UtcNow.ToString("O", CultureInfo.InvariantCulture);

    internal static DateTime Parse(string value)
    {
        var parsed = DateTime.Parse(
            value, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);
        return parsed.AddTicks(-(parsed.Ticks % TimeSpan.TicksPerMillisecond));
    }

    internal static DateTime? ParseOptional(string? value) => value is null ? null : Parse(value);

    /// <summary>A stored timestamp as written to files, matching the instant the API returns.</summary>
    internal static string ToMilliseconds(string value) =>
        Parse(value).ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);
}
