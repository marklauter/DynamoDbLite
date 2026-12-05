using System.Globalization;

namespace DynamoDbLite;

/// <summary>Stored timestamps: round-trip UTC strings, returned as the SDK unmarshals them (UTC, millisecond precision).</summary>
internal static class Timestamp
{
    internal static string Now() => DateTime.UtcNow.ToString("O", CultureInfo.InvariantCulture);

    internal static DateTime Parse(string value)
    {
        var parsed = DateTime.Parse(
            value, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);
        return new DateTime(parsed.Ticks - (parsed.Ticks % TimeSpan.TicksPerMillisecond), DateTimeKind.Utc);
    }
}
