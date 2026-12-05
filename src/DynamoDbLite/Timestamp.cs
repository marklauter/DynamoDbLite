using System.Diagnostics.CodeAnalysis;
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
        return parsed.AddTicks(-(parsed.Ticks % TimeSpan.TicksPerMillisecond));
    }

    [return: NotNullIfNotNull(nameof(value))]
    internal static DateTime? ParseOptional(string? value) => value is null ? null : Parse(value);
}
