using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;

namespace DynamoDbLite.Tests.Fixtures;

// Records every log entry so a test can assert what the client logged.
internal sealed class CapturingLogger
    : ILogger<DynamoDbClient>
{
    internal ConcurrentQueue<(EventId EventId, string Message, Exception? Exception)> Entries { get; } = new();

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(
        LogLevel logLevel, EventId eventId, TState state, Exception? exception,
        Func<TState, Exception?, string> formatter) =>
        Entries.Enqueue((eventId, formatter(state, exception), exception));
}
