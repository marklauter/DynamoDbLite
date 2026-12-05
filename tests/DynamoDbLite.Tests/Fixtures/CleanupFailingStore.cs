namespace DynamoDbLite.Tests.Fixtures;

// A working in-memory store whose TTL sweep always throws. Everything else behaves normally, so a
// test can prove that a failing sweep does not fail the read that triggered it. Real SQLite will not
// fail a sweep on demand, so this is the only way to reach that path.
internal sealed class CleanupFailingStore
    : InMemoryTestStore
{
    // A factory rather than a single exception, so each throw is a fresh instance with its own stack.
    private readonly Func<Exception> sweepFailure;

    internal CleanupFailingStore(DynamoDbLiteOptions options, Func<Exception>? sweepFailure = null)
        : base(options) =>
        this.sweepFailure = sweepFailure
            ?? (static () => new InvalidOperationException("simulated TTL sweep failure"));

    internal override Task CleanupExpiredItemsAsync(
        string tableName,
        CancellationToken cancellationToken = default) =>
        throw sweepFailure();
}
