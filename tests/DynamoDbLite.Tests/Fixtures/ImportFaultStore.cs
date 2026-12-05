namespace DynamoDbLite.Tests.Fixtures;

// A working in-memory store whose item writes fail after a set number succeed, so a test can fail
// an import mid-flight, which real SQLite will not do to order.
internal sealed class ImportFaultStore(DynamoDbLiteOptions options, int failWritesAfter)
    : InMemoryTestStore(options)
{
    private int writes;

    internal override Task<string?> PutItemAsync(
        string tableName, string pk, string sk, string itemJson,
        double? skNum = null, double? ttlEpoch = null, double? nowEpoch = null,
        CancellationToken cancellationToken = default) =>
        Interlocked.Increment(ref writes) > failWritesAfter
            ? throw new InvalidOperationException("simulated write failure")
            : base.PutItemAsync(tableName, pk, sk, itemJson, skNum, ttlEpoch, nowEpoch, cancellationToken);
}
