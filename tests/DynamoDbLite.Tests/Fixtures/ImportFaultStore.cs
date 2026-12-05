using DynamoDbLite.SqliteStores;
using Microsoft.Data.Sqlite;
using System.Data.Common;

namespace DynamoDbLite.Tests.Fixtures;

// A working in-memory store that can fail an item write after a number of successful writes, and
// can report every table as absent, which reproduces a caller losing a create race: the table is
// created by someone else between the existence check and the create.
internal sealed class ImportFaultStore
    : SqliteStore
{
    private bool disposed;

    // Mirrors InMemorySqliteStore: the sentinel keeps the shared in-memory database alive.
    private readonly SqliteConnection sentinel;

    private readonly ImportFaults faults;

    private int writes;

    internal ImportFaultStore(DynamoDbLiteOptions options, ImportFaults faults)
        : base(options, createTables: false)
    {
        this.faults = faults;
        sentinel = new SqliteConnection(ConnectionString);
        sentinel.Open();
        CreateTables();
    }

    internal override Task<bool> TableExistsAsync(string tableName, CancellationToken cancellationToken = default) =>
        faults.HideTables ? Task.FromResult(false) : base.TableExistsAsync(tableName, cancellationToken);

    internal override Task<string?> PutItemAsync(
        string tableName, string pk, string sk, string itemJson,
        double? skNum = null, double? ttlEpoch = null, double? nowEpoch = null,
        CancellationToken cancellationToken = default) =>
        faults.FailWritesAfter is { } limit && Interlocked.Increment(ref writes) > limit
            ? throw new InvalidOperationException("simulated write failure")
            : base.PutItemAsync(tableName, pk, sk, itemJson, skNum, ttlEpoch, nowEpoch, cancellationToken);

    protected override async Task<DbConnection> OpenConnectionAsync(CancellationToken ct)
    {
        var connection = new SqliteConnection(ConnectionString);
        await connection.OpenAsync(ct);
        await PrepareConnectionAsync(connection, ct);
        return connection;
    }

    public override void Dispose()
    {
        if (!disposed)
        {
            sentinel.Dispose();
            disposed = true;
        }

        base.Dispose();
    }
}

// The faults an ImportFaultStore injects, set by the test while the client owns the store.
internal sealed class ImportFaults
{
    // Item writes allowed before the next one throws; null never fails.
    internal int? FailWritesAfter { get; set; }

    internal bool HideTables { get; set; }
}
