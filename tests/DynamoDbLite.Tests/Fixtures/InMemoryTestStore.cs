using DynamoDbLite.SqliteStores;
using Microsoft.Data.Sqlite;
using System.Data.Common;

namespace DynamoDbLite.Tests.Fixtures;

// A working in-memory store for fault-injecting subclasses to override. Mirrors
// InMemorySqliteStore, which is sealed: the sentinel keeps the shared in-memory database alive,
// because a Mode=Memory;Cache=Shared database is reclaimed when its last connection closes.
internal abstract class InMemoryTestStore
    : SqliteStore
{
    private readonly SqliteConnection sentinel;
    private bool disposed;

    protected InMemoryTestStore(DynamoDbLiteOptions options)
        : base(options, createTables: false)
    {
        sentinel = new SqliteConnection(ConnectionString);
        sentinel.Open();
        CreateTables();
    }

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
