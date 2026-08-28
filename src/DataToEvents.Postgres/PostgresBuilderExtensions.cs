using DataToEvents.Storage;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace DataToEvents.Postgres;

public static class PostgresBuilderExtensions
{
    /// <summary>
    /// Stores snapshots in PostgreSQL. The store creates and owns its schema
    /// (default <c>data_to_events</c>) on first use; the connection's role needs CREATE on the
    /// database once, and plain DML afterwards.
    /// </summary>
    public static DataToEventsBuilder UsePostgres(
        this DataToEventsBuilder builder, string connectionString, string schema = "data_to_events")
    {
        builder.Services.AddSingleton<ISnapshotStore>(new PostgresSnapshotStore(connectionString, schema));
        return builder;
    }

    /// <summary>Same, over a data source the host already owns (its pooling, its auth callbacks).</summary>
    public static DataToEventsBuilder UsePostgres(
        this DataToEventsBuilder builder, NpgsqlDataSource dataSource, string schema = "data_to_events")
    {
        builder.Services.AddSingleton<ISnapshotStore>(new PostgresSnapshotStore(dataSource, schema));
        return builder;
    }
}
