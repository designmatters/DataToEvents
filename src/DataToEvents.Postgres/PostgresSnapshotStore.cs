using DataToEvents.Storage;
using Npgsql;

namespace DataToEvents.Postgres;

/// <summary>
/// Snapshots in a PostgreSQL schema this store creates and owns. One row per
/// (feed, partition, key) holding the content hash — payloads never touch the database.
/// </summary>
public sealed class PostgresSnapshotStore : ISnapshotStore, IAsyncDisposable
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;
    private readonly string _schema;
    private readonly SemaphoreSlim _bootstrapGate = new(1, 1);
    private volatile bool _bootstrapped;

    public PostgresSnapshotStore(string connectionString, string schema = "data_to_events")
        : this(NpgsqlDataSource.Create(connectionString), schema) =>
        _ownsDataSource = true;

    public PostgresSnapshotStore(NpgsqlDataSource dataSource, string schema = "data_to_events")
    {
        // The schema name is interpolated into DDL/DML, so it is confined to identifier
        // characters rather than trusted as-is.
        if (!schema.All(c => char.IsAsciiLetterLower(c) || char.IsAsciiDigit(c) || c == '_')
            || schema.Length == 0 || char.IsAsciiDigit(schema[0]))
        {
            throw new ArgumentException(
                $"'{schema}' is not a usable schema name: lowercase letters, digits and underscores only.",
                nameof(schema));
        }

        _dataSource = dataSource;
        _schema = schema;
    }

    public async Task<IReadOnlyCollection<string>> GetPartitions(string feed, CancellationToken cancellationToken)
    {
        await EnsureBootstrapped(cancellationToken);

        await using var command = _dataSource.CreateCommand(
            $"select distinct partition from {_schema}.snapshots where feed = $1");
        command.Parameters.AddWithValue(feed);

        var partitions = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            partitions.Add(reader.GetString(0));
        return partitions;
    }

    public async Task<IReadOnlyDictionary<string, string>> GetHashes(
        string feed, string partition, CancellationToken cancellationToken)
    {
        await EnsureBootstrapped(cancellationToken);

        await using var command = _dataSource.CreateCommand(
            $"select key, hash from {_schema}.snapshots where feed = $1 and partition = $2");
        command.Parameters.AddWithValue(feed);
        command.Parameters.AddWithValue(partition);

        var hashes = new Dictionary<string, string>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            hashes[reader.GetString(0)] = reader.GetString(1);
        return hashes;
    }

    public async Task Apply(
        string feed,
        string partition,
        IReadOnlyCollection<KeyHash> upserts,
        IReadOnlyCollection<string> removals,
        CancellationToken cancellationToken)
    {
        await EnsureBootstrapped(cancellationToken);

        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        if (upserts.Count > 0)
        {
            await using var upsert = new NpgsqlCommand(
                $"""
                 insert into {_schema}.snapshots (feed, partition, key, hash, updated_at)
                 select $1, $2, key, hash, now()
                 from unnest($3::text[], $4::text[]) as changes (key, hash)
                 on conflict (feed, partition, key)
                 do update set hash = excluded.hash, updated_at = excluded.updated_at
                 """, connection, transaction);
            upsert.Parameters.AddWithValue(feed);
            upsert.Parameters.AddWithValue(partition);
            upsert.Parameters.AddWithValue(upserts.Select(u => u.Key).ToArray());
            upsert.Parameters.AddWithValue(upserts.Select(u => u.Hash).ToArray());
            await upsert.ExecuteNonQueryAsync(cancellationToken);
        }

        if (removals.Count > 0)
        {
            await using var delete = new NpgsqlCommand(
                $"delete from {_schema}.snapshots where feed = $1 and partition = $2 and key = any($3)",
                connection, transaction);
            delete.Parameters.AddWithValue(feed);
            delete.Parameters.AddWithValue(partition);
            delete.Parameters.AddWithValue(removals.ToArray());
            await delete.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
    }

    private async Task EnsureBootstrapped(CancellationToken cancellationToken)
    {
        if (_bootstrapped)
            return;

        await _bootstrapGate.WaitAsync(cancellationToken);
        try
        {
            if (_bootstrapped)
                return;

            await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);

            // Serializes concurrent bootstrappers across processes; released with the session.
            await using (var advisoryLock = new NpgsqlCommand(
                             "select pg_advisory_lock(hashtext('data_to_events_bootstrap'))", connection))
            {
                await advisoryLock.ExecuteNonQueryAsync(cancellationToken);
            }

            await using (var create = new NpgsqlCommand(
                             $"""
                              create schema if not exists {_schema};
                              create table if not exists {_schema}.snapshots (
                                  feed        text not null,
                                  partition   text not null,
                                  key         text not null,
                                  hash        text not null,
                                  updated_at  timestamptz not null,
                                  primary key (feed, partition, key)
                              );
                              """, connection))
            {
                await create.ExecuteNonQueryAsync(cancellationToken);
            }

            _bootstrapped = true;
        }
        finally
        {
            _bootstrapGate.Release();
        }
    }

    public ValueTask DisposeAsync() => _ownsDataSource ? _dataSource.DisposeAsync() : ValueTask.CompletedTask;
}
