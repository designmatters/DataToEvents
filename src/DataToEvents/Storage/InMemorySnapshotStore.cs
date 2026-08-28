using System.Collections.Concurrent;

namespace DataToEvents.Storage;

/// <summary>
/// Process-local snapshots: every restart replays the full data set as <c>Added</c>. Meant for
/// tests and experiments; any real deployment wants a durable provider.
/// </summary>
public sealed class InMemorySnapshotStore : ISnapshotStore
{
    private readonly ConcurrentDictionary<(string Feed, string Partition), Dictionary<string, string>> _partitions = new();

    public Task<IReadOnlyCollection<string>> GetPartitions(string feed, CancellationToken cancellationToken) =>
        Task.FromResult<IReadOnlyCollection<string>>(
            _partitions.Keys.Where(k => k.Feed == feed).Select(k => k.Partition).ToArray());

    public Task<IReadOnlyDictionary<string, string>> GetHashes(
        string feed, string partition, CancellationToken cancellationToken)
    {
        if (!_partitions.TryGetValue((feed, partition), out var hashes))
            return Task.FromResult<IReadOnlyDictionary<string, string>>(new Dictionary<string, string>());

        lock (hashes)
        {
            return Task.FromResult<IReadOnlyDictionary<string, string>>(new Dictionary<string, string>(hashes));
        }
    }

    public Task Apply(
        string feed,
        string partition,
        IReadOnlyCollection<KeyHash> upserts,
        IReadOnlyCollection<string> removals,
        CancellationToken cancellationToken)
    {
        var hashes = _partitions.GetOrAdd((feed, partition), _ => new Dictionary<string, string>());

        lock (hashes)
        {
            foreach (var upsert in upserts)
                hashes[upsert.Key] = upsert.Hash;
            foreach (var key in removals)
                hashes.Remove(key);
        }

        return Task.CompletedTask;
    }
}
