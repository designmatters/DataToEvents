namespace DataToEvents.Storage;

/// <summary>
/// Persists what a feed looked like after the last successful run: one content hash per
/// (feed, partition, key). Implementations own their storage completely, including creating
/// whatever schema they need on first use.
/// </summary>
public interface ISnapshotStore
{
    /// <summary>Every partition this feed has ever stored keys under.</summary>
    Task<IReadOnlyCollection<string>> GetPartitions(string feed, CancellationToken cancellationToken);

    /// <summary>The stored hash per key for one partition. Empty when the partition is unknown.</summary>
    Task<IReadOnlyDictionary<string, string>> GetHashes(
        string feed, string partition, CancellationToken cancellationToken);

    /// <summary>
    /// Applies one partition's diff atomically: upserts and removals either all land or none do,
    /// so a failed apply leaves the previous snapshot intact and the next run re-detects the
    /// same changes.
    /// </summary>
    Task Apply(
        string feed,
        string partition,
        IReadOnlyCollection<KeyHash> upserts,
        IReadOnlyCollection<string> removals,
        CancellationToken cancellationToken);
}

public readonly record struct KeyHash(string Key, string Hash);
