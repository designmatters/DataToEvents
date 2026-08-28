using DataToEvents.Storage;
using Microsoft.Extensions.Logging;

namespace DataToEvents;

/// <summary>
/// One pull-diff-deliver cycle for one feed. Per partition: compare the pulled items' hashes
/// against the snapshot, map the transitions to events, deliver, then apply the diff to the
/// snapshot. Delivery comes first deliberately — a crash between the two replays the same
/// events on the next run, which idempotent consumers absorb, whereas the reverse order would
/// lose them. Each partition succeeds or fails on its own.
/// </summary>
internal static class FeedRunner
{
    public static async Task<FeedRunResult> RunOnce<T>(
        FeedDefinition<T> feed,
        ISnapshotStore store,
        ChangeDelivery deliver,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var items = await feed.Source(cancellationToken);

        var byPartition = new Dictionary<string, Dictionary<string, T>>();
        foreach (var item in items)
        {
            var partition = feed.Partition(item);
            var key = feed.Key(item);
            if (string.IsNullOrEmpty(key))
                continue;

            if (!byPartition.TryGetValue(partition, out var keyed))
                byPartition[partition] = keyed = new Dictionary<string, T>();
            keyed[key] = item;
        }

        // A partition that stored keys before but is absent from this pull still has to be
        // diffed, or its keys would never be reported removed.
        var partitions = new HashSet<string>(byPartition.Keys);
        partitions.UnionWith(await store.GetPartitions(feed.Name, cancellationToken));

        var failed = 0;
        var delivered = 0;
        foreach (var partition in partitions)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                delivered += await RunPartition(
                    feed, store, deliver, partition,
                    byPartition.TryGetValue(partition, out var keyed) ? keyed : new Dictionary<string, T>(),
                    cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                failed++;
                logger.LogError(ex, "Feed {Feed}: partition {Partition} failed; other partitions continue.",
                    feed.Name, partition);
            }
        }

        return new FeedRunResult(partitions.Count, failed, delivered);
    }

    private static async Task<int> RunPartition<T>(
        FeedDefinition<T> feed,
        ISnapshotStore store,
        ChangeDelivery deliver,
        string partition,
        Dictionary<string, T> current,
        CancellationToken cancellationToken)
    {
        var known = await store.GetHashes(feed.Name, partition, cancellationToken);

        var upserts = new List<KeyHash>();
        var removals = new List<string>();
        var events = new List<object>();

        foreach (var (key, item) in current)
        {
            var hash = ContentHash.Of(feed.Compare(item));

            if (!known.TryGetValue(key, out var knownHash))
                Collect(feed.Map(new Added<T>(partition, key, item)));
            else if (knownHash != hash)
                Collect(feed.Map(new Changed<T>(partition, key, item)));
            else
                continue;

            upserts.Add(new KeyHash(key, hash));
        }

        foreach (var key in known.Keys.Where(key => !current.ContainsKey(key)))
        {
            Collect(feed.Map(new Removed<T>(partition, key)));
            removals.Add(key);
        }

        if (upserts.Count == 0 && removals.Count == 0)
            return 0;

        if (events.Count > 0)
            await deliver(events, cancellationToken);

        await store.Apply(feed.Name, partition, upserts, removals, cancellationToken);

        return events.Count;

        void Collect(object? mapped)
        {
            if (mapped is not null)
                events.Add(mapped);
        }
    }
}
