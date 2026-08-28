using DataToEvents.Storage;
using Microsoft.Extensions.Logging;

namespace DataToEvents;

/// <summary>
/// Non-generic view of a configured feed, so the runtime can hold and schedule feeds of
/// different item types together.
/// </summary>
public abstract class FeedDefinition
{
    internal FeedDefinition(string name, TimeSpan interval)
    {
        Name = name;
        Interval = interval;
    }

    public string Name { get; }

    public TimeSpan Interval { get; }

    internal abstract Task<FeedRunResult> RunOnce(
        ISnapshotStore store, ChangeDelivery deliver, ILogger logger, CancellationToken cancellationToken);
}

public sealed class FeedDefinition<T> : FeedDefinition
{
    internal FeedDefinition(
        string name,
        Func<CancellationToken, Task<IReadOnlyCollection<T>>> source,
        Func<T, string> key,
        Func<T, string> partition,
        Func<T, object?> compare,
        Func<Change<T>, object?> map,
        TimeSpan interval) : base(name, interval)
    {
        Source = source;
        Key = key;
        Partition = partition;
        Compare = compare;
        Map = map;
    }

    internal Func<CancellationToken, Task<IReadOnlyCollection<T>>> Source { get; }
    internal Func<T, string> Key { get; }
    internal Func<T, string> Partition { get; }
    internal Func<T, object?> Compare { get; }
    internal Func<Change<T>, object?> Map { get; }

    internal override Task<FeedRunResult> RunOnce(
        ISnapshotStore store, ChangeDelivery deliver, ILogger logger, CancellationToken cancellationToken) =>
        FeedRunner.RunOnce(this, store, deliver, logger, cancellationToken);
}

/// <summary>Delivers one partition's mapped events, in detection order. Throwing fails that partition's run.</summary>
public delegate Task ChangeDelivery(IReadOnlyList<object> events, CancellationToken cancellationToken);

/// <summary>What one run of one feed did, for logging and tests.</summary>
public readonly record struct FeedRunResult(int Partitions, int FailedPartitions, int EventsDelivered);
