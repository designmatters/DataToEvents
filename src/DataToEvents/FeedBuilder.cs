namespace DataToEvents;

/// <summary>
/// Configures one feed: where its data comes from and how changes in it are detected and mapped.
/// <see cref="Source"/> and <see cref="Key"/> are required; everything else has a sensible
/// default — one partition, the whole item as the compared projection, the raw
/// <see cref="Change{T}"/> as the emitted event, a 15-minute pull.
/// </summary>
public sealed class FeedBuilder<T>
{
    private readonly string _name;
    private Func<CancellationToken, Task<IReadOnlyCollection<T>>>? _source;
    private Func<T, string>? _key;
    private Func<T, string> _partition = _ => "";
    private Func<T, object?> _compare = item => item;
    private Func<Change<T>, object?> _map = change => change;
    private TimeSpan _interval = TimeSpan.FromMinutes(15);

    internal FeedBuilder(string name) => _name = name;

    /// <summary>Pulls the current, complete data set. Missing keys count as removed.</summary>
    public FeedBuilder<T> Source(Func<CancellationToken, Task<IReadOnlyCollection<T>>> source)
    {
        _source = source;
        return this;
    }

    /// <summary>Stable identity of an item within its partition. Duplicates collapse, last wins.</summary>
    public FeedBuilder<T> Key(Func<T, string> key)
    {
        _key = key;
        return this;
    }

    /// <summary>
    /// Splits the data set into independently diffed scopes (a tenant, a region). Partitions
    /// fail independently: one partition's error never blocks the others.
    /// </summary>
    public FeedBuilder<T> Partition(Func<T, string> partition)
    {
        _partition = partition;
        return this;
    }

    /// <summary>
    /// The projection whose serialized form decides "changed". Fields outside it can change
    /// without emitting anything. Defaults to the whole item.
    /// </summary>
    public FeedBuilder<T> Compare(Func<T, object?> compare)
    {
        _compare = compare;
        return this;
    }

    /// <summary>
    /// Turns a detected change into the event to deliver. Return null to emit nothing for that
    /// change (the snapshot still advances). Defaults to delivering the <see cref="Change{T}"/>
    /// itself.
    /// </summary>
    public FeedBuilder<T> Map(Func<Change<T>, object?> map)
    {
        _map = map;
        return this;
    }

    public FeedBuilder<T> PullEvery(TimeSpan interval)
    {
        if (interval <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(interval), "The pull interval must be positive.");
        _interval = interval;
        return this;
    }

    internal FeedDefinition<T> Build()
    {
        if (_source is null)
            throw new InvalidOperationException($"Feed '{_name}' has no Source. Every feed needs one.");
        if (_key is null)
            throw new InvalidOperationException($"Feed '{_name}' has no Key. Every feed needs one.");

        return new FeedDefinition<T>(_name, _source, _key, _partition, _compare, _map, _interval);
    }
}
