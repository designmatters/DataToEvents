using DataToEvents.Storage;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DataToEvents.Tests;

public class FeedRunnerTests
{
    private sealed record Person(string Org, string Oid, string Name, string? Email = null, int Noise = 0);

    private readonly InMemorySnapshotStore _store = new();
    private readonly List<object> _delivered = [];

    private Task Deliver(IReadOnlyList<object> events, CancellationToken _)
    {
        _delivered.AddRange(events);
        return Task.CompletedTask;
    }

    private static FeedDefinition<Person> Feed(
        Func<CancellationToken, Task<IReadOnlyCollection<Person>>> source,
        Func<Change<Person>, object?>? map = null)
    {
        var builder = new FeedBuilder<Person>("people")
            .Source(source)
            .Key(p => p.Oid)
            .Partition(p => p.Org)
            .Compare(p => new { p.Name, p.Email });
        if (map is not null)
            builder.Map(map);
        return builder.Build();
    }

    private Task<FeedRunResult> Run(FeedDefinition<Person> feed) =>
        feed.RunOnce(_store, Deliver, NullLogger.Instance, CancellationToken.None);

    private static Func<CancellationToken, Task<IReadOnlyCollection<Person>>> Returning(params Person[] people) =>
        _ => Task.FromResult<IReadOnlyCollection<Person>>(people);

    [Fact]
    public async Task First_run_reports_everything_as_added()
    {
        var result = await Run(Feed(Returning(
            new Person("acme", "oid-1", "Ada"),
            new Person("acme", "oid-2", "Grace"))));

        Assert.Equal(2, result.EventsDelivered);
        Assert.All(_delivered, e => Assert.IsType<Added<Person>>(e));
    }

    [Fact]
    public async Task An_unchanged_run_delivers_nothing()
    {
        await Run(Feed(Returning(new Person("acme", "oid-1", "Ada"))));
        _delivered.Clear();

        var result = await Run(Feed(Returning(new Person("acme", "oid-1", "Ada"))));

        Assert.Empty(_delivered);
        Assert.Equal(0, result.EventsDelivered);
    }

    [Fact]
    public async Task A_change_inside_the_compared_projection_is_reported()
    {
        await Run(Feed(Returning(new Person("acme", "oid-1", "Ada"))));
        _delivered.Clear();

        await Run(Feed(Returning(new Person("acme", "oid-1", "Ada Lovelace"))));

        var changed = Assert.IsType<Changed<Person>>(Assert.Single(_delivered));
        Assert.Equal("Ada Lovelace", changed.Item.Name);
    }

    [Fact]
    public async Task A_change_outside_the_compared_projection_is_ignored()
    {
        await Run(Feed(Returning(new Person("acme", "oid-1", "Ada", Noise: 1))));
        _delivered.Clear();

        await Run(Feed(Returning(new Person("acme", "oid-1", "Ada", Noise: 2))));

        Assert.Empty(_delivered);
    }

    [Fact]
    public async Task A_missing_key_is_reported_removed_and_forgotten()
    {
        await Run(Feed(Returning(new Person("acme", "oid-1", "Ada"))));
        _delivered.Clear();

        await Run(Feed(Returning()));

        var removed = Assert.IsType<Removed<Person>>(Assert.Single(_delivered));
        Assert.Equal("oid-1", removed.Key);
        Assert.Equal("acme", removed.Partition);

        _delivered.Clear();
        await Run(Feed(Returning(new Person("acme", "oid-1", "Ada"))));
        Assert.IsType<Added<Person>>(Assert.Single(_delivered));
    }

    [Fact]
    public async Task Map_returning_null_suppresses_the_event_but_still_advances_the_snapshot()
    {
        object? IgnoreRemovals(Change<Person> change) => change is Removed<Person> ? null : change;

        await Run(Feed(Returning(new Person("acme", "oid-1", "Ada")), IgnoreRemovals));
        _delivered.Clear();

        await Run(Feed(Returning(), IgnoreRemovals));
        Assert.Empty(_delivered);

        await Run(Feed(Returning(), IgnoreRemovals));
        Assert.Empty(_delivered);
    }

    [Fact]
    public async Task A_failing_partition_does_not_stop_the_others_and_replays_next_run()
    {
        Task FailAcme(IReadOnlyList<object> events, CancellationToken ct)
        {
            if (events.Cast<Change<Person>>().Any(c => c.Partition == "acme"))
                throw new InvalidOperationException("bus down");
            return Deliver(events, ct);
        }

        var feed = Feed(Returning(
            new Person("acme", "oid-1", "Ada"),
            new Person("globex", "oid-2", "Grace")));

        var result = await feed.RunOnce(_store, FailAcme, NullLogger.Instance, CancellationToken.None);

        Assert.Equal(1, result.FailedPartitions);
        var delivered = Assert.IsType<Added<Person>>(Assert.Single(_delivered));
        Assert.Equal("globex", delivered.Partition);

        _delivered.Clear();
        await Run(feed);
        var replayed = Assert.IsType<Added<Person>>(Assert.Single(_delivered));
        Assert.Equal("acme", replayed.Partition);
    }

    [Fact]
    public async Task A_partition_absent_from_the_pull_still_reports_its_removals()
    {
        await Run(Feed(Returning(
            new Person("acme", "oid-1", "Ada"),
            new Person("globex", "oid-2", "Grace"))));
        _delivered.Clear();

        await Run(Feed(Returning(new Person("globex", "oid-2", "Grace"))));

        var removed = Assert.IsType<Removed<Person>>(Assert.Single(_delivered));
        Assert.Equal("acme", removed.Partition);
    }

    [Fact]
    public async Task Duplicate_keys_in_one_pull_collapse_to_the_last_item()
    {
        await Run(Feed(Returning(
            new Person("acme", "oid-1", "First"),
            new Person("acme", "oid-1", "Second"))));

        var added = Assert.IsType<Added<Person>>(Assert.Single(_delivered));
        Assert.Equal("Second", added.Item.Name);
    }

    [Fact]
    public async Task Delivery_runs_before_the_snapshot_is_applied()
    {
        var applied = false;
        var deliveredBeforeApply = false;

        var store = new ObservableStore(_store, onApply: () => applied = true);
        Task Delivery(IReadOnlyList<object> events, CancellationToken _)
        {
            deliveredBeforeApply = !applied;
            return Task.CompletedTask;
        }

        await Feed(Returning(new Person("acme", "oid-1", "Ada")))
            .RunOnce(store, Delivery, NullLogger.Instance, CancellationToken.None);

        Assert.True(applied);
        Assert.True(deliveredBeforeApply);
    }

    private sealed class ObservableStore(ISnapshotStore inner, Action onApply) : ISnapshotStore
    {
        public Task<IReadOnlyCollection<string>> GetPartitions(string feed, CancellationToken ct) =>
            inner.GetPartitions(feed, ct);

        public Task<IReadOnlyDictionary<string, string>> GetHashes(string feed, string partition, CancellationToken ct) =>
            inner.GetHashes(feed, partition, ct);

        public Task Apply(string feed, string partition, IReadOnlyCollection<KeyHash> upserts,
            IReadOnlyCollection<string> removals, CancellationToken ct)
        {
            onApply();
            return inner.Apply(feed, partition, upserts, removals, ct);
        }
    }
}
