using DataToEvents.Storage;
using Microsoft.Extensions.DependencyInjection;

namespace DataToEvents;

public sealed class DataToEventsBuilder
{
    private readonly List<FeedDefinition> _feeds = [];
    private ChangeDelivery? _delivery;

    internal DataToEventsBuilder(IServiceCollection services) => Services = services;

    /// <summary>The host's service collection, for storage providers to register into.</summary>
    public IServiceCollection Services { get; }

    public DataToEventsBuilder AddFeed<T>(string name, Action<FeedBuilder<T>> configure)
    {
        if (string.IsNullOrWhiteSpace(name))
            throw new ArgumentException("A feed needs a non-empty name; it keys the snapshots.", nameof(name));
        if (_feeds.Any(feed => feed.Name == name))
            throw new InvalidOperationException($"A feed named '{name}' is already registered.");

        var builder = new FeedBuilder<T>(name);
        configure(builder);
        _feeds.Add(builder.Build());
        return this;
    }

    /// <summary>
    /// Where every feed's events go — a message bus publish, a webhook, a queue write. Called
    /// once per partition per run with that partition's events in detection order; throwing
    /// fails the partition, keeps its snapshot untouched, and the same events come back next run.
    /// </summary>
    public DataToEventsBuilder DeliverVia(ChangeDelivery delivery)
    {
        _delivery = delivery;
        return this;
    }

    /// <summary>Keeps snapshots in process memory. Tests and experiments only.</summary>
    public DataToEventsBuilder UseInMemory()
    {
        Services.AddSingleton<ISnapshotStore, InMemorySnapshotStore>();
        return this;
    }

    internal DataToEventsRuntime BuildRuntime()
    {
        if (_feeds.Count == 0)
            throw new InvalidOperationException("No feeds are registered. Add at least one with AddFeed.");
        if (_delivery is null)
            throw new InvalidOperationException("No delivery is configured. Point DeliverVia at your bus, queue or webhook.");

        return new DataToEventsRuntime(_feeds, _delivery);
    }
}

internal sealed record DataToEventsRuntime(IReadOnlyList<FeedDefinition> Feeds, ChangeDelivery Delivery);
