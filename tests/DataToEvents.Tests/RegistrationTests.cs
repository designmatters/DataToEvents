using DataToEvents.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace DataToEvents.Tests;

public class RegistrationTests
{
    [Fact]
    public void A_configured_pipeline_registers_the_hosted_service_and_store()
    {
        var services = new ServiceCollection();
        services.AddLogging();

        services.AddDataToEvents(d2e =>
        {
            d2e.UseInMemory();
            d2e.AddFeed<string>("letters", feed => feed
                .Source(_ => Task.FromResult<IReadOnlyCollection<string>>(["a"]))
                .Key(s => s));
            d2e.DeliverVia((_, _) => Task.CompletedTask);
        });

        using var provider = services.BuildServiceProvider();
        Assert.IsType<InMemorySnapshotStore>(provider.GetRequiredService<ISnapshotStore>());
        Assert.Single(provider.GetServices<IHostedService>());
    }

    [Fact]
    public void A_feed_without_a_source_is_rejected_at_startup()
    {
        var services = new ServiceCollection();

        var ex = Assert.Throws<InvalidOperationException>(() =>
            services.AddDataToEvents(d2e =>
                d2e.AddFeed<string>("letters", feed => feed.Key(s => s))));

        Assert.Contains("Source", ex.Message);
    }

    [Fact]
    public void A_pipeline_without_delivery_is_rejected_at_startup()
    {
        var services = new ServiceCollection();

        var ex = Assert.Throws<InvalidOperationException>(() =>
            services.AddDataToEvents(d2e =>
                d2e.AddFeed<string>("letters", feed => feed
                    .Source(_ => Task.FromResult<IReadOnlyCollection<string>>([]))
                    .Key(s => s))));

        Assert.Contains("DeliverVia", ex.Message);
    }

    [Fact]
    public void Two_feeds_with_the_same_name_are_rejected()
    {
        var services = new ServiceCollection();

        Assert.Throws<InvalidOperationException>(() =>
            services.AddDataToEvents(d2e =>
            {
                d2e.AddFeed<string>("letters", feed => feed
                    .Source(_ => Task.FromResult<IReadOnlyCollection<string>>([])).Key(s => s));
                d2e.AddFeed<string>("letters", feed => feed
                    .Source(_ => Task.FromResult<IReadOnlyCollection<string>>([])).Key(s => s));
            }));
    }
}
