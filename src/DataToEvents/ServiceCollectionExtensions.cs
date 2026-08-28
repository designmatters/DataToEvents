using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace DataToEvents;

public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers the feeds, their delivery, and the background service that pulls them on
    /// schedule. A storage provider must also be chosen — <c>UsePostgres</c> from
    /// DataToEvents.Postgres, or <c>UseInMemory</c> for tests.
    /// </summary>
    public static IServiceCollection AddDataToEvents(
        this IServiceCollection services, Action<DataToEventsBuilder> configure)
    {
        var builder = new DataToEventsBuilder(services);
        configure(builder);

        services.AddSingleton(builder.BuildRuntime());
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, DataToEventsHostedService>());

        return services;
    }
}
