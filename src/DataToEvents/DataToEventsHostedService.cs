using DataToEvents.Storage;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace DataToEvents;

/// <summary>
/// Runs every feed on its own loop: once at startup, then every interval. A run that overruns
/// its interval simply delays the next one — the loop never overlaps itself, so
/// per-feed concurrency control comes for free.
/// </summary>
internal sealed class DataToEventsHostedService(
    DataToEventsRuntime runtime,
    ISnapshotStore store,
    ILogger<DataToEventsHostedService> logger) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.WhenAll(runtime.Feeds.Select(feed => RunFeedLoop(feed, stoppingToken)));

    private async Task RunFeedLoop(FeedDefinition feed, CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(feed.Interval);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = await feed.RunOnce(store, runtime.Delivery, logger, stoppingToken);
                logger.LogInformation(
                    "Feed {Feed}: {Events} events over {Partitions} partitions ({Failed} failed).",
                    feed.Name, result.EventsDelivered, result.Partitions, result.FailedPartitions);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Feed {Feed}: run failed; retrying on the next interval.", feed.Name);
            }

            try
            {
                if (!await timer.WaitForNextTickAsync(stoppingToken))
                    return;
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }
}
