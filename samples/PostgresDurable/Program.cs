// Durable snapshots: this sample watches a directory on disk and stores its snapshots in
// PostgreSQL, in a schema the library creates itself. That makes change detection survive
// restarts — stop the app, add/rename/delete some files, start it again, and only the actual
// differences are reported. With the in-memory store every restart would replay everything
// as Added; this is the difference a real storage provider makes.
//
//   DATATOEVENTS_PG="Host=localhost;Port=5432;Username=postgres;Password=postgres;Database=postgres" \
//     dotnet run --project samples/PostgresDurable [directory-to-watch]
//
// Defaults: connection string above, watching the sample's own directory.

using DataToEvents;
using DataToEvents.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

var watched = args.Length > 0 ? Path.GetFullPath(args[0]) : AppContext.BaseDirectory;
var connectionString = Environment.GetEnvironmentVariable("DATATOEVENTS_PG")
    ?? "Host=localhost;Port=5432;Username=postgres;Password=postgres;Database=postgres";

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);

builder.Services.AddDataToEvents(d2e =>
{
    d2e.UsePostgres(connectionString, schema: "data_to_events_sample");

    d2e.AddFeed<FileInfo>("files", feed => feed
        .Source(_ => Task.FromResult<IReadOnlyCollection<FileInfo>>(
            new DirectoryInfo(watched).GetFiles()))
        .Key(f => f.Name)
        .Compare(f => new { f.Length, Modified = f.LastWriteTimeUtc })
        .PullEvery(TimeSpan.FromSeconds(3)));

    d2e.DeliverVia((events, _) =>
    {
        foreach (var change in events.Cast<Change<FileInfo>>())
        {
            Console.WriteLine(change switch
            {
                Added<FileInfo> a => $"  + {a.Key} ({a.Item.Length} bytes)",
                Changed<FileInfo> c => $"  ~ {c.Key} ({c.Item.Length} bytes)",
                Removed<FileInfo> r => $"  - {r.Key}",
                _ => change.ToString()
            });
        }
        return Task.CompletedTask;
    });
});

Console.WriteLine($"Watching {watched}");
Console.WriteLine("Snapshots persist in Postgres (schema data_to_events_sample) — restart and only real changes replay.");
await builder.Build().RunAsync();
