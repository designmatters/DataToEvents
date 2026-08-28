// Area: embedding in a web application — the feeds run inside an ASP.NET host next to your
// endpoints, Hangfire-style, and the app can both observe and cause changes:
//
//   GET  /changes                     the most recent detected changes, newest first
//   GET  /inventory                   the source data as it currently is
//   POST /inventory/{sku}?stock=42    mutate the source; the change shows up in /changes
//                                     within two seconds
//
//   dotnet run --project samples/WebDashboard    (then browse http://localhost:5600/changes)

using System.Collections.Concurrent;
using DataToEvents;
using Microsoft.Extensions.Logging;

var inventory = new Inventory();
var log = new ChangeLog();

var builder = WebApplication.CreateBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.WebHost.UseUrls("http://localhost:5600");

builder.Services.AddDataToEvents(d2e =>
{
    d2e.UseInMemory();

    d2e.AddFeed<StockLevel>("inventory", feed => feed
        .Source(_ => Task.FromResult(inventory.Current()))
        .Key(s => s.Sku)
        .Compare(s => s.Stock)
        .PullEvery(TimeSpan.FromSeconds(2)));

    d2e.DeliverVia((events, _) =>
    {
        foreach (var change in events.Cast<Change<StockLevel>>())
            log.Record(change);
        return Task.CompletedTask;
    });
});

var app = builder.Build();

app.MapGet("/", () => Results.Redirect("/changes"));

app.MapGet("/changes", () => log.Latest());

app.MapGet("/inventory", () => inventory.Current());

app.MapPost("/inventory/{sku}", (string sku, int? stock) =>
{
    inventory.Set(sku, stock ?? 0);
    return Results.Accepted($"/changes", $"'{sku}' set to {stock ?? 0}; the change appears in /changes within 2s.");
});

Console.WriteLine("http://localhost:5600/changes — mutate with: curl -X POST 'http://localhost:5600/inventory/SKU-9?stock=7'");
await app.RunAsync();

internal sealed record StockLevel(string Sku, int Stock);

internal sealed record LoggedChange(DateTimeOffset At, string Kind, string Sku, int? Stock);

internal sealed class ChangeLog
{
    private readonly ConcurrentQueue<LoggedChange> _entries = new();

    public void Record(Change<StockLevel> change)
    {
        _entries.Enqueue(new LoggedChange(
            DateTimeOffset.UtcNow,
            change switch { Added<StockLevel> => "added", Changed<StockLevel> => "changed", _ => "removed" },
            change.Key,
            change switch { Added<StockLevel> a => a.Item.Stock, Changed<StockLevel> c => c.Item.Stock, _ => null }));

        while (_entries.Count > 100 && _entries.TryDequeue(out _))
        {
        }
    }

    public IReadOnlyList<LoggedChange> Latest() => _entries.Reverse().ToArray();
}

internal sealed class Inventory
{
    private readonly ConcurrentDictionary<string, int> _stock = new()
    {
        ["SKU-1"] = 12,
        ["SKU-2"] = 3,
        ["SKU-3"] = 40
    };

    public IReadOnlyCollection<StockLevel> Current() =>
        _stock.Select(pair => new StockLevel(pair.Key, pair.Value)).ToArray();

    public void Set(string sku, int stock)
    {
        if (stock <= 0)
            _stock.TryRemove(sku, out _);
        else
            _stock[sku] = stock;
    }
}
