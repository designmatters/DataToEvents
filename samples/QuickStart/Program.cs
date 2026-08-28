// The 30-second demo: a fake product catalog mutates in the background, DataToEvents polls it
// every two seconds and prints the raw Change<T> objects it detects. No mapping, no database —
// the default Map delivers Added/Changed/Removed as-is, and snapshots live in memory.
//
//   dotnet run --project samples/QuickStart

using DataToEvents;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

var catalog = new MutatingCatalog();

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);

builder.Services.AddDataToEvents(d2e =>
{
    d2e.UseInMemory();

    d2e.AddFeed<Product>("catalog", feed => feed
        .Source(_ => Task.FromResult(catalog.Current()))
        .Key(p => p.Sku)
        .PullEvery(TimeSpan.FromSeconds(2)));

    d2e.DeliverVia((events, _) =>
    {
        foreach (var change in events.Cast<Change<Product>>())
        {
            Console.WriteLine(change switch
            {
                Added<Product> a => $"  + {a.Key}  {a.Item.Name}  €{a.Item.Price}",
                Changed<Product> c => $"  ~ {c.Key}  {c.Item.Name}  €{c.Item.Price}",
                Removed<Product> r => $"  - {r.Key}",
                _ => change.ToString()
            });
        }
        return Task.CompletedTask;
    });
});

Console.WriteLine("Watching the catalog; changes appear as they are detected. Ctrl+C to stop.");
await builder.Build().RunAsync();

internal sealed record Product(string Sku, string Name, decimal Price);

/// <summary>Randomly adds, reprices and delists products so there is something to detect.</summary>
internal sealed class MutatingCatalog
{
    private readonly Random _random = new();
    private readonly List<Product> _products =
    [
        new("SKU-001", "Espresso beans 1kg", 14.50m),
        new("SKU-002", "Moka pot", 29.95m),
        new("SKU-003", "Hand grinder", 42.00m)
    ];
    private int _nextSku = 4;

    public IReadOnlyCollection<Product> Current()
    {
        lock (_products)
        {
            switch (_random.Next(4))
            {
                case 0:
                    _products.Add(new Product($"SKU-{_nextSku++:000}", $"New product {_nextSku}", _random.Next(5, 90)));
                    break;
                case 1 when _products.Count > 1:
                    var reprice = _products[_random.Next(_products.Count)];
                    _products[_products.IndexOf(reprice)] = reprice with { Price = _random.Next(5, 90) };
                    break;
                case 2 when _products.Count > 2:
                    _products.RemoveAt(_random.Next(_products.Count));
                    break;
            }

            return _products.ToArray();
        }
    }
}
