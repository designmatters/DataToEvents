// Area: co-hosting — one worker, several unrelated syncs. Three feeds with their own item
// types, sources and cadences run side by side on independent loops; a slow or failing feed
// never delays the others. One DeliverVia receives everything, which is where a real host
// would fan out to its bus.
//
//   dotnet run --project samples/MultiFeed

using DataToEvents;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

var suppliers = new Rotating(["Koffie Noord", "Bean Brothers", "Roast & Co", "De Branderij"]);
var couriers = new Rotating(["PostNL", "DHL", "GLS", "DPD", "UPS"]);
var rates = new DriftingRates();

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);

builder.Services.AddDataToEvents(d2e =>
{
    d2e.UseInMemory();

    d2e.AddFeed<Supplier>("suppliers", feed => feed
        .Source(_ => Task.FromResult<IReadOnlyCollection<Supplier>>(
            suppliers.Current().Select(name => new Supplier(name)).ToArray()))
        .Key(s => s.Name)
        .PullEvery(TimeSpan.FromSeconds(4)));

    d2e.AddFeed<Courier>("couriers", feed => feed
        .Source(_ => Task.FromResult<IReadOnlyCollection<Courier>>(
            couriers.Current().Select(name => new Courier(name)).ToArray()))
        .Key(c => c.Name)
        .PullEvery(TimeSpan.FromSeconds(7)));

    d2e.AddFeed<FxRate>("fx-rates", feed => feed
        .Source(_ => Task.FromResult(rates.Current()))
        .Key(rate => rate.Pair)
        .Compare(rate => rate.Rate)
        .PullEvery(TimeSpan.FromSeconds(2)));

    d2e.DeliverVia((events, _) =>
    {
        foreach (var e in events)
        {
            Console.WriteLine(e switch
            {
                Added<Supplier> a => $"  [suppliers] + {a.Key}",
                Removed<Supplier> r => $"  [suppliers] - {r.Key}",
                Added<Courier> a => $"  [couriers]  + {a.Key}",
                Removed<Courier> r => $"  [couriers]  - {r.Key}",
                Added<FxRate> a => $"  [fx]        + {a.Key} = {a.Item.Rate:F4}",
                Changed<FxRate> c => $"  [fx]        ~ {c.Key} = {c.Item.Rate:F4}",
                _ => $"  {e}"
            });
        }
        return Task.CompletedTask;
    });
});

Console.WriteLine("Three feeds on their own cadences (4s / 7s / 2s), one delivery. Ctrl+C to stop.");
await builder.Build().RunAsync();

internal sealed record Supplier(string Name);

internal sealed record Courier(string Name);

internal sealed record FxRate(string Pair, decimal Rate);

/// <summary>A membership list whose entries rotate in and out.</summary>
internal sealed class Rotating(IReadOnlyList<string> universe)
{
    private readonly Random _random = new();
    private readonly HashSet<string> _active = [.. universe.Take(2)];

    public IReadOnlyCollection<string> Current()
    {
        lock (_active)
        {
            var candidate = universe[_random.Next(universe.Count)];
            if (!_active.Add(candidate) && _active.Count > 1 && _random.Next(2) == 0)
                _active.Remove(candidate);
            return _active.ToArray();
        }
    }
}

internal sealed class DriftingRates
{
    private readonly Random _random = new();
    private decimal _eurUsd = 1.0850m;
    private decimal _eurGbp = 0.8420m;

    public IReadOnlyCollection<FxRate> Current()
    {
        _eurUsd += (decimal)(_random.NextDouble() - 0.5) * 0.01m;
        if (_random.Next(3) == 0)
            _eurGbp += (decimal)(_random.NextDouble() - 0.5) * 0.005m;

        return [new FxRate("EUR/USD", _eurUsd), new FxRate("EUR/GBP", _eurGbp)];
    }
}
