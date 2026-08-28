// Area: monitoring/alerting — most changes are noise, and Map is the filter. Only listings
// whose price sits under the threshold become DealAlert events; every other add, reprice and
// delisting returns null from Map and is silently absorbed (the snapshot still advances, so
// nothing is re-reported later).
//
// A change event carries the current item, not the previous one — an alert like "dropped 20%"
// needs the consumer to remember the old price (or a future PreviousItem feature). Absolute
// rules like this threshold need nothing extra.
//
//   dotnet run --project samples/PriceAlerts

using DataToEvents;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

const decimal alertBelow = 30m;

var market = new MutatingMarket();

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);

builder.Services.AddDataToEvents(d2e =>
{
    d2e.UseInMemory();

    d2e.AddFeed<Listing>("market", feed => feed
        .Source(_ => Task.FromResult(market.Current()))
        .Key(l => l.ListingId)
        .Compare(l => l.Price)
        .Map(change => change switch
        {
            Added<Listing> a when a.Item.Price < alertBelow => new DealAlert(a.Key, a.Item.Title, a.Item.Price),
            Changed<Listing> c when c.Item.Price < alertBelow => new DealAlert(c.Key, c.Item.Title, c.Item.Price),
            _ => null
        })
        .PullEvery(TimeSpan.FromSeconds(2)));

    d2e.DeliverVia((events, _) =>
    {
        foreach (var alert in events.Cast<DealAlert>())
            Console.WriteLine($"  DEAL: {alert.Title} at €{alert.Price} (listing {alert.ListingId})");
        return Task.CompletedTask;
    });
});

Console.WriteLine($"Alerting on listings under €{alertBelow}; everything else stays silent. Ctrl+C to stop.");
await builder.Build().RunAsync();

internal sealed record Listing(string ListingId, string Title, decimal Price);

internal sealed record DealAlert(string ListingId, string Title, decimal Price);

internal sealed class MutatingMarket
{
    private readonly Random _random = new();
    private readonly List<Listing> _listings =
    [
        new("L-1", "Vintage moka pot", 55m),
        new("L-2", "Hand grinder", 70m),
        new("L-3", "Ceramic dripper", 45m)
    ];
    private int _next = 4;

    public IReadOnlyCollection<Listing> Current()
    {
        lock (_listings)
        {
            switch (_random.Next(3))
            {
                case 0 when _listings.Count > 0:
                    var i = _random.Next(_listings.Count);
                    _listings[i] = _listings[i] with { Price = Math.Max(5m, _listings[i].Price - _random.Next(5, 25)) };
                    break;
                case 1:
                    _listings.Add(new Listing($"L-{_next++}", $"New listing {_next}", _random.Next(20, 90)));
                    break;
                case 2 when _listings.Count > 2:
                    _listings.RemoveAt(_random.Next(_listings.Count));
                    break;
            }

            return _listings.ToArray();
        }
    }
}
