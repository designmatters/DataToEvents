// Area: delivery — DeliverVia is any transport, not just a message bus. Here it POSTs each
// batch as JSON to a webhook. Receiver and sender run in this one process so the sample is
// self-contained; point the URL at a real endpoint and the receiver half disappears.
//
// Delivery failures are the interesting part: kill the receiver route (comment it out) and the
// partition's events replay on every pull until delivery succeeds — nothing is lost.
//
//   dotnet run --project samples/WebhookDelivery

using System.Text.Json;
using DataToEvents;
using Microsoft.Extensions.Logging;

const string listenUrl = "http://localhost:5599";

var team = new MutatingTeam();

var builder = WebApplication.CreateBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.WebHost.UseUrls(listenUrl);

var webhookClient = new HttpClient { BaseAddress = new Uri(listenUrl) };

builder.Services.AddDataToEvents(d2e =>
{
    d2e.UseInMemory();

    d2e.AddFeed<Member>("team", feed => feed
        .Source(_ => Task.FromResult(team.Current()))
        .Key(m => m.Handle)
        .PullEvery(TimeSpan.FromSeconds(3)));

    d2e.DeliverVia(async (events, ct) =>
    {
        var payload = events.Cast<Change<Member>>().Select(change => new
        {
            kind = change.GetType().Name.Split('`')[0].ToLowerInvariant(),
            key = change.Key,
            member = change switch
            {
                Added<Member> a => a.Item,
                Changed<Member> c => c.Item,
                _ => null
            }
        });

        var response = await webhookClient.PostAsJsonAsync("/hooks/team-changes", payload, ct);
        response.EnsureSuccessStatusCode();
    });
});

var app = builder.Build();

app.MapPost("/hooks/team-changes", async (HttpRequest request) =>
{
    using var body = await JsonDocument.ParseAsync(request.Body);
    foreach (var entry in body.RootElement.EnumerateArray())
        Console.WriteLine($"  webhook received: {entry.GetRawText()}");
    return Results.Ok();
});

Console.WriteLine($"Webhook receiver on {listenUrl}/hooks/team-changes; changes POST to it as JSON. Ctrl+C to stop.");
await app.RunAsync();

internal sealed record Member(string Handle, string Role);

internal sealed class MutatingTeam
{
    private readonly Random _random = new();
    private readonly List<Member> _members =
    [
        new("ada", "engineer"),
        new("grace", "engineer"),
        new("edsger", "reviewer")
    ];
    private int _next = 1;

    public IReadOnlyCollection<Member> Current()
    {
        lock (_members)
        {
            switch (_random.Next(4))
            {
                case 0:
                    _members.Add(new Member($"guest-{_next++}", "contractor"));
                    break;
                case 1 when _members.Count > 1:
                    var i = _random.Next(_members.Count);
                    _members[i] = _members[i] with { Role = _members[i].Role == "engineer" ? "reviewer" : "engineer" };
                    break;
                case 2 when _members.Count > 2:
                    _members.RemoveAt(_random.Next(_members.Count));
                    break;
            }

            return _members.ToArray();
        }
    }
}
