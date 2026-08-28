// Area: a third-party REST API you can only poll.
//
// Polls JSONPlaceholder's /users endpoint and reports changes in it. The data there is static,
// so expect ten Added events on the first pull and silence afterwards — the point is the shape:
// an HttpClient GET is a complete Source, and a source that throws (no network, API down) fails
// that run cleanly and retries on the next interval.
//
//   dotnet run --project samples/RestApi        (needs internet)

using System.Net.Http.Json;
using DataToEvents;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

var http = new HttpClient { BaseAddress = new Uri("https://jsonplaceholder.typicode.com") };

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);

builder.Services.AddDataToEvents(d2e =>
{
    d2e.UseInMemory();

    d2e.AddFeed<ApiUser>("api-users", feed => feed
        .Source(async ct => await http.GetFromJsonAsync<List<ApiUser>>("/users", ct) ?? [])
        .Key(u => u.Id.ToString())
        .Compare(u => new { u.Name, u.Email, u.Phone })
        .PullEvery(TimeSpan.FromSeconds(30)));

    d2e.DeliverVia((events, _) =>
    {
        foreach (var change in events.Cast<Change<ApiUser>>())
        {
            Console.WriteLine(change switch
            {
                Added<ApiUser> a => $"  + user {a.Key}: {a.Item.Name} <{a.Item.Email}>",
                Changed<ApiUser> c => $"  ~ user {c.Key}: {c.Item.Name} <{c.Item.Email}>",
                Removed<ApiUser> r => $"  - user {r.Key}",
                _ => change.ToString()
            });
        }
        return Task.CompletedTask;
    });
});

Console.WriteLine("Polling jsonplaceholder.typicode.com/users every 30s. Ctrl+C to stop.");
await builder.Build().RunAsync();

internal sealed record ApiUser(int Id, string Name, string Email, string Phone);
