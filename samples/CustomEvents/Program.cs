// The full API surface on a realistic shape: a multi-tenant user directory (think: the HR
// system you can only poll) turned into domain events your own consumers understand.
//
//   Partition  — one diff scope per organisation; a failing org never blocks the others
//   Compare    — only DisplayName and Email count as "changed"; LastLogin churn is ignored
//   Map        — Added/Changed/Removed become UserJoined/UserChanged/UserLeft; Map decides
//                the contract your consumers see, and returning null drops an event kind
//
//   dotnet run --project samples/CustomEvents

using DataToEvents;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

var directory = new FakeDirectory();

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);

builder.Services.AddDataToEvents(d2e =>
{
    d2e.UseInMemory();

    d2e.AddFeed<DirectoryUser>("directory-users", feed => feed
        .Source(_ => Task.FromResult(directory.Pull()))
        .Partition(u => u.Organisation)
        .Key(u => u.Id)
        .Compare(u => new { u.DisplayName, u.Email })
        .Map(change => change switch
        {
            Added<DirectoryUser> a => new UserJoined(a.Partition, a.Key, a.Item.DisplayName, a.Item.Email),
            Changed<DirectoryUser> c => new UserChanged(c.Partition, c.Key, c.Item.DisplayName, c.Item.Email),
            Removed<DirectoryUser> r => new UserLeft(r.Partition, r.Key),
            _ => null
        })
        .PullEvery(TimeSpan.FromSeconds(3)));

    // In a real host this is one line to your bus: (events, ct) => bus.Publish(events, ct)
    d2e.DeliverVia((events, _) =>
    {
        foreach (var e in events)
            Console.WriteLine($"  {e}");
        return Task.CompletedTask;
    });
});

Console.WriteLine("Publishing directory changes as domain events. Ctrl+C to stop.");
await builder.Build().RunAsync();

internal sealed record DirectoryUser(
    string Organisation, string Id, string DisplayName, string Email, DateTimeOffset LastLogin);

internal sealed record UserJoined(string Organisation, string UserId, string DisplayName, string Email);

internal sealed record UserChanged(string Organisation, string UserId, string DisplayName, string Email);

internal sealed record UserLeft(string Organisation, string UserId);

/// <summary>
/// Two organisations' users, with LastLogin churning on every pull — which never produces an
/// event, because Compare excludes it — and a real change every few pulls.
/// </summary>
internal sealed class FakeDirectory
{
    private readonly Random _random = new();
    private int _pulls;
    private readonly List<DirectoryUser> _users =
    [
        new("acme", "u-1", "Ada Lovelace", "ada@acme.test", DateTimeOffset.UtcNow),
        new("acme", "u-2", "Grace Hopper", "grace@acme.test", DateTimeOffset.UtcNow),
        new("globex", "u-3", "Edsger Dijkstra", "edsger@globex.test", DateTimeOffset.UtcNow)
    ];

    public IReadOnlyCollection<DirectoryUser> Pull()
    {
        lock (_users)
        {
            for (var i = 0; i < _users.Count; i++)
                _users[i] = _users[i] with { LastLogin = DateTimeOffset.UtcNow };

            if (++_pulls % 3 == 0)
            {
                switch (_random.Next(3))
                {
                    case 0:
                        var org = _random.Next(2) == 0 ? "acme" : "globex";
                        var id = $"u-{Guid.NewGuid().ToString("N")[..6]}";
                        _users.Add(new DirectoryUser(org, id, $"New Hire {id}", $"{id}@{org}.test", DateTimeOffset.UtcNow));
                        break;
                    case 1:
                        var renamed = _users[_random.Next(_users.Count)];
                        _users[_users.IndexOf(renamed)] = renamed with { DisplayName = renamed.DisplayName + "*" };
                        break;
                    case 2 when _users.Count > 2:
                        _users.RemoveAt(_random.Next(_users.Count));
                        break;
                }
            }

            return _users.ToArray();
        }
    }
}
