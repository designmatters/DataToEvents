// Area: file interchange — the partner who "integrates" by overwriting a CSV somewhere.
//
// A background task plays the partner: every few seconds it rewrites employees.csv in a temp
// folder with small mutations. The feed re-parses the file each pull; row-level changes come
// out as events. Edit the CSV yourself while it runs — your edit shows up as events too.
//
//   dotnet run --project samples/CsvDropFolder

using DataToEvents;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

var folder = Path.Combine(Path.GetTempPath(), "datatoevents-csv-sample");
Directory.CreateDirectory(folder);
var csv = Path.Combine(folder, "employees.csv");
var partner = new CsvWritingPartner(csv);
partner.WriteInitial();

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);

builder.Services.AddDataToEvents(d2e =>
{
    d2e.UseInMemory();

    d2e.AddFeed<EmployeeRow>("employees-csv", feed => feed
        .Source(_ => Task.FromResult(EmployeeRow.ParseFile(csv)))
        .Key(row => row.EmployeeId)
        .Compare(row => new { row.Name, row.Department })
        .PullEvery(TimeSpan.FromSeconds(3)));

    d2e.DeliverVia((events, _) =>
    {
        foreach (var change in events.Cast<Change<EmployeeRow>>())
        {
            Console.WriteLine(change switch
            {
                Added<EmployeeRow> a => $"  + {a.Key}  {a.Item.Name} ({a.Item.Department})",
                Changed<EmployeeRow> c => $"  ~ {c.Key}  {c.Item.Name} ({c.Item.Department})",
                Removed<EmployeeRow> r => $"  - {r.Key}",
                _ => change.ToString()
            });
        }
        return Task.CompletedTask;
    });
});

var host = builder.Build();
_ = partner.KeepMutating(host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping);

Console.WriteLine($"Watching {csv}");
Console.WriteLine("The 'partner' rewrites it every 5s; edit it yourself too. Ctrl+C to stop.");
await host.RunAsync();

internal sealed record EmployeeRow(string EmployeeId, string Name, string Department)
{
    public static IReadOnlyCollection<EmployeeRow> ParseFile(string path)
    {
        if (!File.Exists(path))
            return [];

        return File.ReadAllLines(path)
            .Skip(1)
            .Select(line => line.Split(','))
            .Where(cells => cells.Length >= 3)
            .Select(cells => new EmployeeRow(cells[0].Trim(), cells[1].Trim(), cells[2].Trim()))
            .ToArray();
    }
}

internal sealed class CsvWritingPartner(string path)
{
    private readonly Random _random = new();
    private readonly List<(string Id, string Name, string Department)> _rows =
    [
        ("E-001", "Ada Lovelace", "Engineering"),
        ("E-002", "Grace Hopper", "Engineering"),
        ("E-003", "Katherine Johnson", "Research")
    ];
    private int _next = 4;

    public void WriteInitial() => Write();

    public async Task KeepMutating(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(5), cancellationToken);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            switch (_random.Next(3))
            {
                case 0:
                    _rows.Add(($"E-{_next++:000}", $"New Colleague {_next}", "Operations"));
                    break;
                case 1 when _rows.Count > 1:
                    var i = _random.Next(_rows.Count);
                    _rows[i] = _rows[i] with { Department = _rows[i].Department == "Research" ? "Engineering" : "Research" };
                    break;
                case 2 when _rows.Count > 2:
                    _rows.RemoveAt(_random.Next(_rows.Count));
                    break;
            }

            Write();
        }
    }

    private void Write() =>
        File.WriteAllLines(path,
            new[] { "employee_id,name,department" }
                .Concat(_rows.Select(r => $"{r.Id},{r.Name},{r.Department}")));
}
