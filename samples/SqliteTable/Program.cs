// Area: a legacy database you may read but must not touch — no triggers, no CDC, no schema
// changes allowed. The feed's Source is a plain SELECT; another connection plays the legacy
// application mutating rows. SQLite stands in for the untouchable Oracle/DB2/SQL Server.
//
//   dotnet run --project samples/SqliteTable

using DataToEvents;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

var dbPath = Path.Combine(Path.GetTempPath(), "datatoevents-sqlite-sample.db");
File.Delete(dbPath);
var connectionString = $"Data Source={dbPath}";
LegacyApp.CreateAndSeed(connectionString);

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);

builder.Services.AddDataToEvents(d2e =>
{
    d2e.UseInMemory();

    d2e.AddFeed<CustomerRow>("legacy-customers", feed => feed
        .Source(ct => CustomerRow.SelectAll(connectionString, ct))
        .Key(c => c.CustomerNumber)
        .Compare(c => new { c.Name, c.CreditLimit })
        .PullEvery(TimeSpan.FromSeconds(3)));

    d2e.DeliverVia((events, _) =>
    {
        foreach (var change in events.Cast<Change<CustomerRow>>())
        {
            Console.WriteLine(change switch
            {
                Added<CustomerRow> a => $"  + {a.Key}  {a.Item.Name}  limit {a.Item.CreditLimit}",
                Changed<CustomerRow> c => $"  ~ {c.Key}  {c.Item.Name}  limit {c.Item.CreditLimit}",
                Removed<CustomerRow> r => $"  - {r.Key}",
                _ => change.ToString()
            });
        }
        return Task.CompletedTask;
    });
});

var host = builder.Build();
_ = LegacyApp.KeepMutating(connectionString,
    host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping);

Console.WriteLine($"Diffing SELECTs against {dbPath} while the 'legacy app' mutates rows. Ctrl+C to stop.");
await host.RunAsync();

internal sealed record CustomerRow(string CustomerNumber, string Name, int CreditLimit)
{
    public static async Task<IReadOnlyCollection<CustomerRow>> SelectAll(
        string connectionString, CancellationToken cancellationToken)
    {
        await using var connection = new SqliteConnection(connectionString);
        await connection.OpenAsync(cancellationToken);

        await using var command = connection.CreateCommand();
        command.CommandText = "select customer_number, name, credit_limit from customers";

        var rows = new List<CustomerRow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            rows.Add(new CustomerRow(reader.GetString(0), reader.GetString(1), reader.GetInt32(2)));
        return rows;
    }
}

internal static class LegacyApp
{
    public static void CreateAndSeed(string connectionString)
    {
        using var connection = new SqliteConnection(connectionString);
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText =
            """
            create table customers (
                customer_number text primary key,
                name text not null,
                credit_limit integer not null);
            insert into customers values
                ('C-100', 'Acme NV', 5000),
                ('C-200', 'Globex BV', 10000),
                ('C-300', 'Initech GmbH', 2500);
            """;
        command.ExecuteNonQuery();
    }

    public static async Task KeepMutating(string connectionString, CancellationToken cancellationToken)
    {
        var random = new Random();
        var next = 400;

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(4), cancellationToken);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            await using var connection = new SqliteConnection(connectionString);
            await connection.OpenAsync(cancellationToken);
            await using var command = connection.CreateCommand();
            command.CommandText = random.Next(3) switch
            {
                0 => $"insert into customers values ('C-{next += 100}', 'Customer {next}', 1000)",
                1 => "update customers set credit_limit = credit_limit + 500 " +
                     "where customer_number = (select customer_number from customers order by random() limit 1)",
                _ => "delete from customers where customer_number = " +
                     "(select customer_number from customers order by random() limit 1)"
            };
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
    }
}
