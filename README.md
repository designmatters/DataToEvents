# DataToEvents

[![CI](https://github.com/designmatters/DataToEvents/actions/workflows/ci.yml/badge.svg)](https://github.com/designmatters/DataToEvents/actions/workflows/ci.yml)

**Turn any data you can poll into a stream of change events.**

Point it at a source you can only read — a partner's REST API, a directory service, a legacy
database view, a folder on disk — and it tells everyone else what changed: this appeared, this
changed, this went away. Snapshot, diff, publish. It plugs into a .NET host the way Hangfire
does: a few lines in `Program.cs`, its own storage schema, no infrastructure of yours to manage.

```csharp
builder.Services.AddDataToEvents(d2e =>
{
    d2e.UsePostgres(connectionString);                  // owns schema "data_to_events"

    d2e.AddFeed<CrmUser>("crm-users", feed => feed
        .Source(ct => crm.GetUsers(ct))                 // pull the full current data set
        .Partition(u => u.OrganisationId)               // independent diff scopes
        .Key(u => u.UserId)                             // identity within a partition
        .Compare(u => new { u.Name, u.Email })          // what counts as "changed"
        .Map(change => change switch                    // your contract, not ours
        {
            Added<CrmUser> a   => new UserJoined(a.Item),
            Changed<CrmUser> c => new UserChanged(c.Item),
            Removed<CrmUser> r => new UserLeft(r.Partition, r.Key),
            _ => null
        })
        .PullEvery(TimeSpan.FromMinutes(15)));

    d2e.DeliverVia((events, ct) => bus.Publish(events, ct));   // any bus, queue, or webhook
});
```

`Source` and `Key` are required. Everything else defaults sensibly: one partition, the whole
item as the compared projection, the raw `Change<T>` as the event, a 15-minute pull.

## Why not just write this yourself?

The happy path is an afternoon. These are not:

- **Removals.** Detecting that something *disappeared* requires remembering what was there —
  and remembering it in a way that survives restarts, deploys, and scale-out.
- **Replay semantics.** Events are delivered before the snapshot advances, so a crash between
  the two replays the same events instead of losing them. At-least-once, never at-most-once.
- **Partial failure.** One tenant's failing delivery must not stop the other tenants, and must
  replay only that tenant's events on the next run. Partitions diff, deliver, and fail
  independently.
- **Noise control.** `Compare` defines what "changed" means; a churning `LastLogin` field
  outside the projection never wakes your consumers.
- **Cheap diffing.** Snapshots store one content hash per key, not payloads. Diffing a million
  rows is a dictionary walk, and the store never learns your data.

## Semantics, precisely

- Events describe **membership of the pulled set**: `Added` (first seen, or seen again after a
  removal), `Changed` (compared projection differs), `Removed` (key absent from the pull —
  which is why `Source` must return the *complete* current set, per partition).
- Delivery is **at-least-once, in detection order, per partition**. Consumers must treat
  events as idempotent upserts/deletes keyed on (partition, key), never as counters.
- `Map` returning `null` suppresses the event; the snapshot still advances. Emitting only
  additions is one lambda.
- A `Removed` carries no payload — snapshots keep hashes, not data. If your removal event
  needs more than identity, the consumer keeps its own copy (it usually already does).
- Changing a feed's `Compare` shape re-reports every item as changed exactly once. That is the
  honest reading: the definition of "changed" changed.

## Storage providers

| Provider | Package | Notes |
|---|---|---|
| PostgreSQL | `DataToEvents.Postgres` | Creates and owns its schema (default `data_to_events`); one row per (feed, partition, key); transactional apply |
| In-memory | built-in (`UseInMemory`) | Tests and experiments; restarts replay everything as `Added` |

A provider implements one interface — `ISnapshotStore`, four members. SQL Server, MySQL,
SQLite, and blob-backed stores are the intended contribution surface.

## Samples

One per area the library is meant for — every sample is self-contained and runnable with
`dotnet run --project samples/<Name>` (only PostgresDurable needs a database, only RestApi
needs internet).

| Sample | Area | Shows |
|---|---|---|
| [`QuickStart`](samples/QuickStart) | First contact | Minimal setup: mutating catalog → raw `Change<T>` on the console |
| [`CustomEvents`](samples/CustomEvents) | Domain events | The full surface: partitions per tenant, `Compare` ignoring churn, `Map` to your contract |
| [`PostgresDurable`](samples/PostgresDurable) | Durable snapshots | Watch a folder with Postgres storage; restart the app, only real changes replay |
| [`RestApi`](samples/RestApi) | Third-party APIs | An HttpClient GET as a complete `Source`; failed pulls retry next interval |
| [`CsvDropFolder`](samples/CsvDropFolder) | File interchange | The partner who overwrites a CSV; row-level changes come out as events |
| [`SqliteTable`](samples/SqliteTable) | Legacy databases | A plain SELECT against a database you must not touch — no triggers, no CDC |
| [`WebhookDelivery`](samples/WebhookDelivery) | Delivery | `DeliverVia` POSTing JSON to a webhook; failed deliveries replay untouched |
| [`PriceAlerts`](samples/PriceAlerts) | Monitoring | `Map` as a filter: only threshold breaches become events, the rest is absorbed |
| [`MultiFeed`](samples/MultiFeed) | Co-hosting | Three feeds, three cadences, one worker, one delivery |
| [`WebDashboard`](samples/WebDashboard) | Web embedding | Feeds inside an ASP.NET app: `/changes` to watch, `POST /inventory` to cause |

## Roadmap (deliberately not in v0)

- **Transactional outbox delivery** — diff + snapshot + pending events committed atomically in
  the provider's schema, with a background dispatcher; upgrades at-least-once to
  effectively-once toward the sink.
- **Cron schedules and manual triggers** alongside fixed intervals; scale-out leases so
  multiple instances don't double-pull a feed.
- **Incremental sources** (`Source` returning deltas with tombstones) for data sets too large
  to pull whole.
- **OpenTelemetry** meters: changes detected, events delivered, run duration, partition failures.
- More storage providers and delivery adapters (MassTransit, NServiceBus, Wolverine, Kafka,
  webhooks).

## Status

Early. The engine, semantics and Postgres provider are real and tested; the API may still move.
Not on NuGet yet.

## License

[MIT](LICENSE)
