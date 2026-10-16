# Orleans Phase 1: Learning Material (Lessons 1.1-1.6)

**Goal of Phase 1:** replace the "stateless API + shared DB" reflex with the virtual-actor mental model, and get FleetPulse running as a multi-silo cluster with tests.

Baseline: Orleans 10.x on .NET 10 (8 and 9 also work). Orleans and Aspire APIs move quickly, so cross-check the wiring snippets (especially Aspire) against the current docs for your exact package versions.

Each lesson has the same shape: mental model, code, what the runtime does, production pitfalls, a lab, and a challenge. Do the lab and challenge before moving on, then tick the matching boxes in your roadmap file.

Solution layout (from the roadmap):

```
FleetPulse.Abstractions   grain interfaces + [GenerateSerializer] contracts (references Microsoft.Orleans.Sdk)
FleetPulse.Grains         grain implementations
FleetPulse.Silo           silo host (used from Lesson 1.5)
FleetPulse.Api            ASP.NET Core API
FleetPulse.AppHost        Aspire orchestration (Lesson 1.5)
FleetPulse.Tests          TestCluster tests (Lesson 1.6)
```

---

## Lesson 1.1: From stateless services to virtual actors

### The architecture you already know

One request in your current stack:

```
HTTP -> any API instance -> load entity (DB or Redis) -> validate -> mutate -> save -> respond
```

Any instance can serve any request, so **the database is where concurrency gets resolved**. That costs you:

- A DB round trip (or two) on every request, even for entities touched 100 times per second.
- Hot rows: many writers on one row means lock waits or `DbUpdateConcurrencyException` retry storms.
- Cache-aside in Redis means invalidation, stale reads, and distributed locks (`SET NX` + TTL) when the logic is multi-step.
- Per-entity ordering needs a broker with partitioning, or sticky routing you build yourself.

### The shift

An Orleans **grain** is one entity: identity + state + behavior, living in memory on exactly one server (silo) at a time. The runtime routes every call for that identity to that one place and runs the calls **one at a time**. You stop coordinating through the database and let the entity coordinate itself.

"Virtual" works like virtual memory. The grain always exists logically (you can call any identity at any time). The runtime pages it into memory (an *activation*) when a message arrives and evicts it when idle.

### Your stack vs Orleans

| In Web API + EF Core + Redis | In Orleans |
|---|---|
| Endpoint / controller | Still your API. It becomes the Orleans *client* and calls grains |
| Application service + repository per request | A grain method. State is already in memory |
| Row lock / `RowVersion` retry loop | Turn-based execution: one request at a time per grain |
| Redis cache-aside | The activation's memory *is* the cache |
| Redis distributed lock | Not needed inside a grain |
| Cache invalidation across instances | No stale copies: one activation per identity |
| Sticky routing / sharding by key | Grain directory + placement, automatic |
| Per-entity background jobs (Hangfire/Quartz) | Timers and reminders (Phase 4) |
| Partitioned queue for per-entity ordering | The grain's mailbox |

### Under the hood

Three properties define the model:

1. **Identity is permanent.** A `GrainId` (grain type + key) is always addressable. You never "create" or "delete" a grain. You just call it.
2. **At most one activation per identity** in steady state. During failures (partition, a silo wrongly declared dead) two activations can briefly coexist, which is why durable state is protected with ETags (Lesson 2.3). Orleans 9+ also offers a strongly consistent grain directory to tighten this (covered later).
3. **An activation is a cache, not the source of truth.** It can vanish at any time (idle collection, silo crash, deploy). Anything that must survive goes through persistence (Phase 2).

Request path (preview of Lesson 1.2):

```
client -> gateway silo -> directory lookup (GrainId -> silo) -> target silo
       -> activation mailbox -> your method runs (one turn at a time) -> response
```

### Code: build the baseline first

You need to feel the problem before you appreciate the fix. Build this plain ASP.NET Core + EF Core + PostgreSQL service.

```csharp
// Baseline/Program.cs
using Microsoft.EntityFrameworkCore;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddDbContext<FleetDb>(o =>
    o.UseNpgsql(builder.Configuration.GetConnectionString("fleet")));

var app = builder.Build();

// Seed a row up front so the lab measures lost updates, not insert races.
using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<FleetDb>();
    await db.Database.EnsureCreatedAsync();
    if (!await db.Vehicles.AnyAsync(v => v.Id == "v1"))
    {
        db.Vehicles.Add(new Vehicle { Id = "v1" });
        await db.SaveChangesAsync();
    }
}

// Naive read -> modify -> write
app.MapPost("/vehicles/{id}/trips", async (string id, FleetDb db, CancellationToken ct) =>
{
    var vehicle = await db.Vehicles.FindAsync([id], ct);
    if (vehicle is null) return Results.NotFound();

    vehicle.TripCount++;
    await db.SaveChangesAsync(ct);
    return Results.Ok(vehicle.TripCount);
});

app.MapGet("/vehicles/{id}/trips", async (string id, FleetDb db, CancellationToken ct) =>
{
    var vehicle = await db.Vehicles.AsNoTracking().FirstOrDefaultAsync(v => v.Id == id, ct);
    return vehicle is null ? Results.NotFound() : Results.Ok(vehicle.TripCount);
});

app.Run();

public sealed class Vehicle
{
    public string Id { get; set; } = default!;
    public int TripCount { get; set; }
}

public sealed class FleetDb(DbContextOptions<FleetDb> options) : DbContext(options)
{
    public DbSet<Vehicle> Vehicles => Set<Vehicle>();
}
```

A small load runner (separate console project):

```csharp
using var http = new HttpClient { BaseAddress = new Uri("http://localhost:5000") };

const int total = 1000;
var parallelism = int.Parse(args.FirstOrDefault() ?? "50");

await Parallel.ForEachAsync(
    Enumerable.Range(0, total),
    new ParallelOptions { MaxDegreeOfParallelism = parallelism },
    async (_, ct) =>
    {
        using var response = await http.PostAsync("/vehicles/v1/trips", content: null, ct);
        response.EnsureSuccessStatusCode();
    });

var actual = await http.GetStringAsync("/vehicles/v1/trips");
Console.WriteLine($"expected {total}, actual {actual}, lost {total - int.Parse(actual)}");
```

Run it at parallelism 1, 10, 50, 200. At 1 you get exactly 1000. Above that you lose updates, because two requests read the same `TripCount` and both write `n + 1`.

### The classic fixes, and where they run out

```csharp
// Fix A: atomic SQL. Correct for a pure counter.
await db.Vehicles
    .Where(v => v.Id == id)
    .ExecuteUpdateAsync(s => s.SetProperty(v => v.TripCount, v => v.TripCount + 1), ct);

// Fix B: optimistic concurrency. Add a concurrency token (xmin / rowversion), then:
for (var attempt = 0; attempt < 5; attempt++)
{
    try
    {
        var vehicle = await db.Vehicles.FindAsync([id], ct);
        vehicle!.TripCount++;
        await db.SaveChangesAsync(ct);
        break;
    }
    catch (DbUpdateConcurrencyException)
    {
        db.ChangeTracker.Clear();   // reload and retry
    }
}
```

Fix A is great for a counter. Real entities have rules:

> A vehicle can start a trip only if it is `Idle` and battery > 20%. Starting sets status to `OnTrip`, increments the counter, and must emit an event.

With a database you either hold a row lock across all of that (contention), or retry optimistically (retry storms under load), or add a distributed lock (complexity). A grain just states the rule:

```csharp
// Preview only (real grain in Lesson 1.2). No lock, no retry.
public Task<bool> TryStartTripAsync()
{
    if (_status != VehicleStatus.Idle || _batteryPercent < 20)
        return Task.FromResult(false);

    _status = VehicleStatus.OnTrip;
    _tripCount++;
    return Task.FromResult(true);
}
```

It is correct because only one request executes inside this activation at a time. The cost: that state is in memory, so persistence is now your design problem (Phase 2).

### When Orleans fits

| Good fit | Poor fit |
|---|---|
| Many entities (thousands to millions) with independent state | Reports and analytics across all entities |
| Frequent per-entity updates needing ordering/atomicity | Plain stateless CRUD |
| Stateful workflows and state machines (orders, sessions) | Ad-hoc queries by arbitrary predicates |
| Real-time sessions: game rooms, IoT device shadows, chat rooms, carts | One global singleton everything depends on |

### Production pitfalls

- **Service in a grain costume.** A stateless grain that hits the DB on every call pays an extra network hop and gains nothing. If there is no state worth holding in memory, use a plain service (or `[StatelessWorker]` later).
- **The god grain.** One grain that owns "everything" serializes all traffic through a single thread. Model per entity.
- **Grains as a query engine.** You cannot ask "all vehicles with battery < 20%". That needs a read model (Lesson 2.4).
- **Treating memory as durable.** The activation can disappear at any time.

### Lab

- [ ] Build the baseline service and the load runner
- [ ] Record lost updates at parallelism 1 / 10 / 50 / 200
- [ ] Implement Fix A and Fix B; record latency and (for B) retry counts
- [ ] Keep these numbers. You beat them in Lesson 3.1

### Challenge

1. Classify each as grain-shaped, read-model-shaped, or plain-service-shaped, with one sentence of reasoning: shopping cart per user; monthly revenue report; chat room; global top-100 leaderboard; device shadow for 2M IoT devices; user profile CRUD.
2. At 200 concurrent writers on one row, why can Fix B (optimistic retry) have *worse* throughput than Fix A? What happens to wasted work?

Paste your answers when ready and I'll review them.

---

## Lesson 1.2: Cluster anatomy and your first grain

### Mental model

| Concept | What it is | Closest thing you know |
|---|---|---|
| **Silo** | A host process that runs grain activations | An app server instance that also owns state |
| **Cluster** | Silos that know each other via a membership store | A service-discovery group with voting |
| **Client** | A process that calls grains but hosts none | Your API calling a service |
| **Grain interface** | The typed contract: methods + key type | Application-layer interface |
| **Grain class** | The implementation, one instance per activation | Handler + entity state together |
| **`IGrainFactory`** | Hands out grain references | A repository/DI resolver |
| **Grain reference** | A lightweight proxy; no I/O, no activation | A typed HTTP client that is also location-transparent |

Interface rules: it extends one of the `IGrainWith*Key` interfaces; every method returns `Task`, `Task<T>`, `ValueTask`, or `ValueTask<T>`; all parameters and return types must be serializable.

### Code

**Contracts** (`FleetPulse.Abstractions`, reference `Microsoft.Orleans.Sdk`):

```csharp
using Orleans;

namespace FleetPulse.Abstractions;

// Immutable by design. Why that matters is Lesson 3.5.
[GenerateSerializer, Immutable]
public sealed record VehicleLocation(
    [property: Id(0)] double Latitude,
    [property: Id(1)] double Longitude,
    [property: Id(2)] DateTimeOffset Timestamp);

public interface IVehicleGrain : IGrainWithStringKey
{
    Task ReportLocationAsync(VehicleLocation location);
    Task<VehicleLocation?> GetLastLocationAsync();
}
```

**Implementation** (`FleetPulse.Grains`):

```csharp
using FleetPulse.Abstractions;
using Microsoft.Extensions.Logging;
using Orleans;

namespace FleetPulse.Grains;

public sealed class VehicleGrain(ILogger<VehicleGrain> logger) : Grain, IVehicleGrain
{
    private VehicleLocation? _last;

    public Task ReportLocationAsync(VehicleLocation location)
    {
        // Telemetry arrives out of order. Safe to compare and assign
        // without locks: only one request runs here at a time.
        if (_last is not null && location.Timestamp < _last.Timestamp)
        {
            logger.LogDebug("Ignoring stale location for {VehicleId}", this.GetPrimaryKeyString());
            return Task.CompletedTask;
        }

        _last = location;
        return Task.CompletedTask;
    }

    public Task<VehicleLocation?> GetLastLocationAsync() => Task.FromResult(_last);
}
```

**Co-hosted host** (`FleetPulse.Api`: references Grains and `Microsoft.Orleans.Server`):

```csharp
using FleetPulse.Abstractions;

var builder = WebApplication.CreateBuilder(args);

builder.UseOrleans(silo =>
{
    silo.UseLocalhostClustering();   // dev only: ports 11111 / 30000, ClusterId "dev"
});

var app = builder.Build();

app.MapPost("/vehicles/{id}/location",
    async (string id, VehicleLocation location, IGrainFactory grains) =>
    {
        await grains.GetGrain<IVehicleGrain>(id).ReportLocationAsync(location);
        return Results.Accepted();
    });

app.MapGet("/vehicles/{id}/location",
    async (string id, IGrainFactory grains) =>
    {
        var location = await grains.GetGrain<IVehicleGrain>(id).GetLastLocationAsync();
        return location is null ? Results.NotFound() : Results.Ok(location);
    });

app.Run();
```

(On older Orleans versions the equivalent is `builder.Host.UseOrleans(...)`.)

Try it:

```bash
curl -X POST localhost:5000/vehicles/t1-v1/location \
  -H 'Content-Type: application/json' \
  -d '{"latitude":23.78,"longitude":90.41,"timestamp":"2026-10-16T10:00:00Z"}'
curl localhost:5000/vehicles/t1-v1/location
```

Note the GET for an id you never wrote to: it does not fail with "not found in storage". The grain exists logically and simply has empty state. Keep that in mind for Lesson 1.3.

### Under the hood

What actually happens on `grains.GetGrain<IVehicleGrain>("t1-v1").ReportLocationAsync(loc)`:

```
GetGrain(...)           local proxy object only. No network, no activation.
.ReportLocationAsync()  1. arguments are copied/serialized
                        2. directory lookup: where is GrainId vehicle/t1-v1 ?
                        3. not found -> placement picks a silo (random by default)
                        4. that silo creates the activation: DI constructs VehicleGrain,
                           OnActivateAsync runs, then the message is queued
                        5. the message runs as one "turn" on the activation's scheduler
                        6. response flows back to the caller
```

Consequences worth internalizing:

- Calls to a grain **in the same silo** skip the network but still go through the message pipeline and **copy arguments**. The caller and callee never share mutable objects.
- The first call to a cold grain pays activation cost (Lesson 1.4).
- `Grain` vs `IGrainBase`: `Grain` is a convenience base class that implements `IGrainBase` and adds helpers (`GrainFactory`, key accessors, timers). `IGrainBase` exists so a grain can derive from another base class. Use `Grain` unless you have a reason.

### Production pitfalls

- **Blocking in a grain.** `.Result`, `.Wait()`, `Thread.Sleep`, or sync-over-async stalls the activation's turn queue and can deadlock it. Everything is `await`.
- **Escaping the scheduler.** `Task.Run(() => _last = ...)` touches grain state off the activation's scheduler and voids the single-writer guarantee (Lesson 3.1).
- **Scoped services in a long-lived grain.** The activation owns its DI scope, so an injected `DbContext` lives as long as the activation, not per request. Inject `IDbContextFactory<T>` and create contexts per operation.
- **Mutable static state.** It is per process, lost on restart, and not shared across silos.
- **Custom exceptions across grain boundaries** need `[GenerateSerializer]` or callers will not get your exception type.
- **`new VehicleGrain()`.** Never. Grains are created by the runtime only.
- **Leaking internal mutable state through return values.** The copy protects you, but it costs CPU for big objects. Return purpose-built DTOs.

### Lab

- [ ] Create the three projects (Abstractions, Grains, Api) and run the co-hosted app
- [ ] Post locations for three vehicles and read them back
- [ ] Post an out-of-order timestamp and confirm it is ignored
- [ ] Confirm that reading an unknown vehicle returns 404 *because your grain says so*, not because Orleans does

### Challenge

1. Add `GetStatusAsync()` to `IVehicleGrain` returning a `VehicleStatus` record that includes the silo address. Hint: inject `ILocalSiloDetails` into the grain and read `SiloAddress`.
2. Architectural question: `GetGrain<IVehicleGrain>("x")` does no I/O. Where is the first place a network hop or an activation can happen, and what does that imply for exceptions you must handle at call sites?

---

## Lesson 1.3: Grain identity and key design

### Mental model

In Orleans the key is not just a primary key. It is also the **routing key** (which silo owns this entity), the **serialization key** (what gets single-threaded), and the **placement input**. Choosing it badly is hard to undo, because renaming an identity means a new grain plus a data migration.

A `GrainId` is the pair *grain type* + *key*. The grain type name is derived by convention from the class name. Pin it explicitly with `[GrainType("vehicle")]` on the grain class so a class rename never changes identity (this matters again in Lesson 5.4).

### Key types

| Interface | `GetGrain<T>(...)` | Inside the grain | Use when |
|---|---|---|---|
| `IGrainWithStringKey` | `string` | `this.GetPrimaryKeyString()` | External or composite ids. **Default choice** |
| `IGrainWithGuidKey` | `Guid` | `this.GetPrimaryKey()` | Ids your server generates (orders, sessions) |
| `IGrainWithIntegerKey` | `long` | `this.GetPrimaryKeyLong()` | You already have numeric ids |
| `IGrainWithGuidCompoundKey` | `Guid`, `string` ext | `this.GetPrimaryKey(out var ext)` | An id plus a sub-scope |
| `IGrainWithIntegerCompoundKey` | `long`, `string` ext | `this.GetPrimaryKeyLong(out var ext)` | Same, numeric |

Compound keys are limited to one `Guid`/`long` plus one string. A string key with a documented format is more flexible, which is why it is the usual default.

### Code: one place that builds keys

Never scatter `$"{tenant}/{vehicle}"` across the codebase. Centralize it in `FleetPulse.Abstractions`:

```csharp
namespace FleetPulse.Abstractions;

public readonly record struct VehicleKey
{
    public string TenantId { get; }
    public string VehicleId { get; }

    public VehicleKey(string tenantId, string vehicleId)
    {
        TenantId = Segment(tenantId, nameof(tenantId));
        VehicleId = Segment(vehicleId, nameof(vehicleId));
    }

    public override string ToString() => $"{TenantId}/{VehicleId}";

    public static string RequireTenant(string tenantId) => Segment(tenantId, nameof(tenantId));

    public static VehicleKey Parse(string key)
    {
        var slash = key.IndexOf('/');
        if (slash <= 0 || slash == key.Length - 1)
            throw new FormatException($"Invalid vehicle key '{key}'. Expected 'tenant/vehicle'.");

        return new VehicleKey(key[..slash], key[(slash + 1)..]);
    }

    // Short, delimiter-free, validated. Keys travel in every message, log line and DB row.
    private static string Segment(string value, string name)
    {
        if (string.IsNullOrWhiteSpace(value) || value.Length > 64 || value.Contains('/'))
            throw new ArgumentException("Must be 1-64 characters and must not contain '/'.", name);
        return value;
    }
}

public static class GrainFactoryExtensions
{
    public static IVehicleGrain GetVehicle(this IGrainFactory grains, VehicleKey key)
        => grains.GetGrain<IVehicleGrain>(key.ToString());

    public static IFleetGrain GetFleet(this IGrainFactory grains, string tenantId)
        => grains.GetGrain<IFleetGrain>(VehicleKey.RequireTenant(tenantId));
}
```

A per-tenant grain that tracks which vehicles exist:

```csharp
public interface IFleetGrain : IGrainWithStringKey          // key = tenantId
{
    Task<bool> RegisterVehicleAsync(string vehicleId);       // true if newly registered
    Task<int> GetVehicleCountAsync();
}

[GrainType("fleet")]
public sealed class FleetGrain : Grain, IFleetGrain
{
    private readonly HashSet<string> _vehicles = new(StringComparer.Ordinal);

    public Task<bool> RegisterVehicleAsync(string vehicleId)
    {
        // Validates both segments; throws ArgumentException on bad input.
        _ = new VehicleKey(this.GetPrimaryKeyString(), vehicleId);
        return Task.FromResult(_vehicles.Add(vehicleId));
    }

    public Task<int> GetVehicleCountAsync() => Task.FromResult(_vehicles.Count);
}
```

Update `VehicleGrain` to parse its own key and pin its type name:

```csharp
[GrainType("vehicle")]
public sealed class VehicleGrain(ILogger<VehicleGrain> logger) : Grain, IVehicleGrain
{
    private VehicleKey _key;
    private VehicleLocation? _last;

    public override Task OnActivateAsync(CancellationToken cancellationToken)
    {
        _key = VehicleKey.Parse(this.GetPrimaryKeyString());   // fail fast on malformed keys
        return Task.CompletedTask;
    }
    // ...
}
```

The API builds keys from route values and rejects bad input at the edge:

```csharp
app.MapPost("/tenants/{tenantId}/vehicles/{vehicleId}/location",
    async (string tenantId, string vehicleId, VehicleLocation location, IGrainFactory grains) =>
    {
        VehicleKey key;
        try { key = new VehicleKey(tenantId, vehicleId); }
        catch (ArgumentException ex) { return Results.BadRequest(ex.Message); }

        await grains.GetFleet(tenantId).RegisterVehicleAsync(vehicleId);
        await grains.GetVehicle(key).ReportLocationAsync(location);
        return Results.Accepted();
    });
```

Compound key example (for when the sub-scope is naturally separate):

```csharp
public interface IZoneGrain : IGrainWithIntegerCompoundKey { /* ... */ }

var zone = grains.GetGrain<IZoneGrain>(7, "cell-42");          // regionId 7, cell "cell-42"

// inside the grain:
var regionId = this.GetPrimaryKeyLong(out var cell);
```

### Under the hood

- Creating a grain reference never checks existence. `GetGrain` always succeeds, and the first call activates whatever identity you named.
- Random placement spreads *different* keys across silos, but the **same** key always routes to the same activation while the cluster is stable.
- Keys are sent with every message and stored in directory entries, logs, traces, metrics and persistence rows. Short and stable beats clever.

### Design rules

1. One grain per real entity. The key is that entity's natural identity.
2. Prefer string keys with a documented, validated format for anything composite.
3. Server-generated ids: `Guid`. On .NET 9+, `Guid.CreateVersion7()` is time-ordered, which also helps your PostgreSQL read-model indexes.
4. Keys are immutable. A rename is a new grain plus a migration.
5. No PII in keys (emails, phone numbers). They end up in logs and traces.
6. Authorize *before* building the key. If a caller can choose the tenant segment, they can reach another tenant's grain.
7. A key like `0` or `"default"` that everything shares is a smell: that grain becomes a single-threaded bottleneck (we fix this in 3.4).

### Production pitfalls

- **The silent new grain.** A typo in a key does not error. It conjures a brand-new empty grain. Validate key formats at the edge, and for entities that must pre-exist, check existence (read model or registry) before calling.
- **Key schemes that leak across tenants** because a delimiter is allowed inside ids (`a/b` + `c` vs `a` + `b/c`). Validate segments.
- **Keys that change meaning.** Reusing a key for a different entity after deletion resurrects old state once persistence is on.
- **`IFleetGrain` as a query engine.** A set of ids inside one grain is fine for thousands of entries. It is not fine for millions (memory, serialization size, hot-grain throughput).

### Lab

- [ ] Add `VehicleKey`, `IFleetGrain`/`FleetGrain`, and the extension methods
- [ ] Switch the API to the `/tenants/{tenantId}/vehicles/{vehicleId}/...` routes with 400 on invalid segments
- [ ] Post to a malformed key directly via `IGrainFactory` (for example `"t1-v1"`, from Lesson 1.2) and observe where the exception surfaces
- [ ] Design three key schemes for `IVehicleGrain`: **(A)** global VIN string, **(B)** `tenant/vehicle` string, **(C)** `IGrainWithGuidCompoundKey` with the Guid as vehicle id and the tenant as extension

### Challenge

1. Fill in this table for schemes A, B, C and pick one with a short justification:

   | Criterion | A | B | C |
   |---|---|---|---|
   | Tenant isolation / authorization | | | |
   | Collision risk | | | |
   | Readability in logs | | | |
   | Parseability | | | |
   | Cost of changing it later | | | |

2. Architectural question: tenant "acme" grows to 20 million vehicles. In the design above, what breaks first and why? What would replace it? (Hint: re-read the last pitfall.)

---

## Lesson 1.4: Activation lifecycle

### Mental model

An **activation** is the in-memory instance of a grain. The grain (identity) lives forever. Activations come and go. This is the single most important distinction in Phase 1:

```
(no activation)
      │  first message arrives
      ▼
 Activating ── OnActivateAsync completes ──► Valid (processes requests, one turn at a time)
                                               │  idle > CollectionAge
                                               │  DeactivateOnIdle()
                                               │  silo shutdown / rebalancing
                                               ▼
                                         Deactivating ── OnDeactivateAsync ──► (gone)

Crash path: silo dies -> no callbacks run -> activation silently vanishes
            -> next message re-creates it on a surviving silo.
```

Your closest analogy is an `IMemoryCache` entry with sliding expiration plus a loader, with one big difference: it is guaranteed to be a single instance cluster-wide.

### Code

Instrument the grain (and keep the lab-only `ForgetAsync`):

```csharp
public interface IVehicleGrain : IGrainWithStringKey
{
    Task ReportLocationAsync(VehicleLocation location);
    Task<VehicleLocation?> GetLastLocationAsync();
    Task ForgetAsync();   // lab only: remove before shipping
}

[GrainType("vehicle")]
public sealed class VehicleGrain(ILogger<VehicleGrain> logger) : Grain, IVehicleGrain
{
    private VehicleKey _key;
    private VehicleLocation? _last;

    public override async Task OnActivateAsync(CancellationToken cancellationToken)
    {
        _key = VehicleKey.Parse(this.GetPrimaryKeyString());
        logger.LogInformation("Activating {VehicleKey} ({GrainId})", _key, GrainContext.GrainId);

        // Lab only: simulate an expensive load to watch queued requests wait.
        await Task.Delay(TimeSpan.FromMilliseconds(500), cancellationToken);
    }

    public override Task OnDeactivateAsync(DeactivationReason reason, CancellationToken cancellationToken)
    {
        logger.LogInformation("Deactivating {VehicleKey}: {Reason}", _key, reason.ReasonCode);
        return Task.CompletedTask;
    }

    public Task ForgetAsync()
    {
        this.DeactivateOnIdle();   // deactivates after this turn completes
        return Task.CompletedTask;
    }

    // ReportLocationAsync / GetLastLocationAsync as before
}
```

Shorten the idle window so you can watch collection happen:

```csharp
builder.UseOrleans(silo =>
{
    silo.UseLocalhostClustering();
    silo.Configure<GrainCollectionOptions>(o =>
    {
        o.CollectionAge = TimeSpan.FromSeconds(30);     // lab value; the default is 2 hours
        o.CollectionQuantum = TimeSpan.FromSeconds(5);  // how often the idle scan runs
    });
});
```

Per-class override (production): `[CollectionAgeLimit(Minutes = 5)]` on the grain class. Add a lab endpoint:

```csharp
app.MapPost("/tenants/{t}/vehicles/{v}/forget",
    async (string t, string v, IGrainFactory grains) =>
    {
        await grains.GetVehicle(new VehicleKey(t, v)).ForgetAsync();
        return Results.NoContent();
    });
```

### Under the hood

- **Activation order.** A message to a cold grain triggers placement, creation (DI constructs the class), then `OnActivateAsync`. Requests that arrive meanwhile are queued, and none run until activation completes. Orleans never runs a grain method concurrently with its activate/deactivate callbacks.
- **If `OnActivateAsync` throws,** the activation fails, the caller gets the exception, and the next call tries activating again.
- **"Idle"** means no running or queued requests for `CollectionAge`. Grain timers do not count as activity unless you opt in (Lesson 4.1).
- **`DeactivateOnIdle()`** does not kill the grain mid-call. It schedules deactivation once the current turn finishes. The next message creates a fresh activation.
- **`DelayDeactivation(TimeSpan)`** keeps a busy-ish grain around longer. Pinning forever (`TimeSpan.MaxValue`) is a memory leak by design.
- **`OnDeactivateAsync` has a time limit** and does not run at all on a crash or `kill -9`.
- **Cold-start cost** = placement + directory registration + DI construction + `OnActivateAsync` + (from Phase 2) a storage read.
- **Memory** = number of live activations x per-activation footprint. Only *active* grains cost RAM, which is why millions of dormant identities are fine.

### Production pitfalls

- **Heavy work in `OnActivateAsync`** delays every queued request for that grain. If it calls another grain that calls back, you deadlock (Lesson 3.2). Keep it small; lazy-load on first use if you can.
- **Using `OnDeactivateAsync` as your save point.** It is not guaranteed to run. Persist on change, or on a timer (Phase 2).
- **Treating the 2-hour default as a promise.** It is a default, not a warranty. Caches in grain fields can vanish anytime.
- **Reading deactivation as deletion.** The grain still exists. The next call reactivates it with empty (or persisted) state.
- **Pinning everything alive** with a huge `DelayDeactivation`, then wondering why silos run out of memory.
- **Logging every activation at `Information`** at scale floods your log pipeline. Prefer `Debug` plus metrics (Phase 6).

### Lab

- [ ] Add the lifecycle logging, the `ForgetAsync` endpoint and the 30s collection age
- [ ] Post a location, wait about 40 seconds, then GET it. Confirm it returns 404 and find the deactivation log line with its reason
- [ ] Post a location, call `/forget`, GET again. Compare with the previous result
- [ ] Fire 5 concurrent GETs at a cold grain and measure each response time. They should all be roughly 500ms because they queued behind activation

### Challenge

1. Predict, then verify:
   - post location, call forget, GET location returns **?**
   - same, but you `kill -9` the silo process instead of calling forget returns **?**
   - same, but state were persisted to PostgreSQL (Phase 2) returns **?**
2. Architectural question: a grain holds a 200 MB lookup table loaded in `OnActivateAsync`. Collection age is 2 hours and 500 distinct grains are touched per hour. What does memory look like on one silo, and what would you change? (Think: is the table really per-grain state?)

---

## Lesson 1.5: Hosting topologies and .NET Aspire

### Mental model

The same grain code can run in two shapes:

```
A) Co-hosted                         B) Split silo / client

 ┌───────────────────────┐            ┌─────────┐   ┌─────────┐
 │ API process           │            │  Silo   │◄─►│  Silo   │   grains live here
 │  HTTP + grains (silo) │            └────▲────┘   └────▲────┘
 └───────────▲───────────┘                 │ gateway (30000)
     ▲  ▲  ▲ │ silo-to-silo (11111)   ┌─────┴─────────────┴─────┐
   (replicas form the cluster)        │ API process(es)         │  Orleans *client*,
                                      │ HTTP only, no grains    │  hosts no grains
                                      └─────────────────────────┘
```

| | Co-hosted | Split |
|---|---|---|
| Simplicity | Best. One deployable | Two deployables, two scaling units |
| Latency | Calls to local activations skip the network | Extra client -> gateway silo -> target silo hop |
| Scaling | HTTP load and grain load scale together | Scale each independently |
| Failure blast radius | An API restart churns its grains | Restarting the API does not touch grains |
| Deploy cadence | Everything ships together | Roll silos on their own schedule (Lesson 5.4) |
| Resource contention | HTTP handling competes with grain CPU/memory | Isolated |

Rule of thumb: start co-hosted, split when the HTTP tier and the grain tier clearly need different scaling or deploy rhythms.

**How a client finds the cluster.** A client does not join membership. It reads the membership store to discover silo gateways (default port 30000) and connects to them. Silos talk to each other on the silo port (11111). That is why Docker networking in Lesson 6.2 needs *two* kinds of ports reachable.

### Code: Aspire AppHost (split topology)

Aspire's Orleans integration models the cluster as a resource and injects the config (cluster/service ids, provider settings, per-replica ports) into every project that references it. This first version uses Redis for clustering and grain storage. Postgres arrives in Phase 2, and production membership choices come in Lesson 6.1.

```csharp
// FleetPulse.AppHost/Program.cs
var builder = DistributedApplication.CreateBuilder(args);

var postgres = builder.AddPostgres("postgres").WithDataVolume();
var fleetDb = postgres.AddDatabase("fleetdb");              // unused until Phase 2

var redis = builder.AddRedis("orleans-redis");

var orleans = builder.AddOrleans("fleet")
    .WithClustering(redis)
    .WithGrainStorage("Default", redis);

builder.AddProject<Projects.FleetPulse_Silo>("silo")
    .WithReference(orleans)
    .WaitFor(redis)
    .WithReplicas(2);

builder.AddProject<Projects.FleetPulse_Api>("api")
    .WithReference(orleans.AsClient())
    .WaitFor(redis)
    .WithExternalHttpEndpoints();

builder.Build().Run();
```

**Silo project** (no HTTP, references Grains):

```csharp
// FleetPulse.Silo/Program.cs
var builder = Host.CreateApplicationBuilder(args);

builder.AddServiceDefaults();                  // OpenTelemetry, health checks (from the Aspire template)
builder.AddKeyedRedisClient("orleans-redis");  // key must equal the Redis resource name in the AppHost
builder.UseOrleans();                          // clustering/storage config arrives from the AppHost

await builder.Build().RunAsync();
```

**API project** (now a client; remove `UseOrleans` and the Grains reference, keep Abstractions):

```csharp
// FleetPulse.Api/Program.cs
var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();
builder.AddKeyedRedisClient("orleans-redis");
builder.UseOrleansClient();

var app = builder.Build();

app.MapGet("/tenants/{t}/vehicles/{v}/status",
    async (string t, string v, IGrainFactory grains) =>
        Results.Ok(await grains.GetVehicle(new VehicleKey(t, v)).GetStatusAsync()));

app.Run();
```

Add the packages the current Aspire/Orleans docs list for Redis clustering and persistence (the Orleans Redis provider packages plus the Aspire Redis client integration) to the silo and API projects.

**Make the grain report where it runs** (this is also Lesson 1.2's challenge):

```csharp
// Abstractions
[GenerateSerializer, Immutable]
public sealed record VehicleStatus(
    [property: Id(0)] string VehicleKey,
    [property: Id(1)] string SiloAddress,
    [property: Id(2)] DateTimeOffset ActivatedAt);

// IVehicleGrain: add
Task<VehicleStatus> GetStatusAsync();

// VehicleGrain
public sealed class VehicleGrain(ILogger<VehicleGrain> logger, ILocalSiloDetails silo)
    : Grain, IVehicleGrain
{
    private DateTimeOffset _activatedAt;
    // set _activatedAt = DateTimeOffset.UtcNow in OnActivateAsync

    public Task<VehicleStatus> GetStatusAsync() =>
        Task.FromResult(new VehicleStatus(_key.ToString(), silo.SiloAddress.ToString(), _activatedAt));
}
```

Prove traffic reaches both silos (use the API port from the Aspire dashboard):

```bash
for i in $(seq 1 50); do
  curl -s localhost:$API_PORT/tenants/t1/vehicles/v$i/status | jq -r .siloAddress
done | sort | uniq -c
```

You should see two addresses, roughly evenly split, because default placement is random. Run it twice: each vehicle should report the same silo both times (same key, same activation).

### Co-hosted variant under Aspire

Same grain code. Replace the two projects with one:

```csharp
// AppHost
builder.AddProject<Projects.FleetPulse_Api>("api")
    .WithReference(orleans)          // note: orleans, not orleans.AsClient()
    .WaitFor(redis)
    .WithExternalHttpEndpoints()
    .WithReplicas(2);

// Api/Program.cs
builder.AddKeyedRedisClient("orleans-redis");
builder.UseOrleans();                // silo + HTTP in one process
```

### Running two silos without Aspire

`UseLocalhostClustering()` defaults to ports 11111/30000. A second local silo needs its own ports and a pointer to the first:

```csharp
silo.UseLocalhostClustering(
    siloPort: 11112,
    gatewayPort: 30001,
    primarySiloEndpoint: new IPEndPoint(IPAddress.Loopback, 11111));
```

### Under the hood

- `WithReference(orleans)` injects environment variables: cluster and service ids, which provider to use for clustering and storage, which connection key to read, and the endpoints each replica should bind (every replica gets different ports).
- Silos register themselves in the membership store and heartbeat there. The client reads the same store to find gateways. If the connected gateway dies, the client fails over to another. In-flight calls may fail, so retry safety matters (Lesson 5.3).
- The `ClusterId` identifies a cluster instance, the `ServiceId` identifies the logical service across upgrades (Lesson 6.1 goes deep).

### Production pitfalls

- **Key mismatch.** The key you pass to `AddKeyedRedisClient` must equal the Redis resource name from the AppHost, or the silo cannot build its clustering provider.
- **Localhost clustering in a real deployment.** It is a dev convenience. It cannot form a multi-host cluster.
- **ClusterId/ServiceId mismatch between silo and client.** The client sees no gateways and spins retrying.
- **Co-hosted + CPU-based API autoscaling.** Scaling the API in and out repeatedly deactivates and rebalances grains.
- **Starting the client before silos.** `WaitFor` handles it locally. In production the client must tolerate silos not being up yet.
- **Exposing the gateway port publicly.** It is not an internet-facing API. Untrusted clients go through your API (Lesson 4.5).
- **Redis for clustering is a learning/dev choice here.** Production membership options come in Lesson 6.1.
- **Ephemeral containers.** Without `WithDataVolume()` your Postgres data disappears between runs.

### Lab

- [ ] Build the AppHost with Postgres + Redis, 2 silo replicas, and the API as a client
- [ ] Run the status loop and confirm both silo addresses appear
- [ ] Stop one silo replica from the Aspire dashboard. Observe what the API returns while it is down and after recovery
- [ ] Switch to the co-hosted variant with 2 API replicas and repeat the loop. Note what changed in the log output

### Challenge

1. Architectural decision: FleetPulse goes to production on a single Linux VPS with Docker. Choose co-hosted or split and justify it on four criteria (scaling, deploy cadence, failure blast radius, ops complexity). Then list every network path and port that must be open between containers. What changes if you add a second VPS?
2. Optional code task: add `/cluster/silos` using `IManagementGrain` (`grains.GetGrain<IManagementGrain>(0)` and its `GetHosts` method) to list the active silos and their status.

---

## Lesson 1.6: Testing grains with TestCluster

### Mental model

`TestCluster` boots a real in-process Orleans cluster (real silos, real messaging, in-memory membership) inside your test process. You test **through grain interfaces**, exactly like production callers. It is your `WebApplicationFactory`, with the difference that you can have *multiple silos* and kill them.

Testing strategy that matches your Clean Architecture:

- **Domain rules** (is this trip allowed? price calculation?) live in plain C# classes. Unit test them normally, with no Orleans at all.
- **Grains stay thin**: load/hold state, call the rules, persist, publish.
- **TestCluster tests** cover what only the runtime can prove: concurrency, lifecycle, multi-silo behavior, persistence wiring.

### Code

Add `xunit` plus `Microsoft.Orleans.TestingHost` to `FleetPulse.Tests`, and reference Abstractions and Grains.

```csharp
using Orleans.TestingHost;

namespace FleetPulse.Tests;

// Must be public with a parameterless constructor: the host instantiates it by type.
public sealed class TestSiloConfigurator : ISiloConfigurator
{
    public void Configure(ISiloBuilder silo)
    {
        silo.AddMemoryGrainStorageAsDefault();   // unused until Phase 2, but ready
    }
}

public sealed class ClusterFixture : IDisposable
{
    public TestCluster Cluster { get; }

    public ClusterFixture()
    {
        var builder = new TestClusterBuilder(2);   // two silos
        builder.AddSiloBuilderConfigurator<TestSiloConfigurator>();
        Cluster = builder.Build();
        Cluster.Deploy();
    }

    public void Dispose() => Cluster.StopAllSilos();
}

[CollectionDefinition(Name)]
public sealed class ClusterCollection : ICollectionFixture<ClusterFixture>
{
    public const string Name = "cluster";
}
```

Remove the lab-only `Task.Delay` from `OnActivateAsync` before running these. Then the tests:

```csharp
[Collection(ClusterCollection.Name)]
public sealed class VehicleGrainTests(ClusterFixture fixture)
{
    private IGrainFactory Grains => fixture.Cluster.GrainFactory;

    // Unique key per test so tests never share state.
    private IVehicleGrain NewVehicle(string prefix = "t") =>
        Grains.GetVehicle(new VehicleKey("test", $"{prefix}-{Guid.NewGuid():N}"));

    [Fact]
    public async Task Unknown_vehicle_has_no_location()
    {
        Assert.Null(await NewVehicle().GetLastLocationAsync());
    }

    [Fact]
    public async Task Newer_location_replaces_older_one()
    {
        var vehicle = NewVehicle();
        var t0 = DateTimeOffset.UtcNow;

        await vehicle.ReportLocationAsync(new(1, 1, t0));
        await vehicle.ReportLocationAsync(new(2, 2, t0.AddSeconds(1)));

        Assert.Equal(2, (await vehicle.GetLastLocationAsync())!.Latitude);
    }

    [Fact]
    public async Task Stale_location_is_ignored()
    {
        var vehicle = NewVehicle();
        var t0 = DateTimeOffset.UtcNow;

        await vehicle.ReportLocationAsync(new(2, 2, t0.AddSeconds(1)));
        await vehicle.ReportLocationAsync(new(1, 1, t0));

        Assert.Equal(2, (await vehicle.GetLastLocationAsync())!.Latitude);
    }

    [Fact]
    public async Task Forgetting_a_vehicle_drops_in_memory_state()
    {
        var vehicle = NewVehicle();
        await vehicle.ReportLocationAsync(new(1, 1, DateTimeOffset.UtcNow));

        await vehicle.ForgetAsync();

        Assert.Null(await vehicle.GetLastLocationAsync());   // fresh activation, nothing persisted
    }

    [Fact]
    public async Task Activations_spread_across_both_silos()
    {
        var silos = new HashSet<string>();
        for (var i = 0; i < 50; i++)
        {
            var status = await Grains.GetVehicle(new VehicleKey("test", $"spread-{i}")).GetStatusAsync();
            silos.Add(status.SiloAddress);
        }

        // Random placement: the chance all 50 land on one silo is about 2^-49.
        Assert.Equal(2, silos.Count);
    }
}
```

A test that kills a silo is destructive, so give it **its own cluster** instead of the shared one:

```csharp
public sealed class SiloFailureTests
{
    [Fact]
    public async Task Grain_is_reachable_again_after_its_silo_is_killed()
    {
        var builder = new TestClusterBuilder(2);
        builder.AddSiloBuilderConfigurator<TestSiloConfigurator>();
        var cluster = builder.Build();
        cluster.Deploy();
        try
        {
            var secondary = cluster.SecondarySilos[0];

            // Find a vehicle whose activation landed on the secondary silo.
            IVehicleGrain? victim = null;
            for (var i = 0; i < 100 && victim is null; i++)
            {
                var candidate = cluster.GrainFactory.GetVehicle(new VehicleKey("test", $"victim-{i}"));
                var status = await candidate.GetStatusAsync();
                if (status.SiloAddress == secondary.SiloAddress.ToString()) victim = candidate;
            }
            Assert.NotNull(victim);

            await victim!.ReportLocationAsync(new(1, 1, DateTimeOffset.UtcNow));
            await cluster.KillSiloAsync(secondary);

            // After failure detection the grain re-activates on the surviving silo, state empty.
            var location = await Eventually(() => victim.GetLastLocationAsync(), TimeSpan.FromSeconds(60));
            Assert.Null(location);
        }
        finally
        {
            cluster.StopAllSilos();
        }
    }

    private static async Task<T> Eventually<T>(Func<Task<T>> action, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (true)
        {
            try { return await action(); }
            catch (Exception ex) when ((ex is OrleansException || ex is TimeoutException)
                                       && DateTime.UtcNow < deadline)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(500));
            }
        }
    }
}
```

This `Eventually` retry is itself a preview of Lesson 5.3: retrying a call after a failure is only safe if the call is idempotent.

### Under the hood

- `TestCluster` starts N real silos in-process with an in-memory membership mechanism and fast failure detection. Messages go through the real serialization and dispatch pipeline.
- Because silos are real, `Placement`, `Activation`, `Deactivation` and serialization bugs show up here, not only in production.
- `KillSiloAsync` simulates a crash (no graceful shutdown). `StopSiloAsync` simulates a graceful stop. Use both to test both paths.
- In-memory grain storage (`AddMemoryGrainStorage`) is fast but forgiving: it will not surface database serialization limits or real ETag behavior.

### Production pitfalls

- **One cluster per test is slow** (startup takes seconds). Share a cluster with a collection fixture, and give only destructive tests their own.
- **Shared keys between tests** create hidden coupling. Use unique grain keys per test.
- **Configurators must be public with a parameterless constructor**, and the test project must reference the assemblies containing your grains and serializers.
- **Static state in grains** survives across tests in the same process and makes results order-dependent. It is also wrong in production. Avoid it.
- **`Task.Delay`-based timing assertions** are flaky. Inject `TimeProvider` (or a clock abstraction) for anything time-driven.
- **Do not assert on exact placement.** Assert on statistical properties (spread) or on behavior (survives a kill).
- **Do not mock `Grain` internals.** Test through the interface.
- **Memory storage is not Postgres.** Once Phase 2 lands, add a few integration tests against real PostgreSQL (for example with Testcontainers).

### Lab

- [ ] Create the fixture and the five shared-cluster tests above and get them green
- [ ] Add the silo-kill test and run it 10 times in a row. It should pass every time
- [ ] Add one test that proves concurrent `ReportLocationAsync` calls on one vehicle never corrupt state (fire 200 in parallel with ascending timestamps; the last timestamp wins)

### Challenge

1. Make the kill test reliable if it flakes: what exactly are you waiting for, and what timeouts (response timeout, probe timeout) control how long it takes?
2. Architectural question: you have a grain that runs a 10-second timer and a `Task.Delay(10s)` retry. How do you test it in milliseconds without sleeping? What seam do you introduce into the grain, and where do you register it in the `TestCluster`?

---

## Phase 1 recap

### What you should now have

```
Abstractions   VehicleKey, VehicleLocation, VehicleStatus, IVehicleGrain, IFleetGrain, key extensions
Grains         VehicleGrain (typed key, lifecycle logging, status), FleetGrain
Api            co-hosted (1.2-1.4) and client-only (1.5) variants
Silo           Aspire-driven silo host
AppHost        Postgres + Redis + 2 silos + API
Tests          shared-cluster tests + a silo-kill test
Baseline       the EF Core lost-update demo with your numbers
```

### Phase 1 exit criteria (from your roadmap)

- [ ] I can explain why a grain needs no locks and what "virtual" means
- [ ] I can run FleetPulse as 2 silos + an API via Aspire
- [ ] I can choose a key scheme and justify it
- [ ] I have tests that run against a `TestCluster`

### What to send me

Reply with your answers to the challenges (1.1 classification, 1.3 key table, 1.4 predictions, 1.5 topology decision, 1.6 test design), or paste code that doesn't behave as described, and I will review it. When you are ready, reply with **"Start Phase 2, Lesson 1"**.