# Microsoft Orleans: Project-Based Learning Roadmap
How to use this file: tick a box only when you have done the thing, not read about it. Every lesson ends with a lab (code you run) and a challenge (delivered in the lesson).

---

## Progress Tracker

- [ ] Setup complete
- [ ] Phase 1: Mental Model & Core Primitives (~1.5 weeks)
- [ ] Phase 2: State Persistence & Data Modeling (~1.5 weeks)
- [ ] Phase 3: Concurrency, Deadlocks & Throughput (~2 weeks)
- [ ] Phase 4: Async Workflows, Streams & Real-Time (~2 weeks)
- [ ] Phase 5: Advanced Distributed Patterns (~2 weeks)
- [ ] Phase 6: Clustering, Observability & Production (~1.5 weeks)
- [ ] Phase 7: Capstones (~3 weeks)
  - [ ] Capstone A: Real-Time Logistics & Fleet Tracker
  - [ ] Capstone B: Multiplayer Turn-Based Game Server

---

## Setup (do once)

- [ ] Install the .NET SDK 10 and Docker
- [ ] Install the .NET Aspire project templates (check current docs for the install command)
- [ ] Have PostgreSQL and Redis available locally (Docker is fine)
- [ ] Create solution `FleetPulse` with these projects:
  - [ ] `FleetPulse.Abstractions`: grain interfaces + `[GenerateSerializer]` contracts, no dependencies (your Application-layer contracts)
  - [ ] `FleetPulse.Grains`: grain implementations (roughly your handlers/domain logic)
  - [ ] `FleetPulse.Silo`: silo host
  - [ ] `FleetPulse.Api`: ASP.NET Core API (Orleans client, later SignalR/gRPC)
  - [ ] `FleetPulse.AppHost`: Aspire orchestration
  - [ ] `FleetPulse.Tests`: `TestCluster`-based tests
- [ ] Add packages as needed (verify exact names against current docs): `Microsoft.Orleans.Server`, `Microsoft.Orleans.Client`, `Microsoft.Orleans.Sdk`, `Microsoft.Orleans.Persistence.AdoNet`, `Microsoft.Orleans.Persistence.Redis`, `Microsoft.Orleans.Clustering.AdoNet`, `Microsoft.Orleans.Reminders.AdoNet`, `Microsoft.Orleans.Transactions`, `Microsoft.Orleans.TestingHost`, `Aspire.Hosting.Orleans`

## Four ideas to keep straight all the way through

- [ ] **Grains are not queryable.** You cannot `SELECT ... WHERE` across grains; list/search needs read models (Phase 2.4).
- [ ] **`[Immutable]` is copy elision, not zero-copy.** It skips the defensive copy on local calls; it does not make wire transfer free.
- [ ] **Orleans Streams are not a RabbitMQ replacement.** They are for grain-addressed, in-cluster reactive flows (Phase 4.3).
- [ ] **Orleans transactions are still a distributed commit protocol.** They drop the central DB coordinator, not the cost of coordination (Phase 5.1).

---

## Phase 1: Mental Model & Core Primitives

### Lesson 1.1: From stateless services to virtual actors
Vs your stack: Web API + Redis `INCR` / EF `RowVersion` retries coordinate through the DB; in Orleans the grain is the coordinator.
- [ ] Explain location transparency, "virtual" (always exists) actors, and single writer per entity
- [ ] Explain when Orleans is the wrong tool (set-based queries, batch analytics, plain CRUD)
- [ ] **Lab:** build a trip counter the classic way (EF Core + concurrent requests); reproduce the lost update with a load script (keep it as the baseline you beat in 3.1)
- [ ] Challenge solved

### Lesson 1.2: Cluster anatomy and your first grain
Vs your stack: a grain interface is a typed service contract; `GetGrain<T>(key)` is like resolving a repository whose instance is cached and single-threaded.
- [ ] Explain silo, client, `IGrainFactory`, grain interface vs implementation, `Grain` vs `IGrainBase`
- [ ] Run a localhost-clustered silo + client
- [ ] **Lab:** `IVehicleGrain` with `ReportLocationAsync` / `GetLastLocationAsync`, called from a minimal API endpoint (co-hosted)
- [ ] Challenge solved

### Lesson 1.3: Grain identity and key design
Vs your stack: the key is your primary key, but also the routing and locking key.
- [ ] Know the key types: `Guid`, `long`, `string`, compound keys
- [ ] Design a multi-tenant key scheme and reason about key cardinality
- [ ] Explain why singleton grains (key `0` / `"default"`) are a smell
- [ ] **Lab:** add per-tenant `IFleetGrain`; design three key schemes for `IVehicleGrain` and argue which breaks at 10k tenants
- [ ] Challenge solved

### Lesson 1.4: Activation lifecycle
Vs your stack: like an `IMemoryCache` entry with sliding expiry, except exactly one instance exists cluster-wide.
- [ ] Explain activation vs persistence; `OnActivateAsync` / `OnDeactivateAsync` (not guaranteed on a crash)
- [ ] Use idle collection age, `DeactivateOnIdle`, `DelayDeactivation`
- [ ] Explain cold-start cost
- [ ] **Lab:** log lifecycle events, set collection age to 30s, watch in-memory state vanish
- [ ] Challenge solved

### Lesson 1.5: Hosting topologies and .NET Aspire
Vs your stack: the same decision as Web API + background worker, with cluster membership involved.
- [ ] Compare co-hosted (API + silo in one process) vs split silo/client hosts (scale coupling, deploy cadence)
- [ ] Wire Aspire: `AddOrleans`, `WithClustering`, `WithGrainStorage`, replica scaling
- [ ] **Lab:** AppHost with Postgres + Redis, API as client, 2 silo replicas; log the silo address per call and prove traffic hits both
- [ ] Challenge solved

### Lesson 1.6: Testing grains with TestCluster
Vs your stack: like `WebApplicationFactory` integration tests.
- [ ] Use `TestClusterBuilder`, silo configurators, in-memory storage for tests
- [ ] **Lab:** tests for 1.2-1.4, plus a 2-silo test that stops one silo mid-test
- [ ] Challenge solved

**Phase 1 exit criteria**
- [ ] I can explain why a grain needs no locks and what "virtual" means
- [ ] I can run FleetPulse as 2 silos + an API via Aspire
- [ ] I can choose a key scheme and justify it
- [ ] I have tests that run against a `TestCluster`

---

## Phase 2: State Persistence & Data Modeling

### Lesson 2.1: `IPersistentState<T>` with PostgreSQL
Vs your stack: like `SaveChanges()`, but one state blob per grain keyed by grain id, with no joins.
- [ ] Use `[PersistentState("name", "provider")]` and the ADO.NET provider (Npgsql); run the schema scripts
- [ ] Understand read-on-activation and good state class design
- [ ] Note: if you use SQL Server with Orleans 10, the ADO.NET provider needs `Microsoft.Data.SqlClient`
- [ ] **Lab:** persist `VehicleState`, `kill -9` the silo, verify recovery on reactivation
- [ ] Challenge solved

### Lesson 2.2: Redis storage and multiple states per grain
Vs your stack: cache-aside, except the grain owns the cache and the write path.
- [ ] Configure the Redis provider and named providers
- [ ] Split hot vs cold state in one grain (several `IPersistentState<T>`)
- [ ] Know Redis durability caveats (AOF/RDB configuration)
- [ ] **Lab:** `profile` state in PostgreSQL + `liveSession` state in Redis inside one grain; compare latencies
- [ ] Challenge solved

### Lesson 2.3: Write semantics, ETags and failure
Vs your stack: `DbUpdateConcurrencyException` plus retry.
- [ ] Decide when to `WriteStateAsync` (per event vs batched flush); use `ClearStateAsync`
- [ ] Handle `InconsistentStateException`; understand `Etag`
- [ ] Explain why duplicate activations during membership churn make ETags your safety net
- [ ] **Lab:** force a conflict by editing the row by hand; recover by deactivating and reloading
- [ ] Challenge solved

### Lesson 2.4: Grain state + EF Core: the CQRS boundary
Vs your stack: standard CQRS with a read `DbContext`.
- [ ] Draw the boundary: grain = hot write model, EF Core/PostgreSQL = read models
- [ ] Know projection patterns: grain -> stream -> projector, outbox-style, idempotent upserts with version numbers
- [ ] (Optional) Try `JournaledGrain` event sourcing
- [ ] **Lab:** `OrderGrain` writes state; projector updates `OrderReadModel` via EF Core; `GET /orders?status=&page=` served from SQL; rebuild the read model from scratch
- [ ] Challenge solved

**Phase 2 exit criteria**
- [ ] Grain state survives a hard silo kill
- [ ] I can explain and handle an ETag conflict
- [ ] My list/search endpoints use read models, not grain scans
- [ ] I can rebuild a read model from grain state/events

---

## Phase 3: Concurrency, Deadlocks & Throughput

### Lesson 3.1: Turn-based execution under the hood
Vs your stack: Redis `SET NX` locks and TTL tuning.
- [ ] Explain one request at a time per activation, including across `await`
- [ ] Explain why `lock` / `SemaphoreSlim` / Redis locks are unnecessary inside a grain
- [ ] Know what breaks it: `Task.Run`, `ConfigureAwait(false)`, thread-pool callbacks touching grain fields
- [ ] **Lab:** 1,000 parallel `Increment` calls give an exact total (beats the 1.1 baseline); then break it on purpose with `Task.Run` + a shared field
- [ ] Challenge solved

### Lesson 3.2: Call-chain deadlocks and timeouts
Vs your stack: distributed deadlocks you would normally debug via DB lock graphs.
- [ ] Explain A -> B -> A and why it surfaces as a `ResponseTimeout`
- [ ] Use `RequestContext.AllowCallChainReentrancy()`
- [ ] Restructure with `[OneWay]` or streams
- [ ] **Lab:** reproduce a `DispatcherGrain` <-> `DriverGrain` deadlock and fix it three different ways
- [ ] Challenge solved

### Lesson 3.3: The reentrancy toolkit
Vs your stack: async handlers sharing a mutable singleton.
- [ ] Use `[Reentrant]`, `[MayInterleave]`, `[AlwaysInterleave]`, `[ReadOnly]`
- [ ] Explain the "invariant changed across an `await`" hazard
- [ ] **Lab:** slow-read `GeofenceGrain`; measure the throughput gain; write a test that exposes a reentrancy bug and fix it by re-checking state after the `await`
- [ ] Challenge solved

### Lesson 3.4: Hot grains: `[StatelessWorker]`, sharding, tree aggregation
Vs your stack: sharded Redis counters and pre-aggregation.
- [ ] Explain the per-grain throughput ceiling
- [ ] Use `[StatelessWorker(n)]` for pure/caching workers
- [ ] Build sharded aggregators and a vehicle -> region -> global tree; use batching/coalescing
- [ ] **Lab:** a global fleet-stats grain taking 10k updates/s, refactored into a tree and benchmarked before/after
- [ ] Challenge solved

### Lesson 3.5: Serialization in modern Orleans
Vs your stack: System.Text.Json DTOs with `[JsonPropertyName]`.
- [ ] Use `[GenerateSerializer]`, `[Id(n)]`, `[Alias]`, records
- [ ] Use `[Immutable]` and explain what it does and does not do
- [ ] Know schema evolution rules (never reuse or renumber ids); never ship EF entities across grain boundaries
- [ ] **Lab:** immutable record contracts; BenchmarkDotNet comparison of `[Immutable]` vs not on a 10k-item payload; a test where a reused `[Id]` corrupts state
- [ ] Challenge solved

**Phase 3 exit criteria**
- [ ] I can prove exact counts under heavy parallel load without locks
- [ ] I can diagnose and fix a call-chain deadlock
- [ ] I can pick the right reentrancy attribute and justify it
- [ ] I can refactor a hot grain into a tree/sharded design and show the numbers
- [ ] My contracts follow safe schema-evolution rules

---

## Phase 4: Async Workflows, Streams & Real-Time

### Lesson 4.1: Timers vs reminders
Vs your stack: `PeriodicTimer` / `BackgroundService` vs Hangfire/Quartz.
- [ ] Use `RegisterGrainTimer` with `GrainTimerCreationOptions` (interleave, keep-alive); know it replaces the legacy `RegisterTimer`
- [ ] Explain: timers are in-memory and die with the activation; reminders are persisted, reactivate grains, and have coarse granularity
- [ ] Choose: timer for batched flushes, reminder for SLA/escalation checks
- [ ] **Lab:** vehicle heartbeat watchdog (timer, 10s) + order SLA check (reminder); restart the silo and prove the reminder still fires
- [ ] Challenge solved

### Lesson 4.2: Orleans Streams fundamentals
Vs your stack: `Channel<T>` or Redis pub/sub.
- [ ] Use `IAsyncStream<T>` and `StreamId`
- [ ] Know providers: memory (dev only) vs durable (prod)
- [ ] Compare explicit subscriptions vs `[ImplicitStreamSubscription]`; resubscribe on activation
- [ ] Know delivery and ordering limits
- [ ] **Lab:** `LocationUpdates` stream with an implicitly subscribed `GeofenceGrain` per vehicle
- [ ] Challenge solved

### Lesson 4.3: Streams vs RabbitMQ
Vs your stack: the same "broker vs in-process" call you already make.
- [ ] Build a decision matrix: grain-addressed fan-out in-cluster (streams) vs cross-service integration, retries, DLQs, routing (RabbitMQ)
- [ ] Know bridging patterns between the two
- [ ] **Lab:** RabbitMQ consumer -> idempotent grain call; grain domain event -> outbox -> RabbitMQ publisher
- [ ] Challenge solved

### Lesson 4.4: Real-time push with SignalR
Vs your stack: SignalR + Redis backplane + pub/sub.
- [ ] Wire hub -> `IGrainFactory`
- [ ] Compare grain -> client via `IGrainObserver` + `ObserverManager` (non-durable; clients must resubscribe) vs stream -> relay in the API tier
- [ ] Handle multi-node API tiers (Redis backplane), groups, auth, update throttling
- [ ] **Lab:** live map page with 2 API replicas behind a reverse proxy; a vehicle update reaches the right browser through either replica
- [ ] Challenge solved

### Lesson 4.5: gRPC streaming and game-client connectivity
Vs your stack: a normal API gateway, but with long-lived streams.
- [ ] Build a server-streaming gRPC service in front of grains
- [ ] Explain why untrusted clients (Unity/mobile) must never talk to the Orleans gateway directly
- [ ] Handle auth, reconnect and resume tokens; compare SignalR vs gRPC for Unity
- [ ] **Lab:** `WatchVehicle` server-streaming RPC + a .NET console client that resumes after disconnect
- [ ] Challenge solved

**Phase 4 exit criteria**
- [ ] I can choose timer vs reminder and show the reminder surviving a silo restart
- [ ] I can justify streams vs RabbitMQ for a given flow
- [ ] A live update reaches a browser through any API replica
- [ ] Clients reconnect and resume without the Orleans gateway being exposed

---

## Phase 5: Advanced Distributed Patterns

### Lesson 5.1: Distributed ACID transactions
Vs your stack: `TransactionScope` / multi-table DB transactions.
- [ ] Use `[Transaction(TransactionOption.…)]`, `ITransactionalState<T>`, `ITransactionClient`
- [ ] Understand abort/retry semantics and contention costs
- [ ] Explain why this is still a distributed commit protocol (no central DB coordinator, but coordination is not free)
- [ ] **Lab:** wallet transfer across two grains under 500 concurrent transfers with a "total never changes" invariant; inject a failure mid-transfer
- [ ] Challenge solved

### Lesson 5.2: Sagas vs transactions
Vs your stack: a MassTransit-style saga / process manager.
- [ ] Decide when sagas beat `[Transaction]` (long-running, cross-service, human steps)
- [ ] Model state machines, compensation, reminder-driven timeouts, idempotency keys
- [ ] **Lab:** order -> driver assignment -> confirmation, with compensation on driver rejection or timeout
- [ ] Challenge solved

### Lesson 5.3: Delivery semantics, retries and idempotency
Vs your stack: Polly retries on HTTP, where idempotency is often an afterthought.
- [ ] Explain at-most-once call semantics by default and why a timeout does not mean "didn't execute"
- [ ] Implement retries via `IOutgoingGrainCallFilter`; use request-id idempotency
- [ ] **Lab:** retry filter limited to methods marked idempotent; chaos test (drop a silo mid-call) that never double-applies
- [ ] Challenge solved

### Lesson 5.4: Versioning and rolling upgrades
Vs your stack: expand -> migrate -> contract schema migrations, applied to grain contracts.
- [ ] Use `[Version]` on interfaces; know compatibility and version-selector strategies
- [ ] Use `[Alias]` for stable type names; make additive-only state changes
- [ ] Compare rolling upgrade vs blue-green (new cluster + traffic switch, as the official 7.x -> 10.0 migration guide describes); do graceful silo shutdown
- [ ] **Lab:** add a method and a new state field as v2; run v1 and v2 silos side by side; roll one silo at a time under load with zero failed requests
- [ ] Challenge solved

### Lesson 5.5: Placement strategies
Vs your stack: like choosing which instance owns a shard, but as a per-grain-type policy.
- [ ] Know random (default), prefer-local, hash-based, activation-count, resource-optimized, silo-role-based
- [ ] Write a custom `IPlacementDirector` + `PlacementStrategy`
- [ ] Co-locate chatty grain pairs; know the strong-consistency grain directory (9.x+) exists
- [ ] **Lab:** custom placement pinning region grains to silos with a given role; compare latency for a chatty pair under random vs co-located placement
- [ ] Challenge solved

**Phase 5 exit criteria**
- [ ] I can keep an invariant across grains under concurrency, and say when a saga is the better tool
- [ ] My retries never double-apply side effects
- [ ] I have done a zero-failure rolling upgrade under load
- [ ] I can justify a placement strategy with measurements

---

## Phase 6: Clustering, Observability & Production Readiness

### Lesson 6.1: Membership protocol and clustering (PostgreSQL / Redis)
Vs your stack: like load-balancer health checks, but the nodes vote on each other.
- [ ] Distinguish `ClusterId` vs `ServiceId`; understand the membership table
- [ ] Explain probing, suspicion, voting, i-am-alive, defunct entries
- [ ] Know `ClusterMembershipOptions` tunables and split-brain realities
- [ ] **Lab:** 3 silos on PG membership; `kill -9` one; time detection and reactivation of its grains; tune
- [ ] Challenge solved

### Lesson 6.2: Containerizing silos with Docker
Vs your stack: you are used to one exposed port; silos also need to reach each other on peer ports.
- [ ] Explain silo port (11111) vs gateway port (30000), listen vs advertised address
- [ ] Compare bridge vs host networking; run compose on a single VPS
- [ ] Handle multi-host (private IPs, WireGuard, firewall rules)
- [ ] Configure SIGTERM graceful shutdown, `stop_grace_period`, health checks
- [ ] **Lab:** compose with 3 silos + API + PG + Redis; then split across two hosts and make it work
- [ ] Challenge solved

### Lesson 6.3: Observability
Vs your stack: ASP.NET Core OTel instrumentation, extended into the grain call graph.
- [ ] Wire OpenTelemetry metrics and trace propagation across grain calls
- [ ] Add logging scopes and call filters (latency / tenant / auth)
- [ ] Explore the built-in Dashboard (Orleans 10.0)
- [ ] Track SLIs: activation count, call latency, timeouts, membership changes
- [ ] **Lab:** OTLP -> Aspire dashboard or Grafana stack; one trace spanning API -> grain -> grain -> PostgreSQL; alert on latency/timeouts
- [ ] Challenge solved

### Lesson 6.4: Production hardening and load testing
- [ ] Tune server GC, `ResponseTimeout`, message size limits; configure load shedding
- [ ] Secure silo-to-silo traffic (TLS); never expose the gateway
- [ ] Plan state backup/restore and build a capacity model (activations x memory)
- [ ] **Lab:** k6 load + chaos (kill silos, pause PG); write a one-page runbook
- [ ] Challenge solved

**Phase 6 exit criteria**
- [ ] I can explain how a dead silo is detected and what happens to its grains
- [ ] FleetPulse runs in Docker across two hosts
- [ ] I can follow one request through a distributed trace
- [ ] I have a load-test result and a runbook

---

## Phase 7: Capstones

Each capstone gets a full blueprint (diagrams, core grain code, milestones) when you reach it. This is the shape and the definition of done.

### Capstone A: Real-Time Logistics & Fleet Tracker (FleetPulse, finished)

| Grain | Key | Responsibility |
|---|---|---|
| `DriverGrain` | driverId | Location, status, current assignment; throttled persistence |
| `OrderGrain` | orderId | State machine (Created -> Assigned -> PickedUp -> Delivered/Cancelled), persisted |
| `ZoneGrain` | geo-cell id | Geofence membership, enter/exit events |
| `DispatcherGrain` | regionId | Assignment saga, stateless-worker helpers |
| `RegionStatsGrain` tree | cell -> region | Aggregated stats |
| Push relay | n/a | Streams -> SignalR to live clients |

Milestones
- [ ] Contracts and grain catalog documented
- [ ] Driver location ingest with throttled persistence
- [ ] Order state machine persisted, with an EF Core read-model projector
- [ ] Geofence enter/exit events driven by streams
- [ ] Dispatcher assignment saga with compensation and reminder timeouts
- [ ] Stats aggregation tree (no hot grain)
- [ ] SignalR live map working through 2 API replicas with a backplane
- [ ] End-to-end OpenTelemetry trace
- [ ] 3-silo Docker deployment with a zero-failure rolling upgrade
- [ ] Load + chaos report and runbook, with a load target you defined in 6.4

### Capstone B: Multiplayer Turn-Based Game Server

| Grain | Key | Responsibility |
|---|---|---|
| `PlayerGrain` | playerId | Profile, current room, session/reconnect token |
| `MatchmakerGrain` | mode:region:bucket | Ticket queue, sharded by rating bucket |
| `GameRoomGrain` | roomId | Authoritative state machine, move validation, turn timer, persistence per turn |
| `LeaderboardGrain` tree + read model | n/a | Rankings via aggregation and EF Core |

Milestones
- [ ] Matchmaking lobby with sharded ticket queues
- [ ] Authoritative `GameRoomGrain`: rejects illegal moves, persists each turn
- [ ] Turn timers (grain timer) with a reminder fallback for abandoned rooms
- [ ] Reconnection: player grain holds the session, room keeps the seat, resume token works
- [ ] Unity-style client connected via SignalR or gRPC (never the Orleans gateway)
- [ ] Leaderboard via aggregation tree + EF Core read model
- [ ] Idempotent move submission (safe to retry)
- [ ] Load test with simulated players, plus a silo-kill test mid-match

---

## Final Self-Assessment

- [ ] I can explain virtual actors, turn-based execution and reentrancy without notes
- [ ] I can design keys, state and read models for a new domain from scratch
- [ ] I can diagnose a deadlock, a hot grain and an ETag conflict from symptoms alone
- [ ] I can choose between timers/reminders, streams/RabbitMQ, transactions/sagas, and defend each choice
- [ ] I can deploy, observe and rolling-upgrade a multi-silo cluster on Docker
- [ ] Both capstones run, are load-tested, and have runbooks

## Reference Material

- [ ] Official Orleans docs: https://learn.microsoft.com/dotnet/orleans/overview
- [ ] Orleans source and samples: https://github.com/dotnet/orleans
- [ ] Paper: "Orleans: Distributed Virtual Actors for Programmability and Scalability" (Microsoft Research)
- [ ] .NET Aspire docs (hosting integrations for Orleans, Postgres, Redis)