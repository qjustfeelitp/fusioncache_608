# FusionCache #608 — Redis distributed locker timeout repro

Self-contained reproduction for [ZiggyCreatures/FusionCache#608](https://github.com/ZiggyCreatures/FusionCache/issues/608).

## What this models

A production testing deployment running ~50 instances of the same web app that consist of 4 separate web apps = 200 instances of multiplexer. Each app
process owns its **own** `IConnectionMultiplexer` (singleton-per-host); the
only thing shared across processes is the Redis connection string. Each app
uses a unique `InstanceName` prefix so keys do not collide.

After enabling the FusionCache **Redis distributed locker** alongside the
existing memory cache + Redis L2 + Redis backplane, the app started seeing
`[DL] acquiring the DISTRIBUTED LOCK has thrown an exception` errors with a
`System.Threading.Tasks.TaskCanceledException` inner exception originating
from `Medallion.Threading.Internal.BusyWaitHelper.WaitAsync`.

This repo reproduces that pattern in a single console process, using
`Testcontainers.Redis` for the Redis instance and **N independent `IHost`s**
(each with its own multiplexer) as the simulated subapps.

## Layout

```
FusionCache608.Repro.csproj
Program.cs        // CLI, Testcontainers Redis, builds N IHosts, aggregates stats
SubAppHost.cs     // Host registration + custom log-capture provider
Worker.cs         // Per-host hot-key stampede generator with per-call CTS
```

## Target exception (issue #608)

The repro is considered successful when the summary shows non-zero
`[DL] acquire exceptions` with the `TaskCanceled` subset matching production:

```
[ERR] FUSION [N=... I=...] (O=... K=...): [DL] acquiring the DISTRIBUTED LOCK has thrown an exception
System.Threading.Tasks.TaskCanceledException: A task was canceled.
   at Medallion.Threading.Internal.BusyWaitHelper.WaitAsync<TState, TResult>(...)
   at Medallion.Threading.Internal.DistributedLockHelpers.ThrowTimeoutIfNull<T>(...)
   at Medallion.Threading.Internal.Helpers.Convert<TDerived, TBase>(...)
   at ZiggyCreatures.Caching.Fusion.Locking.Distributed.Redis.RedisDistributedLocker.AcquireLockAsync(...)
   at ZiggyCreatures.Caching.Fusion.Internals.DistributedLocker.DistributedLockerAccessor.AcquireLockAsync(...)
```

`SubAppHost.cs` installs a custom `ILoggerProvider` (`DlCaptureLoggerProvider`)
that filters FusionCache log lines for `[DL] acquiring the DISTRIBUTED LOCK`
and increments shared counters. Up to three full samples (message + stack)
are surfaced in the final summary.

## Why the cancellation fires

`Medallion.Threading.Internal.BusyWaitHelper.WaitAsync` parks waiters in a
busy-wait loop while it polls Redis for the lock. It honors the
`CancellationToken` flowing in from the caller. In ASP.NET Core that token is
`HttpContext.RequestAborted` — when the request is aborted (or its server
timeout fires) while the wait is in flight, `BusyWaitHelper` raises
`TaskCanceledException`, FusionCache catches it on the lock-acquire path, and
logs the `[DL]` line at `[ERR]` level.

To reproduce that exact stack, `Worker.cs` wraps every `GetOrSetAsync` call in
a per-call `CancellationTokenSource` with a short timeout (`--per-call-ms`,
default 2000). Combined with a slow factory (`--factory-ms`) and a tiny
hot-key pool, waiters routinely have their token cancelled while parked
inside `BusyWaitHelper.WaitAsync`.

## Defaults

| Setting | Value |
|---|---|
| `AsyncTimeout` / `SyncTimeout` | 500 ms |
| `ConnectRetry` | 3 |
| `ConnectTimeout` | 5000 ms |
| Memory coefficient | 0.5 |
| Default duration | 30 min |
| `FactorySoftTimeout` / `FactoryHardTimeout` | 30 s / 45 s |
| `DistributedCacheSoftTimeout` / `HardTimeout` | 1 s / 2 s |
| `DistributedCacheCircuitBreakerDuration` | 2 s |

## Run

```powershell
dotnet run -c Release -- --apps 50 --concurrency 8 --hot-keys 5 --duration 60 --per-call-ms 2000
```

Requires Docker Desktop (Testcontainers spins `redis:7.4-alpine`).

UX uses [Spectre.Console](https://github.com/spectreconsole/spectre.console)
for the live dashboard and final summary, and
[ConsoleAppFramework](https://github.com/Cysharp/ConsoleAppFramework) for
zero-overhead source-generated CLI parsing. Pass `--help` to list every flag.

CLI flags (auto-derived from the `RunAsync` method by ConsoleAppFramework):

| Flag | Default | Meaning |
|---|---|---|
| `--apps N` | 50 | number of simulated subapps (each = own `IHost` + own multiplexer) |
| `--concurrency N` | 8 | parallel worker tasks per subapp |
| `--hot-keys N` | 5 | size of the contested key pool (small = max contention) |
| `--duration S` | 60 | run duration in seconds |
| `--factory-ms N` | 2000 | slow-factory delay; widens the lock window |
| `--cache-seconds N` | 3 | L2 entry duration (L1 = `cache-seconds * MemoryCoefficient`) |
| `--per-call-ms N` | 2000 | per-call CTS timeout (mimics `RequestAborted` firing mid-wait) |
| `--locker` / `--no-locker` | on | toggle `RedisDistributedLocker` (A/B baseline) |
| `--verbose` | off | log warnings from each subapp |

## What to look for

The interesting signals in the final summary:

- `[DL] acquire exceptions` — count of FusionCache `[DL] acquiring the
  DISTRIBUTED LOCK` log lines captured. **Non-zero = repro succeeded.**
- `of which TaskCanceled` — subset whose inner exception is
  `OperationCanceledException` / `TaskCanceledException` (the production case).
- `Per-call CTS cancels` — count of `GetOrSetAsync` calls that bubbled the
  cancellation back up to the caller.
- `Distributed CB events` — number of `IFusionCacheDistributedEventsHub.CircuitBreakerChange`
  fires. Every fire = the L2 circuit broke open or recovered.
- `FailSafe activations` — every time stale data is returned because the
  factory or L2 timed out.
- `Factory synth timeouts` — `FactorySoftTimeout` fired and the call returned
  stale data instead of waiting for the factory.
- `max` latency — pinned at `FactoryHardTimeout` (45 s) means the lock loop
  or factory was held that long before being torn down.

## A/B with `--no-locker`

The `--no-locker` flag re-runs the same load **without** the
`RedisDistributedLocker` (memory locker only). Side-by-side with locker ON,
the locker-OFF run has zero `[DL] acquire exceptions` regardless of load —
the failure mode is specific to the Redis-backed locker.

## Notes

- Each subapp logs its own `ClientName` to Redis so you can verify in
  `redis-cli CLIENT LIST` that there are exactly N multiplexers.
- The keys are deliberately the **same** across subapps, because the cache
  key prefix is on the FusionCache layer (`WithCacheKeyPrefixByCacheName`) and
  therefore the **distributed lock key** ends up shared across subapps — that
  is the path of contention.
- The `DlCaptureLoggerProvider` only filters by message content; it does not
  alter or swallow log lines, so `--verbose` still prints them.
