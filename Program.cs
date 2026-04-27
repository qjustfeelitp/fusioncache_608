using System.Collections.Concurrent;
using System.Diagnostics;
using ConsoleAppFramework;
using DotNet.Testcontainers.Builders;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Spectre.Console;
using Testcontainers.Redis;

namespace FusionCache608.Repro;

internal static class Program
{
    /// <summary>
    /// Process-wide shutdown source. Static because the Ctrl+C and ProcessExit
    /// handlers below outlive any local scope and may fire after Main returns;
    /// disposing it via <c>using</c> would race those handlers.
    /// </summary>
    private static readonly CancellationTokenSource Shutdown = new();

    static Program()
    {
        Console.CancelKeyPress += (_, e) =>
        {
            // First press: cancel cooperatively. Second press: let process die.
            if (!Shutdown.IsCancellationRequested)
            {
                e.Cancel = true;
                Shutdown.Cancel();
            }
        };

        AppDomain.CurrentDomain.ProcessExit += (_, _) =>
        {
            if (!Shutdown.IsCancellationRequested)
            {
                Shutdown.Cancel();
            }
        };
    }

    private static async Task Main(string[] args)
    {
        await ConsoleApp.RunAsync(args, RunAsync);
    }

    /// <summary>FusionCache #608 Redis distributed locker repro.</summary>
    /// <param name="apps">Number of simulated subapps (each = own IHost + own multiplexer).</param>
    /// <param name="concurrency">Parallel worker tasks per subapp.</param>
    /// <param name="hotKeys">Size of the contested key pool (small = max contention).</param>
    /// <param name="duration">Run duration in seconds.</param>
    /// <param name="factoryMs">Slow-factory delay; widens the lock window.</param>
    /// <param name="cacheSeconds">L2 entry duration (L1 = cacheSeconds * MemoryCoefficient).</param>
    /// <param name="perCallMs">Per-call CTS timeout (mimics RequestAborted firing mid-wait).</param>
    /// <param name="locker">RedisDistributedLocker on/off (A/B baseline).</param>
    /// <param name="verbose">Log warnings from each subapp.</param>
    private static async Task RunAsync(
        int apps = 50,
        int concurrency = 8,
        int hotKeys = 5,
        int duration = 60,
        int factoryMs = 2000,
        int cacheSeconds = 3,
        int perCallMs = 2000,
        bool locker = true,
        bool verbose = false)
    {
        var cancellationToken = Shutdown.Token;
        AnsiConsole.MarkupLine("[steelblue1]FusionCache #608[/] [grey]· Redis distributed locker timeout repro[/]");

        AnsiConsole.MarkupLine($"[grey]apps[/]=[white]{apps}[/]  " +
                               $"[grey]concurrency[/]=[white]{concurrency}[/]  " +
                               $"[grey]hot-keys[/]=[white]{hotKeys}[/]  " +
                               $"[grey]duration[/]=[white]{duration}s[/]  " +
                               $"[grey]factory-ms[/]=[white]{factoryMs}[/]  " +
                               $"[grey]cache-sec[/]=[white]{cacheSeconds}[/]  " +
                               $"[grey]per-call-ms[/]=[white]{perCallMs}[/]  " +
                               $"[grey]locker[/]=" + (locker
                                   ? "[green]ON[/]"
                                   : "[yellow]OFF[/]") + "  " +
                               "[grey]verbose[/]=" + (verbose
                                   ? "[yellow]on[/]"
                                   : "[grey]off[/]"));

        AnsiConsole.MarkupLine("[grey](Ctrl+C to stop early — summary still renders, resources still clean up)[/]");

        // .WithLogger(NullLogger.Instance) silences Testcontainers' built-in
        // logger so its Docker heartbeat lines do not tear up the Spectre
        // live region.
        var redis = new RedisBuilder()
                   .WithImage("redis:7.4-alpine")
                   .WithCleanUp(true)
                   .WithLogger(NullLogger.Instance)
                   .WithWaitStrategy(Wait.ForUnixContainer().UntilCommandIsCompleted("redis-cli", "ping"))
                   .Build();

        var stats = new ReproStats();
        IHost[]? hosts = null;
        bool redisStarted = false;
        bool cancelled = false;

        try
        {
            AnsiConsole.MarkupLine("[grey]Starting Redis via Testcontainers...[/]");
            await redis.StartAsync(cancellationToken);
            redisStarted = true;

            string? connectionString = redis.GetConnectionString();
            AnsiConsole.MarkupLine($"[green]Redis up:[/] [dim]{connectionString}[/]");

            hosts = new IHost[apps];

            AnsiConsole.MarkupLine($"[grey]Building {apps} subapps...[/]");

            await Task.Run(() =>
            {
                for (int i = 0; i < apps; i++)
                {
                    cancellationToken.ThrowIfCancellationRequested();

                    var opts = new SubAppOptions
                    {
                        AppIndex = i,
                        CacheName = $"app-{i:D3}",
                        InstanceName = $"app-{i:D3}:",
                        RedisConnectionString = connectionString,
                        Concurrency = concurrency,
                        HotKeyCount = hotKeys,
                        FactoryDelayMs = factoryMs,
                        PerCallTimeoutMs = perCallMs,
                        VerboseLogging = verbose,
                        EnableDistributedLocker = locker,
                        AsyncTimeoutMs = 500,
                        SyncTimeoutMs = 500,
                        ConnectRetry = 3,
                        ConnectTimeoutMs = 5000,
                        MemoryCoefficient = 0.5,
                        CacheDurationSeconds = cacheSeconds,
                        FactorySoftTimeoutSeconds = 30,
                        FactoryHardTimeoutSeconds = 45,
                        DistributedSoftTimeoutSeconds = 1,
                        DistributedHardTimeoutSeconds = 2,
                        Stats = stats
                    };

                    hosts[i] = SubAppHost.Build(opts);
                }
            }, cancellationToken);

            AnsiConsole.MarkupLine($"[grey]Starting {apps} subapps...[/]");
            await Task.WhenAll(hosts.Select(h => h.StartAsync(cancellationToken)));

            AnsiConsole.MarkupLine($"[green]All {apps} subapps started.[/]");
            AnsiConsole.MarkupLine("[steelblue1]── live ──[/]");

            // Linked CTS: duration timer OR Ctrl+C wakes the live loop.
            using var runCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            runCts.CancelAfter(TimeSpan.FromSeconds(duration));
            var sw = Stopwatch.StartNew();

            var liveTable = BuildLiveTable();

            await AnsiConsole.Live(liveTable)
                             .AutoClear(false)
                             .Overflow(VerticalOverflow.Crop)
                             .Cropping(VerticalOverflowCropping.Top)
                             .StartAsync(async ctx =>
                              {
                                  while (!runCts.IsCancellationRequested)
                                  {
                                      UpdateLiveTable(liveTable, stats, sw.Elapsed, TimeSpan.FromSeconds(duration));
                                      ctx.Refresh();

                                      try
                                      {
                                          await Task.Delay(TimeSpan.FromSeconds(1), runCts.Token);
                                      }
                                      catch (OperationCanceledException)
                                      {
                                          break;
                                      }
                                  }

                                  UpdateLiveTable(liveTable, stats, sw.Elapsed, TimeSpan.FromSeconds(duration));
                                  ctx.Refresh();
                              });

            cancelled = cancellationToken.IsCancellationRequested;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            cancelled = true;
        }
        finally
        {
            if (cancelled)
            {
                AnsiConsole.MarkupLine("[yellow]Ctrl+C received — stopping cleanly...[/]");
            }

            if (hosts is not null)
            {
                AnsiConsole.MarkupLine("[grey]Stopping subapps...[/]");

                // Use CancellationToken.None so cleanup completes even after Ctrl+C.
                await Task.WhenAll(hosts
                                  .Where(h => h is not null)
                                  .Select(SafeStopAsync));

                foreach (var h in hosts)
                {
                    h?.Dispose();
                }
            }

            AnsiConsole.MarkupLine("[steelblue1]── summary ──[/]");
            RenderSummary(stats);

            if (redisStarted)
            {
                AnsiConsole.MarkupLine("[grey]Stopping Redis container...[/]");
            }

            await redis.DisposeAsync();

            AnsiConsole.MarkupLine(cancelled
                                       ? "[yellow]Stopped.[/]"
                                       : "[green]Done.[/]");
        }
    }

    private static async Task SafeStopAsync(IHost host)
    {
        try
        {
            using var stopCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await host.StopAsync(stopCts.Token);
        }
        catch
        {
            // Swallow shutdown errors — cleanup is best-effort.
        }
    }

    private static Table BuildLiveTable()
    {
        var t = new Table().Border(TableBorder.Rounded).BorderColor(Color.Grey);
        t.AddColumn(new TableColumn("[grey]Metric[/]").NoWrap());
        t.AddColumn(new TableColumn("[grey]Value[/]").RightAligned());
        t.AddRow("[silver]Elapsed[/]", "0s");
        t.AddRow("[silver]GetOrSet OK[/]", "0");
        t.AddRow("[silver]Factory runs[/]", "0");
        t.AddRow("[silver]Per-call CTS cancels[/]", "0");
        t.AddRow("[silver]FailSafe activations[/]", "0");
        t.AddRow("[silver]Distributed CB events[/]", "0");
        t.AddRow("[bold red][[DL]] acquire exceptions[/]", "[red]0[/]");
        t.AddRow("[bold red]  TaskCanceled subset[/]", "[red]0[/]");

        return t;
    }

    private static void UpdateLiveTable(Table t, ReproStats s, TimeSpan elapsed, TimeSpan total)
    {
        long ok = Interlocked.Read(ref s.GetOrSetOk);
        long factory = Interlocked.Read(ref s.FactoryRuns);
        long cancels = Interlocked.Read(ref s.PerCallCanceled);
        long failSafe = Interlocked.Read(ref s.EvtFailSafeActivate);
        long cb = Interlocked.Read(ref s.EvtDistributedError);
        long dl = Interlocked.Read(ref s.DlAcquireExceptions);
        long dlTc = Interlocked.Read(ref s.DlAcquireTaskCanceled);

        string dlColor = dl == 0
            ? "grey"
            : "red";

        t.UpdateCell(0, 1, $"[white]{elapsed:mm\\:ss}[/] / [grey]{total:mm\\:ss}[/]");
        t.UpdateCell(1, 1, $"[white]{ok:N0}[/]");
        t.UpdateCell(2, 1, $"[white]{factory:N0}[/]");
        t.UpdateCell(3, 1, $"[yellow]{cancels:N0}[/]");
        t.UpdateCell(4, 1, $"[yellow]{failSafe:N0}[/]");
        t.UpdateCell(5, 1, $"[yellow]{cb:N0}[/]");
        t.UpdateCell(6, 1, $"[bold {dlColor}]{dl:N0}[/]");
        t.UpdateCell(7, 1, $"[bold {dlColor}]{dlTc:N0}[/]");
    }

    private static void RenderSummary(ReproStats stats)
    {
        var grid = new Grid().AddColumn().AddColumn();

        var totals = new Table().Border(TableBorder.Square).BorderColor(Color.Grey).Title("[silver]Totals[/]");
        totals.AddColumn("Metric").AddColumn(new TableColumn("Value").RightAligned());
        totals.AddRow("GetOrSet OK", $"{stats.GetOrSetOk:N0}");
        totals.AddRow("Factory runs", $"{stats.FactoryRuns:N0}");
        totals.AddRow("Exceptions", $"{stats.Exceptions:N0}");

        var events = new Table().Border(TableBorder.Square).BorderColor(Color.Grey).Title("[silver]FusionCache events[/]");
        events.AddColumn("Event").AddColumn(new TableColumn("Count").RightAligned());
        events.AddRow("FailSafe activations", $"{stats.EvtFailSafeActivate:N0}");
        events.AddRow("Factory synth timeouts", $"{stats.EvtFactorySyntheticTimeout:N0}");
        events.AddRow("Factory errors", $"{stats.EvtFactoryError:N0}");
        events.AddRow("Factory bg errors", $"{stats.EvtFactoryBackgroundError:N0}");
        events.AddRow("Distributed CB events", $"{stats.EvtDistributedError:N0}");
        events.AddRow("Backplane errors", $"{stats.EvtBackplaneError:N0}");

        var dl = new Table().Border(TableBorder.Square).BorderColor(Color.Red).Title("[red]DISTRIBUTED LOCK acquire (target signal #608)[/]");
        dl.AddColumn("Metric").AddColumn(new TableColumn("Count").RightAligned());

        string dlColor = stats.DlAcquireExceptions == 0
            ? "grey"
            : "red";

        dl.AddRow("[[DL]] acquire exceptions", $"[bold {dlColor}]{stats.DlAcquireExceptions:N0}[/]");
        dl.AddRow("  of which TaskCanceled", $"[bold {dlColor}]{stats.DlAcquireTaskCanceled:N0}[/]");
        dl.AddRow("Per-call CTS cancels", $"[yellow]{stats.PerCallCanceled:N0}[/]");

        grid.AddRow(totals, events);
        AnsiConsole.Write(grid);
        AnsiConsole.Write(dl);

        (double p50, double p95, double p99, double max) = stats.LatencyPercentiles();
        var lat = new Table().Border(TableBorder.Square).BorderColor(Color.Grey).Title("[silver]GetOrSetAsync latency (ms)[/]");
        lat.AddColumn("p50").AddColumn("p95").AddColumn("p99").AddColumn("max");
        lat.AddRow($"{p50:F1}", $"{p95:F1}", $"{p99:F1}", $"{max:F1}");
        AnsiConsole.Write(lat);

        var byEx = stats.SnapshotExceptionCounts();

        if (byEx.Count > 0)
        {
            var ex = new Table().Border(TableBorder.Square).BorderColor(Color.Grey).Title("[silver]Exceptions by type[/]");
            ex.AddColumn("Type").AddColumn(new TableColumn("Count").RightAligned());

            foreach (var kv in byEx.OrderByDescending(kv => kv.Value))
            {
                ex.AddRow(kv.Key, $"{kv.Value:N0}");
            }

            AnsiConsole.Write(ex);
        }

        var samples = stats.SnapshotDlSamples();

        if (samples.Count > 0)
        {
            AnsiConsole.MarkupLine("[red]── captured [[DL]] log samples ──[/]");

            for (int i = 0; i < samples.Count; i++)
            {
                var panel = new Panel(new Text(samples[i]))
                           .Header($"[red]sample {i + 1}[/]")
                           .Border(BoxBorder.Rounded)
                           .BorderColor(Color.Red);

                AnsiConsole.Write(panel);
            }
        }
    }
}

internal sealed class SubAppOptions
{
    public required int AppIndex { get; init; }
    public required string CacheName { get; init; }
    public required string InstanceName { get; init; }
    public required string RedisConnectionString { get; init; }

    public required int Concurrency { get; init; }
    public required int HotKeyCount { get; init; }
    public required int FactoryDelayMs { get; init; }
    public required int PerCallTimeoutMs { get; init; }
    public required bool VerboseLogging { get; init; }

    public required int AsyncTimeoutMs { get; init; }
    public required int SyncTimeoutMs { get; init; }
    public required int ConnectRetry { get; init; }
    public required int ConnectTimeoutMs { get; init; }
    public required double MemoryCoefficient { get; init; }
    public required int CacheDurationSeconds { get; init; }
    public required int FactorySoftTimeoutSeconds { get; init; }
    public required int FactoryHardTimeoutSeconds { get; init; }
    public required int DistributedSoftTimeoutSeconds { get; init; }
    public required int DistributedHardTimeoutSeconds { get; init; }

    public required bool EnableDistributedLocker { get; init; }

    public required ReproStats Stats { get; init; }
}

internal sealed class ReproStats
{
    public long GetOrSetOk;
    public long FactoryRuns;
    public long Exceptions;

    public long EvtFailSafeActivate;
    public long EvtFactorySyntheticTimeout;
    public long EvtFactoryError;
    public long EvtFactoryBackgroundError;
    public long EvtDistributedError;
    public long EvtBackplaneError;

    public long DlAcquireExceptions;
    public long DlAcquireTaskCanceled;
    public long PerCallCanceled;

    private readonly ConcurrentDictionary<string, long> exceptionCounts = new();
    private readonly ConcurrentBag<double> latencies = new();
    private readonly ConcurrentQueue<string> dlSamples = new();
    private const int MaxDlSamples = 3;

    public void RecordException(string typeName)
    {
        this.exceptionCounts.AddOrUpdate(typeName, 1, (_, v) => v + 1);
    }

    public void RecordLatencyMs(double ms)
    {
        this.latencies.Add(ms);
    }

    public void RecordDlSample(string sample)
    {
        if (this.dlSamples.Count >= MaxDlSamples)
        {
            return;
        }

        this.dlSamples.Enqueue(sample);
    }

    public IReadOnlyList<string> SnapshotDlSamples()
    {
        return this.dlSamples.ToArray();
    }

    public IReadOnlyDictionary<string, long> SnapshotExceptionCounts()
    {
        return this.exceptionCounts.ToDictionary(kv => kv.Key, kv => kv.Value);
    }

    public (double p50, double p95, double p99, double max) LatencyPercentiles()
    {
        double[] arr = this.latencies.ToArray();

        if (arr.Length == 0)
        {
            return (0, 0, 0, 0);
        }

        Array.Sort(arr);

        double Pick(double p)
        {
            int idx = (int)Math.Min(arr.Length - 1, Math.Floor(p * arr.Length));

            return arr[idx];
        }

        return (Pick(0.50), Pick(0.95), Pick(0.99), arr[^1]);
    }
}
