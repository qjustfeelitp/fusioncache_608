using System.Diagnostics;
using Microsoft.Extensions.Hosting;
using ZiggyCreatures.Caching.Fusion;

namespace FusionCache608.Repro;

/// <summary>
/// Per-subapp hot-key stampede generator. Repeatedly calls
/// IFusionCache.GetOrSetAsync on a small fixed pool of keys with a slow
/// factory, so every subapp + every concurrent task contends for the same
/// distributed locks. Counters are aggregated into the shared ReproStats.
/// </summary>
internal sealed class Worker : BackgroundService
{
    private readonly IFusionCache cache;
    private readonly SubAppOptions opts;
    private readonly ReproStats stats;

    public Worker(IFusionCacheProvider provider, SubAppOptions opts, ReproStats stats)
    {
        this.cache = provider.GetCache(opts.CacheName);
        this.opts = opts;
        this.stats = stats;
    }

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var tasks = new Task[this.opts.Concurrency];

        for (int i = 0; i < this.opts.Concurrency; i++)
        {
            tasks[i] = Task.Run(() => RunLoopAsync(ct), ct);
        }

        await Task.WhenAll(tasks);
    }

    private async Task RunLoopAsync(CancellationToken ct)
    {
        // Keys are SHARED across subapps so the distributed lock is contended
        // across multiplexers — that is the prod scenario behind issue #608.
        string[] keys = new string[this.opts.HotKeyCount];

        for (int i = 0; i < keys.Length; i++)
        {
            keys[i] = $"hotkey-{i:D2}";
        }

        var rng = new Random(unchecked((this.opts.AppIndex * 73856093) ^ Environment.CurrentManagedThreadId));

        while (!ct.IsCancellationRequested)
        {
            string key = keys[rng.Next(keys.Length)];
            long start = Stopwatch.GetTimestamp();
            // Per-call CTS mimics ASP.NET Core HttpContext.RequestAborted: each
            // logical "request" carries a short-lived token that fires while the
            // call may still be parked inside Medallion.BusyWaitHelper.WaitAsync.
            // That is the exact path that produces the [DL] TaskCanceledException
            // in production (issue #608).
            using var perCall = CancellationTokenSource.CreateLinkedTokenSource(ct);
            perCall.CancelAfter(this.opts.PerCallTimeoutMs);

            try
            {
                await this.cache.GetOrSetAsync<Payload>(key, async token =>
                                                        {
                                                            Interlocked.Increment(ref this.stats.FactoryRuns);
                                                            await Task.Delay(this.opts.FactoryDelayMs, token);

                                                            return new Payload(key, DateTime.UtcNow, this.opts.AppIndex);
                                                        },
                                                        token: perCall.Token);

                Interlocked.Increment(ref this.stats.GetOrSetOk);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (OperationCanceledException)
            {
                Interlocked.Increment(ref this.stats.PerCallCanceled);
            }
            catch (Exception ex)
            {
                Interlocked.Increment(ref this.stats.Exceptions);
                this.stats.RecordException(ex.GetType().Name);
            }
            finally
            {
                long end = Stopwatch.GetTimestamp();
                this.stats.RecordLatencyMs(Stopwatch.GetElapsedTime(start, end).TotalMilliseconds);
            }
        }
    }

    public sealed record Payload(string Key, DateTime CreatedUtc, int OwnerApp);
}
