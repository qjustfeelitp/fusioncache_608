using Microsoft.Extensions.Caching.StackExchangeRedis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using ZiggyCreatures.Caching.Fusion;
using ZiggyCreatures.Caching.Fusion.Backplane.StackExchangeRedis;
using ZiggyCreatures.Caching.Fusion.Locking.Distributed;
using ZiggyCreatures.Caching.Fusion.Locking.Distributed.Redis;

namespace FusionCache608.Repro;

/// <summary>
/// Builds one IHost per simulated "subapp". Each host owns its own
/// ConnectionMultiplexer and its own named FusionCache with a unique
/// InstanceName/prefix. The distributed locker is conditionally registered.
/// See https://github.com/ZiggyCreatures/FusionCache/issues/608.
/// </summary>
internal static class SubAppHost
{
    public static IHost Build(SubAppOptions opts)
    {
        var builder = Host.CreateApplicationBuilder();

        builder.Logging.ClearProviders();

        // Keep Error level on for FusionCache so the [DL] log line surfaces;
        // mute everything else unless --verbose.
        if (opts.VerboseLogging)
        {
            builder.Logging.AddSimpleConsole(o =>
            {
                o.SingleLine = true;
                o.IncludeScopes = false;
                o.TimestampFormat = "HH:mm:ss.fff ";
            });

            builder.Logging.SetMinimumLevel(LogLevel.Warning);
        }
        else
        {
            builder.Logging.SetMinimumLevel(LogLevel.Error);
        }

        builder.Logging.AddFilter("ZiggyCreatures.Caching.Fusion", LogLevel.Error);
        builder.Logging.AddProvider(new DlCaptureLoggerProvider(opts.Stats));

        var services = builder.Services;

        // One ConnectionMultiplexer per host.
        services.TryAddSingleton<IConnectionMultiplexer>(_ =>
        {
            var mux = ConnectionMultiplexer.Connect(opts.RedisConnectionString, options =>
            {
                options.AsyncTimeout = opts.AsyncTimeoutMs;
                options.SyncTimeout = opts.SyncTimeoutMs;
                options.ConnectRetry = opts.ConnectRetry;
                options.ConnectTimeout = opts.ConnectTimeoutMs;
                options.AbortOnConnectFail = false;
                options.ClientName = opts.InstanceName.TrimEnd(':');
            });

            return mux;
        });

        // PostConfigure all three Redis-bound option types so they reuse the per-host multiplexer.
        services.TryAddSingleton<IPostConfigureOptions<RedisCacheOptions>, PostConfigureRedisCacheOptions>();
        services.TryAddSingleton<IPostConfigureOptions<RedisBackplaneOptions>, PostConfigureRedisBackplaneOptions>();
        services.TryAddSingleton<IPostConfigureOptions<RedisDistributedLockerOptions>, PostConfigureRedisDistributedLockerOptions>();

        services.AddStackExchangeRedisCache(o => o.InstanceName = opts.InstanceName)
                .AddFusionCacheStackExchangeRedisBackplane();

        if (opts.EnableDistributedLocker)
        {
            services.AddSingleton<IFusionCacheDistributedLocker, RedisDistributedLocker>();
        }

        var stats = opts.Stats;

        var fcb = services.AddFusionCache(opts.CacheName)
                          .WithCacheKeyPrefixByCacheName()
                          .WithPostSetup((_, c) =>
                           {
                               c.Events.FailSafeActivate += (_, _) => Interlocked.Increment(ref stats.EvtFailSafeActivate);
                               c.Events.FactorySyntheticTimeout += (_, _) => Interlocked.Increment(ref stats.EvtFactorySyntheticTimeout);
                               c.Events.FactoryError += (_, _) => Interlocked.Increment(ref stats.EvtFactoryError);
                               c.Events.BackgroundFactoryError += (_, _) => Interlocked.Increment(ref stats.EvtFactoryBackgroundError);
                               c.Events.Distributed.CircuitBreakerChange += (_, _) => Interlocked.Increment(ref stats.EvtDistributedError);
                               c.Events.Backplane.CircuitBreakerChange += (_, _) => Interlocked.Increment(ref stats.EvtBackplaneError);
                           })
                          .WithOptions(o =>
                           {
                               o.EnableAutoRecovery = true;
                               o.DistributedCacheKeyModifierMode = CacheKeyModifierMode.None;
                               o.DistributedCacheCircuitBreakerDuration = TimeSpan.FromSeconds(2);
                           })
                          .WithSystemTextJsonSerializer()
                          .WithDefaultEntryOptions(o =>
                           {
                               var distributed = TimeSpan.FromSeconds(opts.CacheDurationSeconds);
                               o.Duration = distributed * opts.MemoryCoefficient;
                               o.IsFailSafeEnabled = true;
                               o.FailSafeMaxDuration = o.Duration + TimeSpan.FromMinutes(10);
                               o.FailSafeThrottleDuration = TimeSpan.FromSeconds(30);

                               o.FactorySoftTimeout = TimeSpan.FromSeconds(opts.FactorySoftTimeoutSeconds);
                               o.FactoryHardTimeout = TimeSpan.FromSeconds(opts.FactoryHardTimeoutSeconds);

                               o.JitterMaxDuration = TimeSpan.Zero;
                               o.EagerRefreshThreshold = null;

                               o.AllowBackgroundDistributedCacheOperations = true;
                               o.DistributedCacheDuration = distributed;
                               o.DistributedCacheFailSafeMaxDuration = o.DistributedCacheDuration + TimeSpan.FromMinutes(10);
                               o.DistributedCacheSoftTimeout = TimeSpan.FromSeconds(opts.DistributedSoftTimeoutSeconds);
                               o.DistributedCacheHardTimeout = TimeSpan.FromSeconds(opts.DistributedHardTimeoutSeconds);
                           })
                          .WithRegisteredDistributedCache()
                          .WithRegisteredBackplane();

        if (opts.EnableDistributedLocker)
        {
            fcb.WithRegisteredDistributedLocker();
        }

        services.AddSingleton(opts);
        services.AddSingleton(opts.Stats);
        services.AddHostedService<Worker>();

        return builder.Build();
    }

    private sealed class PostConfigureRedisCacheOptions(IConnectionMultiplexer mux)
        : IPostConfigureOptions<RedisCacheOptions>
    {
        public void PostConfigure(string? name, RedisCacheOptions options)
        {
            options.ConnectionMultiplexerFactory = () => Task.FromResult(mux);
        }
    }

    private sealed class PostConfigureRedisBackplaneOptions(IConnectionMultiplexer mux)
        : IPostConfigureOptions<RedisBackplaneOptions>
    {
        public void PostConfigure(string? name, RedisBackplaneOptions options)
        {
            options.ConnectionMultiplexerFactory = () => Task.FromResult(mux);
        }
    }

    private sealed class PostConfigureRedisDistributedLockerOptions(IConnectionMultiplexer mux)
        : IPostConfigureOptions<RedisDistributedLockerOptions>
    {
        public void PostConfigure(string? name, RedisDistributedLockerOptions options)
        {
            options.ConnectionMultiplexerFactory = () => Task.FromResult(mux);
        }
    }
}

/// <summary>
/// Captures the FusionCache log line
/// "[DL] acquiring the DISTRIBUTED LOCK has thrown an exception" (issue #608)
/// and increments shared counters. Stores up to 3 full samples (message + stack)
/// for the final report.
/// </summary>
internal sealed class DlCaptureLoggerProvider(ReproStats stats) : ILoggerProvider
{
    public ILogger CreateLogger(string categoryName)
    {
        return new DlCaptureLogger(stats, categoryName);
    }

    public void Dispose()
    { }

    private sealed class DlCaptureLogger(ReproStats stats, string category) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
        {
            return null;
        }

        public bool IsEnabled(LogLevel logLevel)
        {
            return logLevel >= LogLevel.Error;
        }

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state,
                                Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel < LogLevel.Error)
            {
                return;
            }

            string msg = formatter(state, exception);

            if (!msg.Contains("[DL] acquiring the DISTRIBUTED LOCK", StringComparison.Ordinal))
            {
                return;
            }

            Interlocked.Increment(ref stats.DlAcquireExceptions);

            if (exception is OperationCanceledException)
            {
                Interlocked.Increment(ref stats.DlAcquireTaskCanceled);
            }

            stats.RecordDlSample($"[{category}] {msg}\n{exception}");
        }
    }
}
