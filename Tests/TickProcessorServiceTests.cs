using ExchangeAggregator.Application.Interfaces;
using ExchangeAggregator.Application.Services;
using ExchangeAggregator.Domain.Models;
using ExchangeAggregator.Worker;
using Microsoft.Extensions.Logging.Abstractions;
using System.Threading.Channels;
using Xunit;

namespace ExchangeAggregator.Tests;

public sealed class TickProcessorServiceTests
{
    private static Tick MakeTick(string source = "Test") => new()
    {
        Ticker = "BTCUSDT",
        Price = 65000m,
        Volume = 1m,
        Timestamp = DateTimeOffset.UtcNow,
        Source = source
    };

    [Fact]
    public async Task ProcessorSavesUniqueTicks()
    {
        var repo = new FakeTickRepository();
        var channel = Channel.CreateUnbounded<Tick>();
        var dedup = new DeduplicationService(NullLogger<DeduplicationService>.Instance);
        var metrics = new MetricsService(NullLogger<MetricsService>.Instance);

        var processor = new TickProcessorService(
            channel.Reader, repo, dedup, metrics,
            NullLogger<TickProcessorService>.Instance);

        var cts = new CancellationTokenSource();

        // Пишем 5 уникальных тиков
        for (int i = 0; i < 5; i++)
        {
            var tick = new Tick
            {
                Ticker = "BTCUSDT",
                Price = 65000m + i,
                Volume = 1m,
                Timestamp = DateTimeOffset.UtcNow.AddMilliseconds(i),
                Source = "Test"
            };
            await channel.Writer.WriteAsync(tick);
        }

        channel.Writer.Complete();

        await processor.StartAsync(cts.Token);
        await processor.ExecuteTask!;

        Assert.Equal(5, repo.TotalInserted);
    }

    [Fact]
    public async Task ProcessorFiltersDuplicates()
    {
        var repo = new FakeTickRepository();
        var channel = Channel.CreateUnbounded<Tick>();
        var dedup = new DeduplicationService(NullLogger<DeduplicationService>.Instance);
        var metrics = new MetricsService(NullLogger<MetricsService>.Instance);

        var processor = new TickProcessorService(
            channel.Reader, repo, dedup, metrics,
            NullLogger<TickProcessorService>.Instance);

        var ts = DateTimeOffset.UtcNow;
        var tick = new Tick { Ticker = "BTCUSDT", Price = 65000m, Volume = 1m, Timestamp = ts, Source = "Test" };

        // Один и тот же тик 3 раза
        await channel.Writer.WriteAsync(tick);
        await channel.Writer.WriteAsync(tick);
        await channel.Writer.WriteAsync(tick);
        channel.Writer.Complete();

        var cts = new CancellationTokenSource();
        await processor.StartAsync(cts.Token);
        await processor.ExecuteTask!;

        Assert.Equal(1, repo.TotalInserted);
    }

    // Fake реализация репозитория для тестов
    private sealed class FakeTickRepository : ITickRepository
    {
        public int TotalInserted { get; private set; }

        public Task InsertBatchAsync(IReadOnlyList<Tick> ticks, CancellationToken ct = default)
        {
            TotalInserted += ticks.Count;
            return Task.CompletedTask;
        }
    }
}
