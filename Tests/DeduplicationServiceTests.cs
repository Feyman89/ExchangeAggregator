using ExchangeAggregator.Application.Services;
using ExchangeAggregator.Domain.Models;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace ExchangeAggregator.Tests;

public sealed class DeduplicationServiceTests
{
    private readonly DeduplicationService _sut = new(
        NullLogger<DeduplicationService>.Instance,
        window: TimeSpan.FromSeconds(2));

    private static Tick MakeTick(string ticker, decimal price, DateTimeOffset? ts = null) => new()
    {
        Ticker = ticker,
        Price = price,
        Volume = 1m,
        Timestamp = ts ?? DateTimeOffset.UtcNow,
        Source = "Test"
    };

    [Fact]
    public void UniqueTickIsAccepted()
    {
        var tick = MakeTick("BTCUSDT", 65000m);
        Assert.True(_sut.IsUnique(tick));
    }

    [Fact]
    public void DuplicateTickIsRejected()
    {
        var ts = DateTimeOffset.UtcNow;
        var tick1 = MakeTick("BTCUSDT", 65000m, ts);
        var tick2 = MakeTick("BTCUSDT", 65000m, ts); // тот же ключ

        Assert.True(_sut.IsUnique(tick1));
        Assert.False(_sut.IsUnique(tick2));
    }

    [Fact]
    public void DifferentPriceIsNotDuplicate()
    {
        var ts = DateTimeOffset.UtcNow;
        var tick1 = MakeTick("BTCUSDT", 65000m, ts);
        var tick2 = MakeTick("BTCUSDT", 65001m, ts); // другая цена → другой ключ

        Assert.True(_sut.IsUnique(tick1));
        Assert.True(_sut.IsUnique(tick2));
    }

    [Fact]
    public void DifferentSourceIsNotDuplicate()
    {
        var ts = DateTimeOffset.UtcNow;
        var tick1 = new Tick { Ticker = "BTCUSDT", Price = 65000m, Volume = 1m, Timestamp = ts, Source = "Binance" };
        var tick2 = new Tick { Ticker = "BTCUSDT", Price = 65000m, Volume = 1m, Timestamp = ts, Source = "Kraken" };

        Assert.True(_sut.IsUnique(tick1));
        Assert.True(_sut.IsUnique(tick2));
    }

    [Fact]
    public async Task ExpiredKeyIsAcceptedAgain()
    {
        var ts = DateTimeOffset.UtcNow;
        var tick = MakeTick("BTCUSDT", 65000m, ts);

        Assert.True(_sut.IsUnique(tick));

        // Ждём истечения окна (2 сек + запас)
        await Task.Delay(TimeSpan.FromSeconds(3));

        // После истечения окна тот же тик должен пройти
        Assert.True(_sut.IsUnique(tick));
    }

    [Fact]
    public void MultipleTicksWithDifferentTimestampsAllUnique()
    {
        var baseTime = DateTimeOffset.UtcNow;

        for (int i = 0; i < 10; i++)
        {
            var tick = MakeTick("ETHUSDT", 3500m, baseTime.AddMilliseconds(i * 100));
            Assert.True(_sut.IsUnique(tick));
        }
    }
}
