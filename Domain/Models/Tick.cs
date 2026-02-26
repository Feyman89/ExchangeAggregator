namespace ExchangeAggregator.Domain.Models;

public sealed class Tick
{
    public string Ticker { get; init; } = string.Empty;
    public decimal Price { get; init; }
    public decimal Volume { get; init; }
    public DateTimeOffset Timestamp { get; init; }
    public string Source { get; init; } = string.Empty;

    // Ключ для дедупликации
    public string DeduplicationKey => $"{Source}:{Ticker}:{Timestamp.ToUnixTimeMilliseconds()}:{Price}";
}
