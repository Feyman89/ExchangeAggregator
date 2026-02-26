using ExchangeAggregator.Domain.Models;

namespace ExchangeAggregator.Application.Interfaces;

public interface ITickRepository
{
    Task InsertBatchAsync(IReadOnlyList<Tick> ticks, CancellationToken ct = default);
}
