using Dapper;
using Npgsql;

namespace ExchangeAggregator.Infrastructure.Repositories;

// Dapper требует класс (не record) или record с конструктором через class
public sealed class TickDto
{
    public string Ticker { get; init; } = "";
    public decimal Price { get; init; }
    public decimal Volume { get; init; }
    public DateTime Timestamp { get; init; }
    public string Source { get; init; } = "";
}

public sealed class TickQueryRepository
{
    private readonly string _connectionString;

    public TickQueryRepository(string connectionString)
    {
        _connectionString = connectionString;
    }

    public async Task<IEnumerable<TickDto>> GetLatestAsync(string ticker, int limit = 60)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        // Возвращаем в хронологическом порядке для графика
        return await conn.QueryAsync<TickDto>(
            """
            SELECT ticker, price, volume, timestamp, source
            FROM (
                SELECT ticker, price, volume, timestamp, source
                FROM raw_ticks
                WHERE ticker = @ticker
                ORDER BY timestamp DESC
                LIMIT @limit
            ) sub
            ORDER BY timestamp ASC
            """,
            new { ticker, limit });
    }
}
