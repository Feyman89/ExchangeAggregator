using Dapper;
using ExchangeAggregator.Application.Interfaces;
using ExchangeAggregator.Domain.Models;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace ExchangeAggregator.Infrastructure.Repositories;

public sealed class TickRepository : ITickRepository
{
    private readonly string _connectionString;
    private readonly ILogger<TickRepository> _logger;

    public TickRepository(string connectionString, ILogger<TickRepository> logger)
    {
        _connectionString = connectionString;
        _logger = logger;
    }

    public async Task InsertBatchAsync(IReadOnlyList<Tick> ticks, CancellationToken ct = default)
    {
        if (ticks.Count == 0) return;

        try
        {
            await using var conn = new NpgsqlConnection(_connectionString);
            await conn.OpenAsync(ct);

            // COPY — самый быстрый способ batch-вставки в PostgreSQL
            await using var writer = await conn.BeginBinaryImportAsync(
                "COPY raw_ticks (ticker, price, volume, timestamp, source) FROM STDIN (FORMAT BINARY)", ct);

            foreach (var tick in ticks)
            {
                await writer.StartRowAsync(ct);
                await writer.WriteAsync(tick.Ticker, NpgsqlTypes.NpgsqlDbType.Varchar, ct);
                await writer.WriteAsync(tick.Price, NpgsqlTypes.NpgsqlDbType.Numeric, ct);
                await writer.WriteAsync(tick.Volume, NpgsqlTypes.NpgsqlDbType.Numeric, ct);
                await writer.WriteAsync(tick.Timestamp, NpgsqlTypes.NpgsqlDbType.TimestampTz, ct);
                await writer.WriteAsync(tick.Source, NpgsqlTypes.NpgsqlDbType.Varchar, ct);
            }

            await writer.CompleteAsync(ct);

            _logger.LogDebug("Сохранено {Count} тиков в БД", ticks.Count);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Ошибка при сохранении батча из {Count} тиков", ticks.Count);
            throw;
        }
    }
}
