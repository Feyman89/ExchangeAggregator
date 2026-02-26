using ExchangeAggregator.Application.Interfaces;
using ExchangeAggregator.Application.Services;
using ExchangeAggregator.Domain.Models;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Threading.Channels;

namespace ExchangeAggregator.Worker;

/// <summary>
/// Читает тики из Channel, дедуплицирует и сохраняет батчами в БД.
/// </summary>
public sealed class TickProcessorService : BackgroundService
{
    private readonly ChannelReader<Tick> _reader;
    private readonly ITickRepository _repository;
    private readonly DeduplicationService _deduplication;
    private readonly MetricsService _metrics;
    private readonly ILogger<TickProcessorService> _logger;

    private const int BatchSize = 100;
    private static readonly TimeSpan FlushInterval = TimeSpan.FromMilliseconds(500);

    public TickProcessorService(
        ChannelReader<Tick> reader,
        ITickRepository repository,
        DeduplicationService deduplication,
        MetricsService metrics,
        ILogger<TickProcessorService> logger)
    {
        _reader = reader;
        _repository = repository;
        _deduplication = deduplication;
        _metrics = metrics;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("TickProcessor запущен");
        var batch = new List<Tick>(BatchSize);
        var lastFlush = DateTimeOffset.UtcNow;

        await foreach (var tick in _reader.ReadAllAsync(stoppingToken))
        {
            _metrics.TickReceived(tick.Source);

            if (!_deduplication.IsUnique(tick))
            {
                _metrics.TickDuplicate();
                continue;
            }

            batch.Add(tick);

            var shouldFlush = batch.Count >= BatchSize ||
                              DateTimeOffset.UtcNow - lastFlush > FlushInterval;

            if (shouldFlush)
            {
                await FlushBatchAsync(batch, stoppingToken);
                lastFlush = DateTimeOffset.UtcNow;
            }
        }

        // Сохраняем остаток при shutdown
        if (batch.Count > 0)
            await FlushBatchAsync(batch, CancellationToken.None);

        _logger.LogInformation("TickProcessor остановлен");
    }

    private async Task FlushBatchAsync(List<Tick> batch, CancellationToken ct)
    {
        try
        {
            await _repository.InsertBatchAsync(batch, ct);
            foreach (var _ in batch) _metrics.TickProcessed();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Ошибка сохранения батча из {Count} тиков", batch.Count);
            _metrics.Error();
        }
        finally
        {
            batch.Clear();
        }
    }
}
