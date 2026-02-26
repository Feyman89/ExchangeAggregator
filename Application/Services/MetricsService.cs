using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;
using System.Threading;

namespace ExchangeAggregator.Application.Services;

public sealed record MetricsSnapshot(
    long Received,
    long Processed,
    long Duplicates,
    long Errors,
    Dictionary<string, SourceStats> Sources);

public sealed record SourceStats(long Count);

public sealed class MetricsService
{
    private readonly ILogger<MetricsService> _logger;
    private long _totalReceived;
    private long _totalProcessed;
    private long _totalDuplicates;
    private long _totalErrors;

    private readonly ConcurrentDictionary<string, long> _sourceCounts = new();

    public MetricsService(ILogger<MetricsService> logger)
    {
        _logger = logger;
    }

    public void TickReceived(string source = "")
    {
        Interlocked.Increment(ref _totalReceived);
        if (!string.IsNullOrEmpty(source))
            _sourceCounts.AddOrUpdate(source, 1, (_, v) => v + 1);
    }

    public void TickReceived() => TickReceived("");
    public void TickProcessed() => Interlocked.Increment(ref _totalProcessed);
    public void TickDuplicate() => Interlocked.Increment(ref _totalDuplicates);
    public void Error() => Interlocked.Increment(ref _totalErrors);

    public MetricsSnapshot GetSnapshot()
    {
        var sources = _sourceCounts.ToDictionary(
            kv => kv.Key,
            kv => new SourceStats(kv.Value));

        return new MetricsSnapshot(
            Received:   Interlocked.Read(ref _totalReceived),
            Processed:  Interlocked.Read(ref _totalProcessed),
            Duplicates: Interlocked.Read(ref _totalDuplicates),
            Errors:     Interlocked.Read(ref _totalErrors),
            Sources:    sources);
    }

    public void LogSnapshot()
    {
        var s = GetSnapshot();
        _logger.LogInformation(
            "[Метрики] Получено: {Received} | Обработано: {Processed} | Дубликаты: {Dupes} | Ошибки: {Errors}",
            s.Received, s.Processed, s.Duplicates, s.Errors);
    }
}
