using ExchangeAggregator.Application.Services;
using Microsoft.Extensions.Hosting;

namespace ExchangeAggregator.Worker;

/// <summary>
/// Периодически выводит метрики в лог.
/// </summary>
public sealed class MetricsLoggerService : BackgroundService
{
    private readonly MetricsService _metrics;
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(10);

    public MetricsLoggerService(MetricsService metrics)
    {
        _metrics = metrics;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            await Task.Delay(Interval, stoppingToken);
            _metrics.LogSnapshot();
        }
    }
}
