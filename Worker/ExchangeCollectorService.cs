using ExchangeAggregator.Application.Interfaces;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Threading.Channels;
using ExchangeAggregator.Domain.Models;

namespace ExchangeAggregator.Worker;

/// <summary>
/// Запускает всех зарегистрированных IExchangeClient параллельно.
/// Все клиенты пишут в один общий Channel.
/// </summary>
public sealed class ExchangeCollectorService : BackgroundService
{
    private readonly IEnumerable<IExchangeClient> _clients;
    private readonly ChannelWriter<Tick> _writer;
    private readonly ILogger<ExchangeCollectorService> _logger;

    public ExchangeCollectorService(
        IEnumerable<IExchangeClient> clients,
        ChannelWriter<Tick> writer,
        ILogger<ExchangeCollectorService> logger)
    {
        _clients = clients;
        _writer = writer;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Запускаем {Count} клиентов бирж", _clients.Count());

        var tasks = _clients
            .Select(client => RunClientAsync(client, stoppingToken))
            .ToList();

        await Task.WhenAll(tasks);

        _writer.TryComplete();
        _logger.LogInformation("Все клиенты остановлены");
    }

    private async Task RunClientAsync(IExchangeClient client, CancellationToken ct)
    {
        _logger.LogInformation("[{Source}] Клиент стартует", client.SourceName);
        try
        {
            await client.RunAsync(_writer, ct);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Source}] Клиент завершился с ошибкой", client.SourceName);
        }
    }
}
