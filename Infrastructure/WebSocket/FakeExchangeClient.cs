using ExchangeAggregator.Application.Interfaces;
using ExchangeAggregator.Domain.Models;
using Microsoft.Extensions.Logging;
using System.Threading.Channels;

namespace ExchangeAggregator.Infrastructure.WebSocket;

/// <summary>
/// Фейковый клиент биржи для тестирования пайплайна без реального подключения.
/// Генерирует ~50 тиков/сек.
/// </summary>
public sealed class FakeExchangeClient : IExchangeClient
{
    private readonly ILogger<FakeExchangeClient> _logger;
    private static readonly string[] Tickers = ["BTCUSDT", "ETHUSDT", "SOLUSDT"];
    private readonly Random _rng = new();

    public string SourceName { get; }

    public FakeExchangeClient(string sourceName, ILogger<FakeExchangeClient> logger)
    {
        SourceName = sourceName;
        _logger = logger;
    }

    public async Task RunAsync(ChannelWriter<Tick> writer, CancellationToken ct)
    {
        _logger.LogInformation("[{Source}] Фейковый клиент запущен", SourceName);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                var ticker = Tickers[_rng.Next(Tickers.Length)];
                var tick = new Tick
                {
                    Ticker = ticker,
                    Price = GetFakePrice(ticker),
                    Volume = Math.Round((decimal)(_rng.NextDouble() * 10), 4),
                    Timestamp = DateTimeOffset.UtcNow,
                    Source = SourceName
                };

                await writer.WriteAsync(tick, ct);

                // ~50 тиков/сек
                await Task.Delay(20, ct);
            }
        }
        catch (OperationCanceledException)
        {
            // нормальное завершение
        }
        finally
        {
            _logger.LogInformation("[{Source}] Фейковый клиент остановлен", SourceName);
        }
    }

    private decimal GetFakePrice(string ticker) => ticker switch
    {
        "BTCUSDT" => Math.Round(65000 + (decimal)(_rng.NextDouble() * 1000 - 500), 2),
        "ETHUSDT" => Math.Round(3500 + (decimal)(_rng.NextDouble() * 100 - 50), 2),
        "SOLUSDT" => Math.Round(150 + (decimal)(_rng.NextDouble() * 10 - 5), 2),
        _ => Math.Round((decimal)(_rng.NextDouble() * 100), 2)
    };
}
