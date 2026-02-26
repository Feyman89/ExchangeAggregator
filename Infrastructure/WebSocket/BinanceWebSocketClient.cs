using ExchangeAggregator.Application.Interfaces;
using ExchangeAggregator.Domain.Models;
using Microsoft.Extensions.Logging;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;

namespace ExchangeAggregator.Infrastructure.WebSocket;

/// <summary>
/// Клиент Binance WebSocket Stream.
/// Подписывается на публичный ticker stream — без API ключей.
/// Документация: https://binance-docs.github.io/apidocs/spot/en/#individual-symbol-mini-ticker-stream
/// </summary>
public sealed class BinanceWebSocketClient : IExchangeClient
{
    private readonly ILogger<BinanceWebSocketClient> _logger;
    private readonly string[] _symbols;

    // Максимальная задержка переподключения
    private static readonly TimeSpan MaxReconnectDelay = TimeSpan.FromSeconds(30);

    public string SourceName => "Binance";

    public BinanceWebSocketClient(ILogger<BinanceWebSocketClient> logger, string[]? symbols = null)
    {
        _logger = logger;
        _symbols = symbols ?? ["btcusdt", "ethusdt", "solusdt"];
    }

    public async Task RunAsync(ChannelWriter<Tick> writer, CancellationToken ct)
    {
        var delay = TimeSpan.FromSeconds(1);

        while (!ct.IsCancellationRequested)
        {
            try
            {
                await ConnectAndReceiveAsync(writer, ct);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "[{Source}] Обрыв соединения. Переподключение через {Delay}s...",
                    SourceName, delay.TotalSeconds);

                await Task.Delay(delay, ct);

                // Экспоненциальный backoff
                delay = delay * 2 < MaxReconnectDelay ? delay * 2 : MaxReconnectDelay;
            }
        }

        _logger.LogInformation("[{Source}] Клиент остановлен", SourceName);
    }

    private async Task ConnectAndReceiveAsync(ChannelWriter<Tick> writer, CancellationToken ct)
    {
        // Комбинированный stream: btcusdt@miniTicker/ethusdt@miniTicker/...
        var streams = string.Join("/", _symbols.Select(s => $"{s}@miniTicker"));
        var uri = new Uri($"wss://stream.binance.com:9443/stream?streams={streams}");

        using var ws = new ClientWebSocket();
        ws.Options.KeepAliveInterval = TimeSpan.FromSeconds(20);

        _logger.LogInformation("[{Source}] Подключение к {Uri}", SourceName, uri);
        await ws.ConnectAsync(uri, ct);
        _logger.LogInformation("[{Source}] Подключён. Слушаем {Symbols}", SourceName, string.Join(", ", _symbols));

        var buffer = new byte[4096];
        var messageBuffer = new StringBuilder();

        while (ws.State == WebSocketState.Open && !ct.IsCancellationRequested)
        {
            messageBuffer.Clear();
            WebSocketReceiveResult result;

            do
            {
                result = await ws.ReceiveAsync(buffer, ct);

                if (result.MessageType == WebSocketMessageType.Close)
                {
                    _logger.LogWarning("[{Source}] Сервер закрыл соединение", SourceName);
                    return;
                }

                messageBuffer.Append(Encoding.UTF8.GetString(buffer, 0, result.Count));
            }
            while (!result.EndOfMessage);

            var tick = ParseMessage(messageBuffer.ToString());
            if (tick is not null)
                await writer.WriteAsync(tick, ct);
        }
    }

    private Tick? ParseMessage(string json)
    {
        try
        {
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;

            // Binance combined stream format: { "stream": "btcusdt@miniTicker", "data": { ... } }
            if (!root.TryGetProperty("data", out var data))
                return null;

            // miniTicker fields: s=symbol, c=close(price), v=volume, E=event time
            var symbol = data.GetProperty("s").GetString() ?? "";
            var priceStr = data.GetProperty("c").GetString() ?? "0";
            var volumeStr = data.GetProperty("v").GetString() ?? "0";
            var eventTime = data.GetProperty("E").GetInt64();

            return new Tick
            {
                Ticker = symbol,
                Price = decimal.Parse(priceStr, System.Globalization.CultureInfo.InvariantCulture),
                Volume = decimal.Parse(volumeStr, System.Globalization.CultureInfo.InvariantCulture),
                Timestamp = DateTimeOffset.FromUnixTimeMilliseconds(eventTime),
                Source = SourceName
            };
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "[{Source}] Ошибка парсинга: {Json}", SourceName, json[..Math.Min(json.Length, 200)]);
            return null;
        }
    }
}
