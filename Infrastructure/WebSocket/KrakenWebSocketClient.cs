using ExchangeAggregator.Application.Interfaces;
using ExchangeAggregator.Domain.Models;
using Microsoft.Extensions.Logging;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;

namespace ExchangeAggregator.Infrastructure.WebSocket;

/// <summary>
/// Клиент Kraken WebSocket API v2.
/// Публичный стрим, без API ключей.
/// Документация: https://docs.kraken.com/api/docs/websocket-v2/ticker
/// 
/// Формат отличается от Binance — демонстрирует нормализацию к Tick.
/// </summary>
public sealed class KrakenWebSocketClient : IExchangeClient
{
    private readonly ILogger<KrakenWebSocketClient> _logger;
    private readonly string[] _symbols;

    private static readonly Uri KrakenUri = new("wss://ws.kraken.com/v2");
    private static readonly TimeSpan MaxReconnectDelay = TimeSpan.FromSeconds(30);

    // Маппинг Kraken символов → наши тикеры
    private static readonly Dictionary<string, string> SymbolMap = new()
    {
        ["BTC/USD"] = "BTCUSDT",
        ["ETH/USD"] = "ETHUSDT",
        ["SOL/USD"] = "SOLUSDT"
    };

    public string SourceName => "Kraken";

    public KrakenWebSocketClient(ILogger<KrakenWebSocketClient> logger, string[]? symbols = null)
    {
        _logger = logger;
        _symbols = symbols ?? ["BTC/USD", "ETH/USD", "SOL/USD"];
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
                delay = delay * 2 < MaxReconnectDelay ? delay * 2 : MaxReconnectDelay;
            }
        }

        _logger.LogInformation("[{Source}] Клиент остановлен", SourceName);
    }

    private async Task ConnectAndReceiveAsync(ChannelWriter<Tick> writer, CancellationToken ct)
    {
        using var ws = new ClientWebSocket();
        ws.Options.KeepAliveInterval = TimeSpan.FromSeconds(20);

        _logger.LogInformation("[{Source}] Подключение к {Uri}", SourceName, KrakenUri);
        await ws.ConnectAsync(KrakenUri, ct);

        // Kraken требует отправить subscribe-сообщение после подключения
        await SubscribeAsync(ws, ct);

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

    private async Task SubscribeAsync(ClientWebSocket ws, CancellationToken ct)
    {
        // Kraken v2 формат подписки
        var subscribeMsg = JsonSerializer.Serialize(new
        {
            method = "subscribe",
            @params = new
            {
                channel = "ticker",
                symbol = _symbols
            }
        });

        var bytes = Encoding.UTF8.GetBytes(subscribeMsg);
        await ws.SendAsync(bytes, WebSocketMessageType.Text, true, ct);
    }

    private Tick? ParseMessage(string json)
    {
        try
        {
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;

            // Kraken v2 формат: { "channel": "ticker", "type": "update", "data": [...] }
            if (!root.TryGetProperty("channel", out var channel) ||
                channel.GetString() != "ticker")
                return null;

            if (!root.TryGetProperty("type", out var type) ||
                type.GetString() == "subscribed") // пропускаем служебные сообщения
                return null;

            if (!root.TryGetProperty("data", out var dataArray) ||
                dataArray.GetArrayLength() == 0)
                return null;

            var data = dataArray[0];

            var krakenSymbol = data.GetProperty("symbol").GetString() ?? "";
            var price = data.GetProperty("last").GetDecimal();
            var volume = data.GetProperty("volume").GetDecimal();
            var timestamp = data.GetProperty("timestamp").GetString() ?? "";

            // Нормализуем символ: BTC/USD → BTCUSDT
            var ticker = SymbolMap.TryGetValue(krakenSymbol, out var mapped)
                ? mapped
                : krakenSymbol.Replace("/", "");

            return new Tick
            {
                Ticker = ticker,
                Price = price,
                Volume = volume,
                Timestamp = DateTimeOffset.TryParse(timestamp, out var ts)
                    ? ts
                    : DateTimeOffset.UtcNow,
                Source = SourceName
            };
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "[{Source}] Ошибка парсинга: {Json}",
                SourceName, json[..Math.Min(json.Length, 200)]);
            return null;
        }
    }
}
