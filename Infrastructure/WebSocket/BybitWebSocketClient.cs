using ExchangeAggregator.Application.Interfaces;
using ExchangeAggregator.Domain.Models;
using Microsoft.Extensions.Logging;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;

namespace ExchangeAggregator.Infrastructure.WebSocket;

/// <summary>
/// Клиент Bybit WebSocket API v5.
/// Публичный стрим, без API ключей.
/// Документация: https://bybit-exchange.github.io/docs/v5/websocket/public/ticker
/// </summary>
public sealed class BybitWebSocketClient : IExchangeClient
{
    private readonly ILogger<BybitWebSocketClient> _logger;
    private readonly string[] _symbols;

    private static readonly Uri BybitUri = new("wss://stream.bybit.com/v5/public/spot");
    private static readonly TimeSpan MaxReconnectDelay = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan PingInterval = TimeSpan.FromSeconds(20);

    public string SourceName => "Bybit";

    public BybitWebSocketClient(ILogger<BybitWebSocketClient> logger, string[]? symbols = null)
    {
        _logger = logger;
        // Bybit использует тот же формат что и Binance: BTCUSDT
        _symbols = symbols ?? ["BTCUSDT", "ETHUSDT", "SOLUSDT"];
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

        _logger.LogInformation("[{Source}] Подключение...", SourceName);
        await ws.ConnectAsync(BybitUri, ct);
        _logger.LogInformation("[{Source}] Подключён. Подписываемся на {Symbols}", SourceName, string.Join(", ", _symbols));

        await SubscribeAsync(ws, ct);

        // Bybit требует периодический ping иначе закрывает соединение
        using var pingTimer = new PeriodicTimer(PingInterval);
        var pingTask = SendPingsAsync(ws, pingTimer, ct);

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

        await pingTask;
    }

    private async Task SubscribeAsync(ClientWebSocket ws, CancellationToken ct)
    {
        // Bybit subscription format: { "op": "subscribe", "args": ["tickers.BTCUSDT", ...] }
        var args = _symbols.Select(s => $"tickers.{s}").ToArray();

        var subscribeMsg = JsonSerializer.Serialize(new
        {
            op = "subscribe",
            args
        });

        var bytes = Encoding.UTF8.GetBytes(subscribeMsg);
        await ws.SendAsync(bytes, WebSocketMessageType.Text, true, ct);
    }

    private async Task SendPingsAsync(ClientWebSocket ws, PeriodicTimer timer, CancellationToken ct)
    {
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                if (ws.State != WebSocketState.Open) break;

                var ping = Encoding.UTF8.GetBytes("{\"op\":\"ping\"}");
                await ws.SendAsync(ping, WebSocketMessageType.Text, true, ct);
                _logger.LogDebug("[{Source}] Ping отправлен", SourceName);
            }
        }
        catch (OperationCanceledException) { }
    }

    private Tick? ParseMessage(string json)
    {
        try
        {
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;

            // Пропускаем служебные сообщения (pong, subscribe confirmation)
            if (root.TryGetProperty("op", out _)) return null;
            if (!root.TryGetProperty("topic", out var topic)) return null;
            if (!topic.GetString()!.StartsWith("tickers.")) return null;

            if (!root.TryGetProperty("data", out var data)) return null;

            var symbol = data.GetProperty("symbol").GetString() ?? "";
            var priceStr = data.GetProperty("lastPrice").GetString() ?? "0";
            var volumeStr = data.GetProperty("volume24h").GetString() ?? "0";

            // Bybit даёт timestamp в миллисекундах
            var ts = root.TryGetProperty("ts", out var tsProp)
                ? DateTimeOffset.FromUnixTimeMilliseconds(tsProp.GetInt64())
                : DateTimeOffset.UtcNow;

            return new Tick
            {
                Ticker = symbol,
                Price = decimal.Parse(priceStr, System.Globalization.CultureInfo.InvariantCulture),
                Volume = decimal.Parse(volumeStr, System.Globalization.CultureInfo.InvariantCulture),
                Timestamp = ts,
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
