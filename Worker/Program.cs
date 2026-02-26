using ExchangeAggregator.Application.Interfaces;
using ExchangeAggregator.Application.Services;
using ExchangeAggregator.Infrastructure.Repositories;
using ExchangeAggregator.Infrastructure.WebSocket;
using ExchangeAggregator.Worker;
using ExchangeAggregator.Domain.Models;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Serilog;
using System.Threading.Channels;

Log.Logger = new LoggerConfiguration()
    .MinimumLevel.Information()
    .MinimumLevel.Override("Microsoft", Serilog.Events.LogEventLevel.Warning)
    .MinimumLevel.Override("System", Serilog.Events.LogEventLevel.Warning)
    .WriteTo.Console(outputTemplate: "{Timestamp:HH:mm:ss} [{Level:u3}] {Message:lj}{NewLine}{Exception}")
    .WriteTo.File(
        path: "logs/exchange-.log",
        rollingInterval: RollingInterval.Day,
        retainedFileCountLimit: 7,
        outputTemplate: "{Timestamp:yyyy-MM-dd HH:mm:ss} [{Level:u3}] {Message:lj}{NewLine}{Exception}")
    .CreateLogger();

try
{
    // Используем WebApplication вместо Host чтобы добавить API + статику
    var builder = WebApplication.CreateBuilder(args);

    builder.Logging.ClearProviders();
    builder.Services.AddSerilog();

    var config = builder.Configuration;

    // --- Channel ---
    var channel = Channel.CreateBounded<Tick>(new BoundedChannelOptions(5000)
    {
        FullMode = BoundedChannelFullMode.Wait,
        SingleWriter = false,
        SingleReader = true
    });

    builder.Services.AddSingleton(channel.Reader);
    builder.Services.AddSingleton(channel.Writer);

    // --- Репозиторий ---
    var connString = config.GetConnectionString("Postgres")
        ?? "Host=localhost;Port=5432;Database=exchange_db;Username=exchange;Password=exchange123";

    builder.Services.AddSingleton<ITickRepository>(sp =>
        new TickRepository(connString, sp.GetRequiredService<ILogger<TickRepository>>()));

    builder.Services.AddSingleton<TickQueryRepository>(sp =>
        new TickQueryRepository(connString));

    // --- Сервисы ---
    builder.Services.AddSingleton<DeduplicationService>();
    builder.Services.AddSingleton<MetricsService>();

    // --- Три биржи ---
    builder.Services.AddSingleton<IExchangeClient>(sp =>
        new BinanceWebSocketClient(
            sp.GetRequiredService<ILogger<BinanceWebSocketClient>>(),
            symbols: ["btcusdt", "ethusdt", "solusdt"]));

    builder.Services.AddSingleton<IExchangeClient>(sp =>
        new KrakenWebSocketClient(
            sp.GetRequiredService<ILogger<KrakenWebSocketClient>>()));

    builder.Services.AddSingleton<IExchangeClient>(sp =>
        new BybitWebSocketClient(
            sp.GetRequiredService<ILogger<BybitWebSocketClient>>()));

    // --- Background сервисы ---
    builder.Services.AddHostedService<ExchangeCollectorService>();
    builder.Services.AddHostedService<TickProcessorService>();
    builder.Services.AddHostedService<MetricsLoggerService>();

    var app = builder.Build();

    // Раздаём статику из wwwroot (index.html)
    app.UseDefaultFiles();
    app.UseStaticFiles();

    // --- API endpoints ---

    // GET /api/metrics — текущие метрики
    app.MapGet("/api/metrics", (MetricsService metrics, IEnumerable<IExchangeClient> clients) =>
    {
        var snapshot = metrics.GetSnapshot();
        return Results.Ok(snapshot);
    });

    // GET /api/ticks/{ticker}?limit=60 — последние тики
    app.MapGet("/api/ticks/{ticker}", async (string ticker, TickQueryRepository repo, int limit = 60) =>
    {
        var ticks = await repo.GetLatestAsync(ticker.ToUpper(), limit);
        return Results.Ok(ticks);
    });

    Log.Information("Запуск ExchangeAggregator — 3 источника: Binance, Kraken, Bybit");
    Log.Information("Дашборд доступен по адресу: http://localhost:5000");

    await app.RunAsync();
}
catch (Exception ex)
{
    Log.Fatal(ex, "Приложение упало при запуске");
}
finally
{
    Log.CloseAndFlush();
}
