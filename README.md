# Exchange Aggregator

Система агрегации и обработки ценовых данных с биржевых торгов в реальном времени.

## Архитектура

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   Binance   │     │    Kraken   │     │    Bybit    │
│  WebSocket  │     │  WebSocket  │     │  WebSocket  │
└──────┬──────┘     └──────┬──────┘     └──────┬──────┘
       │                   │                   │
       └───────────────────┼───────────────────┘
                           ▼
                  ┌─────────────────┐
                  │  Bounded Channel │  (буфер 5000 тиков)
                  └────────┬────────┘
                           ▼
                  ┌─────────────────┐
                  │  TickProcessor  │  дедупликация + batch insert
                  └────────┬────────┘
                           ▼
                  ┌─────────────────┐
                  │   PostgreSQL    │  raw_ticks
                  └─────────────────┘
                           ▲
                  ┌─────────────────┐
                  │   Minimal API   │  /api/ticks, /api/metrics
                  └────────┬────────┘
                           ▼
                  ┌─────────────────┐
                  │  Web Dashboard  │  http://localhost:5000
                  └─────────────────┘
```

## Структура проекта

```
ExchangeAggregator/
├── Domain/                         # Модели предметной области
│   └── Models/Tick.cs
├── Application/                    # Бизнес-логика, интерфейсы
│   ├── Interfaces/
│   │   ├── IExchangeClient.cs      # Контракт для любой биржи
│   │   └── ITickRepository.cs
│   └── Services/
│       ├── DeduplicationService.cs # Sliding window дедупликация
│       └── MetricsService.cs       # Счётчики метрик
├── Infrastructure/                 # Внешние зависимости
│   ├── Repositories/
│   │   ├── TickRepository.cs       # Batch insert через COPY
│   │   └── TickQueryRepository.cs  # Чтение для API
│   └── WebSocket/
│       ├── BinanceWebSocketClient.cs
│       ├── KrakenWebSocketClient.cs
│       ├── BybitWebSocketClient.cs
│       └── FakeExchangeClient.cs   # Для тестов без интернета
├── Worker/                         # Entry point
│   ├── Program.cs                  # DI, Minimal API
│   ├── ExchangeCollectorService.cs # Запускает клиентов параллельно
│   ├── TickProcessorService.cs     # Читает Channel, пишет в БД
│   ├── MetricsLoggerService.cs     # Логирует метрики каждые 10 сек
│   └── wwwroot/index.html          # Веб-дашборд
└── Tests/                          # Unit тесты
    ├── DeduplicationServiceTests.cs
    └── TickProcessorServiceTests.cs
```

## Технологии

- **.NET 9** — Worker Service + Minimal API
- **PostgreSQL 16** — хранение тиков
- **Npgsql** — PostgreSQL COPY для быстрой batch-вставки
- **Dapper** — чтение данных для API
- **Serilog** — логирование в консоль и файл
- **System.Threading.Channels** — lock-free очередь между источниками и процессором
- **xUnit** — unit тесты
- **Chart.js** — визуализация в браузере

## Требования

- [.NET 9 SDK](https://dotnet.microsoft.com/download/dotnet/9.0)
- [Docker Desktop](https://www.docker.com/products/docker-desktop)

## Быстрый старт

### 1. Клонировать репозиторий

```bash
git clone https://github.com/YOUR_USERNAME/ExchangeAggregator.git
cd ExchangeAggregator
```

### 2. Запустить PostgreSQL

```bash
docker run -d \
  --name exchange-postgres \
  -e POSTGRES_USER=exchange \
  -e POSTGRES_PASSWORD=exchange123 \
  -e POSTGRES_DB=exchange_db \
  -p 5432:5432 \
  postgres:16
```

### 3. Создать таблицу

```bash
docker exec -it exchange-postgres psql -U exchange -d exchange_db
```

```sql
CREATE TABLE raw_ticks (
    id BIGSERIAL PRIMARY KEY,
    ticker VARCHAR(20) NOT NULL,
    price NUMERIC(18,8) NOT NULL,
    volume NUMERIC(18,8) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    source VARCHAR(20) NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_raw_ticks_ticker_timestamp ON raw_ticks(ticker, timestamp DESC);
```

```
\q
```

### 4. Запустить приложение

```bash
cd Worker
dotnet run
```

Открыть в браузере: **http://localhost:5000**

### 5. Запустить тесты

```bash
dotnet test
```

## Конфигурация

Строка подключения к БД задаётся в `Worker/appsettings.json`:

```json
{
  "ConnectionStrings": {
    "Postgres": "Host=localhost;Port=5432;Database=exchange_db;Username=exchange;Password=exchange123"
  }
}
```

## Добавление новой биржи

Реализовать интерфейс `IExchangeClient` в `Infrastructure/WebSocket/`:

```csharp
public sealed class NewExchangeClient : IExchangeClient
{
    public string SourceName => "NewExchange";

    public async Task RunAsync(ChannelWriter<Tick> writer, CancellationToken ct)
    {
        // подключение, парсинг, нормализация в Tick
    }
}
```

Зарегистрировать в `Worker/Program.cs`:

```csharp
builder.Services.AddSingleton<IExchangeClient>(sp =>
    new NewExchangeClient(sp.GetRequiredService<ILogger<NewExchangeClient>>()));
```

Больше никаких изменений не требуется.

## Источники данных

| Биржа   | Протокол     | Формат         | Тикеры              |
|---------|--------------|----------------|---------------------|
| Binance | WS combined  | `miniTicker`   | BTCUSDT, ETHUSDT, SOLUSDT |
| Kraken  | WS v2        | `ticker` channel | BTC/USD, ETH/USD, SOL/USD |
| Bybit   | WS v5 spot   | `tickers.*`    | BTCUSDT, ETHUSDT, SOLUSDT |

Все источники нормализуются к единому формату `Tick` (ticker, price, volume, timestamp, source).

## API

| Endpoint | Описание |
|----------|----------|
| `GET /` | Веб-дашборд |
| `GET /api/ticks/{ticker}?limit=60` | Последние N тиков по тикеру |
| `GET /api/metrics` | Текущие метрики (received, processed, duplicates, errors) |

## Дашборд

![Dashboard](docs/dashboard.png)

- График цены в реальном времени (BTC / ETH / SOL)
- Счётчики тиков по каждому источнику
- Сравнение цен между биржами
- Лог событий

## Логи

Логи сохраняются в папку `logs/` с ротацией по дням, хранятся 7 дней:

```
logs/exchange-20260225.log
```
