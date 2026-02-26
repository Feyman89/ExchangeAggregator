using ExchangeAggregator.Domain.Models;

namespace ExchangeAggregator.Application.Interfaces;

/// <summary>
/// Контракт для любого биржевого клиента.
/// Добавить новую биржу = реализовать этот интерфейс.
/// </summary>
public interface IExchangeClient
{
    string SourceName { get; }

    /// <summary>
    /// Подключается и начинает отдавать тики через channelWriter.
    /// Метод завершается только при отмене ct.
    /// </summary>
    Task RunAsync(
        System.Threading.Channels.ChannelWriter<Tick> writer,
        CancellationToken ct);
}
