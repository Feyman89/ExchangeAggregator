using ExchangeAggregator.Domain.Models;
using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;

namespace ExchangeAggregator.Application.Services;

/// <summary>
/// Потокобезопасная дедупликация через скользящее окно по времени.
/// Хранит ключи не дольше windowSize, чтобы не расти в памяти бесконечно.
/// </summary>
public sealed class DeduplicationService
{
    private readonly TimeSpan _window;
    private readonly ILogger<DeduplicationService> _logger;

    // ключ → время добавления
    private readonly ConcurrentDictionary<string, DateTimeOffset> _seen = new();
    private DateTimeOffset _lastCleanup = DateTimeOffset.UtcNow;

    public DeduplicationService(ILogger<DeduplicationService> logger, TimeSpan? window = null)
    {
        _logger = logger;
        _window = window ?? TimeSpan.FromSeconds(5);
    }

    /// <summary>Возвращает true, если тик уникален (не дубликат).</summary>
    public bool IsUnique(Tick tick)
    {
        CleanupIfNeeded();

        if (_seen.TryAdd(tick.DeduplicationKey, DateTimeOffset.UtcNow))
            return true;

        _logger.LogDebug("Дубликат отброшен: {Key}", tick.DeduplicationKey);
        return false;
    }

    private void CleanupIfNeeded()
    {
        var now = DateTimeOffset.UtcNow;
        if (now - _lastCleanup < _window) return;

        _lastCleanup = now;
        var cutoff = now - _window;

        foreach (var kv in _seen)
        {
            if (kv.Value < cutoff)
                _seen.TryRemove(kv.Key, out _);
        }

        _logger.LogDebug("Дедупликация: в кэше {Count} ключей", _seen.Count);
    }
}
