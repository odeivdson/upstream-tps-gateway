using System.Diagnostics;
using Gateway.Application.Ports;

namespace Gateway.Infrastructure.Resilience;

public readonly record struct QueueWaitResult(bool AcquiredSlot, bool QueueFull, double WaitedMs);

/// <summary>
/// Micro-fila assincrona limitada e ordenada por prioridade (menor numero = maior prioridade) + FIFO.
/// Converte micro-rajadas transitorias (ex.: 25 reqs em 2 ms) em espera curta com pacing
/// em vez de rejeitar imediatamente com HTTP 429 (Retry-After: 1s).
/// </summary>
public sealed class PriorityWaitQueue
{
    private readonly int _maxQueueSize;
    private readonly int _maxWaitMs;
    private readonly object _lock = new();
    private readonly PriorityQueue<Waiter, (int Priority, long Seq)> _queue = new();
    private long _sequence;
    private int _currentDepth;
    private int _activeDispatches;
    private readonly int _maxConcurrentWakeups;
    private readonly IGatewayTelemetry? _telemetry;

    public PriorityWaitQueue(
        int maxWaitMs = 0,
        int maxQueueSize = 64,
        int maxConcurrentWakeups = 4,
        IGatewayTelemetry? telemetry = null)
    {
        _maxWaitMs = Math.Clamp(maxWaitMs, 0, 2000);
        _maxQueueSize = Math.Max(1, maxQueueSize);
        _maxConcurrentWakeups = Math.Max(1, maxConcurrentWakeups);
        _telemetry = telemetry;
    }

    public bool IsEnabled => _maxWaitMs > 0;
    public int MaxWaitMs => _maxWaitMs;
    public int CurrentDepth => Volatile.Read(ref _currentDepth);

    /// <summary>
    /// Aguarda sua vez em ordem de prioridade + FIFO ate no maximo <c>Math.Min(suggestedWaitMs, maxWaitMs)</c>.
    /// Retorna <c>QueueFull = true</c> se a fila estiver cheia (fail-fast 429).
    /// </summary>
    public async Task<QueueWaitResult> WaitForTurnAsync(
        int priority,
        int suggestedWaitMs,
        CancellationToken cancellationToken,
        string? laneId = null)
    {
        if (!IsEnabled || cancellationToken.IsCancellationRequested)
        {
            return new QueueWaitResult(false, false, 0);
        }

        var startTs = Stopwatch.GetTimestamp();
        var effectiveWaitMs = Math.Clamp(suggestedWaitMs > 0 ? suggestedWaitMs : 40, 10, _maxWaitMs);
        var waiter = new Waiter();

        lock (_lock)
        {
            if (_currentDepth >= _maxQueueSize)
            {
                _telemetry?.RecordQueueWait(laneId ?? "unknown", 0, queueFull: true);
                return new QueueWaitResult(false, true, 0);
            }

            _currentDepth++;
            var seq = ++_sequence;
            if (_activeDispatches < _maxConcurrentWakeups)
            {
                _activeDispatches++;
                waiter.Immediate = true;
            }
            else
            {
                _queue.Enqueue(waiter, (priority, seq));
            }
        }

        try
        {
            if (!waiter.Immediate)
            {
                using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                cts.CancelAfter(effectiveWaitMs);
                using var reg = cts.Token.Register(static state => ((Waiter)state!).TryCancel(), waiter);
                var granted = await waiter.Tcs.Task.ConfigureAwait(false);
                if (!granted)
                {
                    return new QueueWaitResult(false, false, GetElapsedMs(startTs));
                }
            }

            // Pacing curto ate a abertura estimada do proximo slot sem estourar o orcamento
            var elapsedMs = GetElapsedMs(startTs);
            var remainingMs = effectiveWaitMs - (int)elapsedMs;
            if (remainingMs >= 10)
            {
                var pacingDelay = Math.Min(remainingMs, Math.Max(10, suggestedWaitMs > 0 ? suggestedWaitMs : 25));
                await Task.Delay(pacingDelay, cancellationToken).ConfigureAwait(false);
            }

            var finalWaitMs = GetElapsedMs(startTs);
            _telemetry?.RecordQueueWait(laneId ?? "unknown", finalWaitMs, queueFull: false);
            return new QueueWaitResult(true, false, finalWaitMs);
        }
        catch (OperationCanceledException)
        {
            var cancelWaitMs = GetElapsedMs(startTs);
            _telemetry?.RecordQueueWait(laneId ?? "unknown", cancelWaitMs, queueFull: false);
            return new QueueWaitResult(false, false, cancelWaitMs);
        }
        finally
        {
            ReleaseSlot(waiter);
        }
    }

    private void ReleaseSlot(Waiter finished)
    {
        lock (_lock)
        {
            if (finished.Released)
                return;
            finished.Released = true;

            if (_currentDepth > 0)
                _currentDepth--;

            if (finished.Immediate || finished.WasGranted)
            {
                // Acorda o proximo waiter de maior prioridade (menor numero) / FIFO ainda vivo
                while (_queue.Count > 0)
                {
                    var next = _queue.Dequeue();
                    if (next.TryGrant())
                    {
                        return; // transfere a vaga ativa
                    }
                }

                if (_activeDispatches > 0)
                    _activeDispatches--;
            }
        }
    }

    private static double GetElapsedMs(long startTs) =>
        (Stopwatch.GetTimestamp() - startTs) * 1000.0 / Stopwatch.Frequency;

    private sealed class Waiter
    {
        public readonly TaskCompletionSource<bool> Tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public bool Immediate;
        public bool WasGranted;
        public bool Released;

        public bool TryGrant()
        {
            if (Tcs.TrySetResult(true))
            {
                WasGranted = true;
                return true;
            }
            return false;
        }

        public void TryCancel()
        {
            Tcs.TrySetResult(false);
        }
    }
}
