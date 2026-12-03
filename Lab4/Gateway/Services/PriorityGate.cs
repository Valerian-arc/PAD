namespace Gateway.Services;

// Prioritatea cererilor (header X-Priority: high | normal | low).
// Gateway-ul trimite spre nodurile DW cel mult MaxConcurrent cereri în același timp.
// Când toate locurile sunt ocupate, cererile așteaptă într-o coadă ordonată după prioritate,
// apoi după ordinea sosirii: o cerere "high" trece înaintea tuturor celor "normal"/"low" din coadă.
public class PriorityGate(IConfiguration cfg)
{
    public enum Priority { High = 0, Normal = 1, Low = 2 }

    private readonly int _max = cfg.GetValue("Priority:MaxConcurrent", 4);
    private readonly Lock _lock = new();
    private readonly PriorityQueue<TaskCompletionSource<long>, (Priority, long)> _queue = new();
    private int _running;
    private long _seq;
    private long _admitted; // al câtelea loc acordat (header X-Admission-Order, pentru demonstrație)

    public int Running { get { lock (_lock) return _running; } }
    public int Waiting { get { lock (_lock) return _queue.Count; } }
    public int MaxConcurrent => _max;

    public static Priority Parse(string? header) => header?.Trim().ToLowerInvariant() switch
    {
        "high" => Priority.High,
        "low" => Priority.Low,
        _ => Priority.Normal
    };

    // Întoarce numărul de ordine cu care cererea a primit un loc (atribuit sub lock, în momentul acordării)
    public Task<long> EnterAsync(Priority p, CancellationToken ct)
    {
        lock (_lock)
        {
            if (_running < _max)
            {
                _running++;
                return Task.FromResult(++_admitted);
            }

            var tcs = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
            _queue.Enqueue(tcs, (p, _seq++));
            // clientul a renunțat cât aștepta: cererea lui nu mai trebuie să ocupe un loc
            ct.Register(() => tcs.TrySetCanceled(ct));
            return tcs.Task;
        }
    }

    public void Exit()
    {
        lock (_lock)
        {
            // locul eliberat trece direct primei cereri din coadă (cea mai prioritară)
            while (_queue.TryDequeue(out var next, out _))
                if (next.TrySetResult(_admitted + 1)) { _admitted++; return; }
            _running--;
        }
    }
}
