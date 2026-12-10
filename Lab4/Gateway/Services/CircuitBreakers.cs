using System.Collections.Concurrent;

namespace Gateway.Services;

// Câte un circuit breaker pentru fiecare nod DW – gateway-ul „ține minte” ce s-a întâmplat cu fiecare nod.
//
//   CLOSED    cererile trec normal; eșecurile consecutive se numără
//   OPEN      după FailureThreshold eșecuri la rând: nodul NU mai primește cereri timp de OpenDuration
//   HALF_OPEN după OpenDuration: o singură cerere de probă; reușește → CLOSED, eșuează → iar OPEN
//
// Eșec = nodul nu răspunde în timp (timeout), conexiunea cade sau răspunde cu 5xx.
public class CircuitBreakers(ILogger<CircuitBreakers> log)
{
    public const int FailureThreshold = 2;
    public static readonly TimeSpan OpenDuration = TimeSpan.FromSeconds(15);

    public enum State { Closed, Open, HalfOpen }

    public class Breaker
    {
        public State State = State.Closed;
        public int ConsecutiveFailures;
        public DateTime OpenedAt;
        public bool ProbeInFlight;
        public long TotalFailures;
        public string? LastError;
    }

    private readonly ConcurrentDictionary<string, Breaker> _breakers = new();

    private Breaker For(string node) => _breakers.GetOrAdd(node, _ => new Breaker());

    // Poate primi nodul cererea asta? (în HALF_OPEN doar o singură cerere de probă la un moment dat)
    public bool TryAcquire(string node)
    {
        var b = For(node);
        lock (b)
        {
            if (b.State == State.Open && DateTime.UtcNow - b.OpenedAt >= OpenDuration)
            {
                b.State = State.HalfOpen;
                b.ProbeInFlight = false;
                log.LogInformation("Circuit {Node}: HALF_OPEN – trimit o cerere de probă", node);
            }

            switch (b.State)
            {
                case State.Closed: return true;
                case State.HalfOpen when !b.ProbeInFlight: b.ProbeInFlight = true; return true;
                default: return false;
            }
        }
    }

    // Doar citire, fără efecte: folosit ca să alegem din start nodurile cu circuit deschis
    public bool IsOpen(string node)
    {
        var b = For(node);
        lock (b) return b.State == State.Open && DateTime.UtcNow - b.OpenedAt < OpenDuration;
    }

    public void Success(string node)
    {
        var b = For(node);
        lock (b)
        {
            if (b.State != State.Closed)
                log.LogInformation("Circuit {Node}: CLOSED – nodul revine în rotație", node);
            b.State = State.Closed;
            b.ConsecutiveFailures = 0;
            b.ProbeInFlight = false;
        }
    }

    public void Failure(string node, string error)
    {
        var b = For(node);
        lock (b)
        {
            b.ConsecutiveFailures++;
            b.TotalFailures++;
            b.LastError = error;
            b.ProbeInFlight = false;
            if (b.State == State.HalfOpen || b.ConsecutiveFailures >= FailureThreshold)
            {
                if (b.State != State.Open)
                    log.LogWarning("Circuit {Node}: OPEN – {Err}; nodul e ocolit {S} s",
                        node, error, OpenDuration.TotalSeconds);
                b.State = State.Open;
                b.OpenedAt = DateTime.UtcNow;
            }
        }
    }

    public object Snapshot(string node)
    {
        var b = For(node);
        lock (b)
            return new
            {
                state = b.State switch { State.Open => "OPEN", State.HalfOpen => "HALF_OPEN", _ => "CLOSED" },
                consecutiveFailures = b.ConsecutiveFailures,
                totalFailures = b.TotalFailures,
                lastError = b.LastError,
                openUntil = b.State == State.Open ? b.OpenedAt + OpenDuration : (DateTime?)null
            };
    }
}
