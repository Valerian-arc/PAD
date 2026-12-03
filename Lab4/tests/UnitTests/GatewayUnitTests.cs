using Gateway.Services;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;

namespace UnitTests;

// Teste unit: verifică logica din gateway izolat, fără rețea, fără bază de date, fără alte servicii.
public class GatewayUnitTests
{
    private static CircuitBreakers NewBreakers() => new(NullLogger<CircuitBreakers>.Instance);

    private static PriorityGate NewGate(int maxConcurrent) => new(
        new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["Priority:MaxConcurrent"] = maxConcurrent.ToString() })
            .Build());

    // 1. Un nod nou (fără eșecuri) are circuitul CLOSED și primește cereri
    [Fact]
    public void CircuitBreaker_NodNou_PrimesteCereri()
    {
        var cb = NewBreakers();

        Assert.True(cb.TryAcquire("wh1"));
        Assert.False(cb.IsOpen("wh1"));
    }

    // 2. După FailureThreshold (2) eșecuri la rând circuitul se deschide și nodul e ocolit
    [Fact]
    public void CircuitBreaker_DupaDouaEsecuri_SeDeschide()
    {
        var cb = NewBreakers();

        cb.Failure("wh1", "timeout");
        Assert.False(cb.IsOpen("wh1")); // un singur eșec nu ajunge
        cb.Failure("wh1", "timeout");

        Assert.True(cb.IsOpen("wh1"));
        Assert.False(cb.TryAcquire("wh1"));
        Assert.True(cb.TryAcquire("wh2")); // celelalte noduri nu sunt afectate
    }

    // 3. Un succes resetează numărătoarea: eșec, succes, eșec NU deschide circuitul
    [Fact]
    public void CircuitBreaker_SuccesulReseteazaEsecurile()
    {
        var cb = NewBreakers();

        cb.Failure("wh1", "HTTP 503");
        cb.Success("wh1");
        cb.Failure("wh1", "HTTP 503");

        Assert.False(cb.IsOpen("wh1"));
        Assert.True(cb.TryAcquire("wh1"));
    }

    // 4. Header-ul X-Priority e citit corect; orice valoare necunoscută înseamnă Normal
    [Fact]
    public void PriorityGate_ParseazaHeaderulXPriority()
    {
        Assert.Equal(PriorityGate.Priority.High, PriorityGate.Parse("high"));
        Assert.Equal(PriorityGate.Priority.High, PriorityGate.Parse(" HIGH "));
        Assert.Equal(PriorityGate.Priority.Low, PriorityGate.Parse("low"));
        Assert.Equal(PriorityGate.Priority.Normal, PriorityGate.Parse("normal"));
        Assert.Equal(PriorityGate.Priority.Normal, PriorityGate.Parse("altceva"));
        Assert.Equal(PriorityGate.Priority.Normal, PriorityGate.Parse(null));
    }

    // 5. Când toate locurile sunt ocupate, o cerere "high" care vine ultima trece înaintea celei "low"
    [Fact]
    public async Task PriorityGate_CerereaHighTreceInainteaCeleiLow()
    {
        var gate = NewGate(maxConcurrent: 1);

        await gate.EnterAsync(PriorityGate.Priority.Normal, CancellationToken.None); // ocupă singurul loc
        var low = gate.EnterAsync(PriorityGate.Priority.Low, CancellationToken.None);   // așteaptă
        var high = gate.EnterAsync(PriorityGate.Priority.High, CancellationToken.None); // așteaptă, a venit după
        Assert.Equal(2, gate.Waiting);

        gate.Exit(); // se eliberează locul

        Assert.True(high.IsCompleted);  // l-a primit cererea high
        Assert.False(low.IsCompleted);  // low încă așteaptă
        Assert.Equal(1, gate.Waiting);
    }
}
