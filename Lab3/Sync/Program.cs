using MongoDB.Bson;
using MongoDB.Driver;
using Sync;

// Microserviciul de sincronizare: ține identice bazele de date ale tuturor warehouse-urilor.
// GET /status arată, pentru fiecare warehouse: dacă e ascultat, câte modificări au trecut, coada și erorile.
var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<SyncManager>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<SyncManager>());

var app = builder.Build();

app.MapGet("/status", async (SyncManager sync) =>
{
    var result = new List<object>();
    foreach (var w in sync.Warehouses)
    {
        long? count = null;
        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(1));
            count = await w.Col.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: cts.Token);
        }
        catch { /* baza e căzută */ }

        result.Add(new
        {
            warehouse = w.Name,
            watching = w.Watching,
            employees = count,
            pendingInQueue = w.Pending,
            eventsSeen = w.EventsSeen,
            applied = w.Applied,
            skippedIdentical = w.Skipped,
            lastEventAt = w.LastEventAt,
            lastError = w.LastError
        });
    }
    return result;
});

app.Run();
