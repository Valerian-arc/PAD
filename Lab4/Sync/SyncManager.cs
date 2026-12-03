using System.Collections.Concurrent;
using System.Threading.Channels;
using MongoDB.Bson;
using MongoDB.Driver;

namespace Sync;

// Sincronizarea bazelor de date dintre warehouse-uri.
//
// Fiecare nod DW are baza LUI (un replica set Mongo). Fără sincronizare, un angajat creat prin wh1
// n-ar exista în wh2 / wh3, iar round-robin-ul ar da răspunsuri diferite de la o cerere la alta.
//
// Cum funcționează:
//   1. Pentru fiecare warehouse ascultăm CHANGE STREAM-ul colecției "employees" (Mongo trimite
//      singur fiecare insert / update / replace / delete, imediat ce s-a produs).
//   2. Fiecare modificare e pusă în coada FIECĂRUI ALT warehouse.
//   3. Pentru fiecare warehouse, un „aplicator” golește coada în ordine; dacă baza țintă e căzută,
//      operația rămâne în coadă și se reîncearcă până reușește.
//   4. Conflicte: last-writer-wins după câmpul UpdatedAt (versiunea mai nouă câștigă).
//   5. Fără bucle: dacă documentul din țintă e deja identic, nu se scrie nimic → nu apare un eveniment nou.
//   6. La pornire și la fiecare reconectare a unei baze: copie completă (în ambele sensuri), ca să
//      prindă tot ce s-a modificat cât timp baza / sync-ul era oprit.
public class SyncManager(IConfiguration cfg, ILogger<SyncManager> log) : BackgroundService
{
    public abstract record Op(string Source);
    public record Upsert(string Source, BsonDocument Doc) : Op(Source);
    public record Delete(string Source, BsonValue Id) : Op(Source);

    public class Warehouse
    {
        public required string Name { get; init; }
        public required IMongoCollection<BsonDocument> Col { get; init; }
        public Channel<Op> Queue { get; } = Channel.CreateUnbounded<Op>();
        public int Pending;
        public bool Watching;
        public long EventsSeen;
        public long Applied;
        public long Skipped;
        public string? LastError;
        public DateTime? LastEventAt;
    }

    private readonly ConcurrentDictionary<string, Warehouse> _warehouses = new();

    public IEnumerable<Warehouse> Warehouses => _warehouses.Values.OrderBy(w => w.Name);

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var database = cfg["Mongo:Database"] ?? "PadLab3";
        foreach (var (name, conn) in cfg.GetSection("Warehouses").Get<Dictionary<string, string>>() ?? [])
        {
            var col = new MongoClient(conn).GetDatabase(database)
                .GetCollection<BsonDocument>("employees").WithWriteConcern(WriteConcern.WMajority);
            _warehouses[name] = new Warehouse { Name = name, Col = col };
        }

        log.LogInformation("Sync pornit pentru warehouse-urile: {List}", string.Join(", ", _warehouses.Keys.Order()));

        var tasks = new List<Task>();
        foreach (var w in _warehouses.Values)
        {
            tasks.Add(WatchLoop(w, ct));
            tasks.Add(ApplyLoop(w, ct));
        }
        await Task.WhenAll(tasks);
    }

    // ── 1. Ascultarea modificărilor ──────────────────────────────────────────
    private async Task WatchLoop(Warehouse w, CancellationToken ct)
    {
        BsonDocument? resumeToken = null;
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var options = new ChangeStreamOptions
                {
                    FullDocument = ChangeStreamFullDocumentOption.UpdateLookup,
                    ResumeAfter = resumeToken
                };
                using var cursor = await w.Col.WatchAsync(options, ct);

                if (!w.Watching)
                {
                    w.Watching = true;
                    w.LastError = null;
                    log.LogInformation("[{W}] ascult change stream-ul", w.Name);
                    await ReconcileAsync(w, ct); // prindem ce s-a schimbat cât timp nu ascultam
                }

                while (await cursor.MoveNextAsync(ct))
                    foreach (var change in cursor.Current)
                    {
                        resumeToken = change.ResumeToken;
                        Op? op = change.OperationType switch
                        {
                            ChangeStreamOperationType.Insert or ChangeStreamOperationType.Update
                                or ChangeStreamOperationType.Replace when change.FullDocument is not null
                                => new Upsert(w.Name, change.FullDocument),
                            ChangeStreamOperationType.Delete => new Delete(w.Name, change.DocumentKey["_id"]),
                            _ => null
                        };
                        if (op is null) continue;

                        w.EventsSeen++;
                        w.LastEventAt = DateTime.UtcNow;
                        log.LogInformation("[{W}] {Type} {Id} → propag în celelalte warehouse-uri",
                            w.Name, change.OperationType, change.DocumentKey["_id"]);
                        Broadcast(op);
                    }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { return; }
            catch (Exception ex)
            {
                if (w.Watching) log.LogWarning("[{W}] baza nu răspunde ({Msg}); reîncerc", w.Name, ex.Message);
                w.Watching = false;
                w.LastError = ex.Message;
                // token-ul de reluare poate deveni invalid (ex. baza a fost recreată) → pornim de la zero
                if (ex is MongoCommandException) resumeToken = null;
                try { await Task.Delay(TimeSpan.FromSeconds(2), ct); } catch { return; }
            }
        }
    }

    private void Broadcast(Op op)
    {
        foreach (var target in _warehouses.Values.Where(t => t.Name != op.Source))
            Enqueue(target, op);
    }

    private static void Enqueue(Warehouse target, Op op)
    {
        Interlocked.Increment(ref target.Pending);
        target.Queue.Writer.TryWrite(op);
    }

    // Copie completă: tot ce are `w` merge în celelalte, tot ce au celelalte merge în `w`.
    // Aplicatorul decide pentru fiecare document (identic → nimic, mai vechi → ignorat).
    private async Task ReconcileAsync(Warehouse w, CancellationToken ct)
    {
        var mine = await w.Col.Find(FilterDefinition<BsonDocument>.Empty).ToListAsync(ct);
        foreach (var doc in mine) Broadcast(new Upsert(w.Name, doc));

        foreach (var other in _warehouses.Values.Where(o => o.Name != w.Name))
        {
            try
            {
                var theirs = await other.Col.Find(FilterDefinition<BsonDocument>.Empty).ToListAsync(ct);
                foreach (var doc in theirs) Enqueue(w, new Upsert(other.Name, doc));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                log.LogInformation("[{W}] {Other} indisponibil la reconciliere; se reface când revine", w.Name, other.Name);
            }
        }
        log.LogInformation("[{W}] reconciliere: {N} documente proprii trimise spre celelalte", w.Name, mine.Count);
    }

    // ── 2. Aplicarea modificărilor în ordine, cu reîncercare ──────────────────
    private async Task ApplyLoop(Warehouse w, CancellationToken ct)
    {
        await foreach (var op in w.Queue.Reader.ReadAllAsync(ct))
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    var changed = await ApplyAsync(w, op, ct);
                    if (changed)
                    {
                        w.Applied++;
                        log.LogInformation("[{W}] aplicat {Op} venit din {Src}", w.Name, Describe(op), op.Source);
                    }
                    else w.Skipped++;
                    break;
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested) { return; }
                catch (Exception ex)
                {
                    w.LastError = ex.Message;
                    // baza țintă e căzută: operația rămâne prima în coadă și se reîncearcă
                    try { await Task.Delay(TimeSpan.FromSeconds(2), ct); } catch { return; }
                }
            }
            Interlocked.Decrement(ref w.Pending);
        }
    }

    // true = s-a scris ceva în baza țintă
    private static async Task<bool> ApplyAsync(Warehouse w, Op op, CancellationToken ct)
    {
        switch (op)
        {
            case Upsert u:
            {
                var id = u.Doc["_id"];
                var filter = Builders<BsonDocument>.Filter.Eq("_id", id);
                var existing = await w.Col.Find(filter).FirstOrDefaultAsync(ct);
                if (existing is not null)
                {
                    if (existing.Equals(u.Doc)) return false; // deja identic → fără scriere, fără buclă
                    if (UpdatedAt(existing) > UpdatedAt(u.Doc)) return false; // ținta are versiunea mai nouă
                }
                await w.Col.ReplaceOneAsync(filter, u.Doc, new ReplaceOptions { IsUpsert = true }, ct);
                return true;
            }
            case Delete d:
            {
                var r = await w.Col.DeleteOneAsync(Builders<BsonDocument>.Filter.Eq("_id", d.Id), ct);
                return r.DeletedCount > 0;
            }
            default: return false;
        }
    }

    private static DateTime UpdatedAt(BsonDocument d) =>
        d.TryGetValue("UpdatedAt", out var v) && v.IsValidDateTime ? v.ToUniversalTime() : DateTime.MinValue;

    private static string Describe(Op op) => op switch
    {
        Upsert u => $"upsert {u.Doc["_id"]}",
        Delete d => $"delete {d.Id}",
        _ => "?"
    };
}
