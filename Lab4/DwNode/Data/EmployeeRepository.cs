using DwNode.Models;
using MongoDB.Bson;
using MongoDB.Driver;

namespace DwNode.Data;

// Singleton: IMongoCollection este thread-safe, deci toate cererile concurente
// (fiecare pe propriul fir) folosesc aceeași instanță fără blocări suplimentare.
//
// Baza e un replica set de 3 membri (1 PRIMARY + 2 SECONDARY). Scrierile se confirmă cu
// w=majority (2 din 3), deci o scriere confirmată nu se pierde dacă primarul cade.
// Dacă primarul cade, driverul găsește singur noul primar ales de ceilalți doi.
public class EmployeeRepository
{
    private readonly IMongoCollection<Employee> _col;
    private readonly IMongoDatabase _db;

    public EmployeeRepository(IConfiguration cfg)
    {
        var client = new MongoClient(cfg["Mongo:ConnectionString"]);
        _db = client.GetDatabase(cfg["Mongo:Database"]);
        _col = _db.GetCollection<Employee>("employees").WithWriteConcern(WriteConcern.WMajority);
    }

    public async Task<(List<Employee> Items, long Total)> GetPageAsync(
        int offset, int limit, string? department, DateTime? updatedSince)
    {
        var f = Builders<Employee>.Filter;
        var filter = f.Empty;
        if (!string.IsNullOrWhiteSpace(department)) filter &= f.Eq(e => e.Department, department);
        if (updatedSince is not null) filter &= f.Gt(e => e.UpdatedAt, updatedSince.Value);

        var items = await _col.Find(filter).SortBy(e => e.Id).Skip(offset).Limit(limit).ToListAsync();
        var total = await _col.CountDocumentsAsync(filter);
        return (items, total);
    }

    public async Task<Employee?> GetByIdAsync(string id) =>
        await _col.Find(e => e.Id == id).FirstOrDefaultAsync();

    // POST: inserare; dacă id-ul există deja (POST retrimis de gateway cu același X-Request-Id)
    // întoarce documentul existent, deci un retry nu creează duplicate
    public async Task<(Employee Employee, bool Created)> InsertAsync(Employee e)
    {
        e.UpdatedAt = DateTime.UtcNow;
        try
        {
            await _col.InsertOneAsync(e);
            return (e, true);
        }
        catch (MongoWriteException ex) when (ex.WriteError.Category == ServerErrorCategory.DuplicateKey)
        {
            return ((await GetByIdAsync(e.Id))!, false);
        }
    }

    // PUT: creează sau înlocuiește (upsert) – operație atomică în MongoDB; true = a fost creat
    public async Task<bool> UpsertAsync(Employee e)
    {
        e.UpdatedAt = DateTime.UtcNow;
        var r = await _col.ReplaceOneAsync(x => x.Id == e.Id, e, new ReplaceOptions { IsUpsert = true });
        return r.UpsertedId is not null;
    }

    public async Task<bool> DeleteAsync(string id) =>
        (await _col.DeleteOneAsync(e => e.Id == id)).DeletedCount > 0;

    // Folosit de /health: nodul e sănătos doar dacă își vede baza de date
    public async Task<bool> PingAsync(CancellationToken ct)
    {
        try
        {
            await _db.RunCommandAsync<BsonDocument>(new BsonDocument("ping", 1), cancellationToken: ct);
            return true;
        }
        catch { return false; }
    }
}
