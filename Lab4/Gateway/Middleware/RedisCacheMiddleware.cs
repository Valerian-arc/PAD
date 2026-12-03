using StackExchange.Redis;

namespace Gateway.Middleware;

// Caching în Redis (baza mică de date legată de gateway).
//  - doar GET /employees... cu răspuns 200; intrarea expiră după CacheSeconds (implicit 30 s)
//  - un GET repetat primește răspunsul din Redis, fără să ajungă la vreun nod DW (X-Cache: HIT)
//  - orice scriere reușită (POST/PUT/DELETE) incrementează "cache:version"; versiunea face parte din
//    cheie, deci tot cache-ul vechi devine instant inaccesibil (și expiră singur din Redis)
//  - 1 s după o scriere răspunsurile nu se pun în cache: Sync are nevoie de câteva ms să copieze
//    scrierea în celelalte warehouse-uri, iar un răspuns încă vechi n-ar trebui ținut 30 s
//  - header-ul "X-Bypass-Cache: true" ocolește cache-ul (X-Cache: BYPASS). Nu folosim Cache-Control: no-cache
//    fiindcă Postman îl trimite implicit la fiecare cerere și atunci cache-ul n-ar fi folosit niciodată.
public class RedisCacheMiddleware(
    RequestDelegate next, IConnectionMultiplexer redis, IConfiguration cfg, ILogger<RedisCacheMiddleware> log)
{
    private readonly TimeSpan _ttl = TimeSpan.FromSeconds(cfg.GetValue("CacheSeconds", 30));
    private static readonly TimeSpan WriteGuard = TimeSpan.FromSeconds(1);

    public async Task InvokeAsync(HttpContext ctx)
    {
        if (!ctx.Request.Path.StartsWithSegments("/employees"))
        {
            await next(ctx);
            return;
        }

        var db = redis.GetDatabase();

        if (!HttpMethods.IsGet(ctx.Request.Method))
        {
            await next(ctx);
            if (ctx.Response.StatusCode < 400)
            {
                try
                {
                    var v = await db.StringIncrementAsync("cache:version");
                    await db.StringSetAsync("cache:last-write", DateTime.UtcNow.Ticks);
                    log.LogInformation("Cache invalidat după {Method} (versiunea {V})", ctx.Request.Method, v);
                }
                catch (RedisException ex) { log.LogWarning("Nu s-a putut invalida cache-ul: {Msg}", ex.Message); }
            }
            return;
        }

        if (string.Equals(ctx.Request.Headers["X-Bypass-Cache"], "true", StringComparison.OrdinalIgnoreCase))
        {
            ctx.Response.OnStarting(() => { ctx.Response.Headers["X-Cache"] = "BYPASS"; return Task.CompletedTask; });
            await next(ctx);
            return;
        }

        string? key = null;
        try
        {
            var version = (long?)await db.StringGetAsync("cache:version") ?? 0;
            // cheia include query-ul și Accept-ul: același URL în XML și JSON = intrări diferite
            key = $"cache:v{version}:{ctx.Request.Path}{ctx.Request.QueryString}|{Format(ctx)}";

            var hit = await db.HashGetAsync(key, ["type", "body", "node"]);
            if (!hit[1].IsNull)
            {
                ctx.Response.Headers["X-Cache"] = "HIT";
                ctx.Response.Headers["X-Cached-From"] = hit[2].ToString();
                ctx.Response.ContentType = hit[0].ToString();
                await ctx.Response.Body.WriteAsync((byte[])hit[1]!);
                return;
            }
        }
        catch (RedisException ex)
        {
            log.LogWarning("Redis indisponibil, cererea merge direct la DW: {Msg}", ex.Message);
        }

        // MISS: răspunsul DW e scris într-un buffer ca să-l putem salva și apoi trimite clientului
        var original = ctx.Response.Body;
        using var buffer = new MemoryStream();
        ctx.Response.Body = buffer;
        ctx.Response.OnStarting(() =>
        {
            ctx.Response.Headers["X-Cache"] = "MISS";
            return Task.CompletedTask;
        });
        try { await next(ctx); }
        finally { ctx.Response.Body = original; }

        if (key is not null && ctx.Response.StatusCode == StatusCodes.Status200OK)
        {
            try
            {
                var lastWrite = (long?)await db.StringGetAsync("cache:last-write") ?? 0;
                if (DateTime.UtcNow.Ticks - lastWrite > WriteGuard.Ticks)
                {
                    await db.HashSetAsync(key,
                    [
                        new("type", ctx.Response.ContentType ?? ""),
                        new("body", buffer.ToArray()),
                        new("node", ctx.Response.Headers["X-Served-By"].ToString())
                    ]);
                    await db.KeyExpireAsync(key, _ttl);
                }
            }
            catch (RedisException) { /* fără cache, dar răspunsul ajunge oricum la client */ }
        }

        buffer.Position = 0;
        await buffer.CopyToAsync(original);
    }

    private static string Format(HttpContext ctx)
    {
        var accept = ctx.Request.Headers.Accept.ToString();
        return accept.Contains("xml", StringComparison.OrdinalIgnoreCase) ? "xml" : "json";
    }
}
