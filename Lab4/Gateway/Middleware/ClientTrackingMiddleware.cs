using StackExchange.Redis;

namespace Gateway.Middleware;

// Smart proxy: ține în Redis evidența clienților conectați (IP, conexiune, nr. cereri, ultima cerere).
// Conexiunile keep-alive cu clienții le păstrează Kestrel, iar spre nodurile DW YARP refolosește
// conexiunile dintr-un pool, deci nu se deschide o conexiune TCP nouă la fiecare cerere.
public class ClientTrackingMiddleware(RequestDelegate next, IConnectionMultiplexer redis)
{
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(10);

    public async Task InvokeAsync(HttpContext ctx)
    {
        try
        {
            var db = redis.GetDatabase();
            var key = $"client:{ctx.Connection.RemoteIpAddress}";
            await db.HashIncrementAsync(key, "requests");
            await db.HashSetAsync(key, new HashEntry[]
            {
                new("connectionId", ctx.Connection.Id),
                new("lastRequest", $"{ctx.Request.Method} {ctx.Request.Path}{ctx.Request.QueryString}"),
                new("lastSeen", DateTime.UtcNow.ToString("O"))
            });
            await db.KeyExpireAsync(key, Ttl); // clientul inactiv 10 min dispare din evidență
        }
        catch (RedisException) { /* evidența e opțională, cererea continuă */ }

        await next(ctx);
    }
}
