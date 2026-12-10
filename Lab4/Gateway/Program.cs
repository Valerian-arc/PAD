using System.Diagnostics;
using Gateway.Middleware;
using Gateway.Services;
using StackExchange.Redis;
using Yarp.ReverseProxy;
using Yarp.ReverseProxy.Forwarder;
using Yarp.ReverseProxy.Health;
using Yarp.ReverseProxy.Model;

// API Gateway construit pe YARP (reverse proxy gata făcut de la Microsoft, ca Ocelot / nginx).
// Clientul (Postman) cunoaște DOAR adresa gateway-ului; nu știe câte noduri DW există și unde sunt.
//
// Drumul unei cereri GET /employees:
//   ClientTracking → Cache Redis (HIT = răspuns imediat) → Prioritate (coadă) →
//   Circuit breaker + retry → Round-robin (YARP) → nod DW sănătos → MongoDB-ul nodului
var builder = WebApplication.CreateBuilder(args);

var redisOptions = ConfigurationOptions.Parse(builder.Configuration["Redis"]!);
redisOptions.AbortOnConnectFail = false; // gateway-ul pornește și merge (fără cache) chiar dacă Redis e oprit
builder.Services.AddSingleton<IConnectionMultiplexer>(ConnectionMultiplexer.Connect(redisOptions));

builder.Services.AddSingleton<CircuitBreakers>();
builder.Services.AddSingleton<PriorityGate>();
builder.Services.AddHttpClient();

// CORS: pagina de pe GitHub Pages (alt domeniu) are voie să apeleze gateway-ul din browser
var corsOrigins = builder.Configuration.GetSection("Cors:Origins").Get<string[]>() ?? [];
builder.Services.AddCors(o => o.AddDefaultPolicy(p => p
    .WithOrigins(corsOrigins).AllowAnyHeader().AllowAnyMethod()
    .WithExposedHeaders("X-Total-Count", "X-Served-By", "X-Cache")));

// YARP pornește fără noduri; InstanceRegistry le adaugă pe măsură ce se înregistrează
builder.Services.AddReverseProxy()
    .LoadFromMemory(InstanceRegistry.Routes, [InstanceRegistry.Cluster([])]);
builder.Services.AddSingleton<InstanceRegistry>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<InstanceRegistry>());

var app = builder.Build();
var breakers = app.Services.GetRequiredService<CircuitBreakers>();
var gate = app.Services.GetRequiredService<PriorityGate>();
var maxAttempts = app.Configuration.GetValue("MaxAttempts", 3);

app.UseCors();
app.UseMiddleware<ClientTrackingMiddleware>();
app.UseMiddleware<RedisCacheMiddleware>();

// ───────────── Endpoint simplu de salut ─────────────
app.MapGet("/salut", () => "Salut");

// ───────────── Service discovery: registrul nodurilor ─────────────
app.MapPost("/registry/instances", (InstanceDto dto, InstanceRegistry registry) =>
{
    if (string.IsNullOrWhiteSpace(dto.Id) || !Uri.TryCreate(dto.Url, UriKind.Absolute, out _))
        return Results.BadRequest("id și url (absolut) sunt obligatorii");
    registry.Register(dto.Id, dto.Url);
    return Results.Ok();
});

app.MapDelete("/registry/instances/{id}", (string id, InstanceRegistry registry) =>
    registry.Remove(id, "s-a deregistrat") ? Results.NoContent() : Results.NotFound());

// Lista nodurilor: adresa, starea health check-ului (YARP) și starea circuit breaker-ului
app.MapGet("/registry/instances", (InstanceRegistry registry, IProxyStateLookup state) =>
{
    state.TryGetCluster(InstanceRegistry.ClusterId, out var cluster);
    return registry.All.Select(i =>
    {
        var health = cluster?.Destinations.TryGetValue(i.Id, out var d) == true ? d.Health.Active : DestinationHealth.Unknown;
        return new
        {
            id = i.Id,
            url = i.Url,
            health = health switch
            {
                DestinationHealth.Healthy => "UP",
                DestinationHealth.Unhealthy => "DOWN",
                _ => "UNKNOWN"
            },
            circuit = breakers.Snapshot(i.Id),
            registeredAt = i.RegisteredAt,
            lastHeartbeat = i.LastHeartbeat
        };
    });
});

// ───────────── Smart proxy: clienții ținuți în evidență în Redis ─────────────
app.MapGet("/clients", async (IConnectionMultiplexer redis) =>
{
    var db = redis.GetDatabase();
    var result = new Dictionary<string, Dictionary<string, string>>();
    foreach (var endpoint in redis.GetEndPoints())
        await foreach (var key in redis.GetServer(endpoint).KeysAsync(pattern: "client:*"))
            result[key.ToString()] = (await db.HashGetAllAsync(key))
                .ToDictionary(h => h.Name.ToString(), h => h.Value.ToString());
    return result;
});

// ───────────── Demonstrație prioritate ─────────────
// Postman trimite cererile una câte una, deci nu poate umple singur coada gateway-ului.
// Testul pornește din gateway `count` cereri "low" lente în paralel și, după 200 ms, una "high".
// Rezultatul arată în ce ordine s-au terminat: cererea "high" iese printre primele, deși a venit ultima.
app.MapPost("/priority-tests", async (IHttpClientFactory http, int? count, int? delayMs) =>
{
    var n = Math.Clamp(count ?? 20, 1, 100);
    var delay = Math.Clamp(delayMs ?? 1000, 100, 1900);
    var self = app.Configuration["SelfUrl"] ?? "http://localhost:8080";
    var client = http.CreateClient();
    var results = new List<(string Request, long Sent, long Finished, long Admission, string? Waited, string? Node)>();
    var sw = Stopwatch.StartNew();

    async Task Send(string priority, int index)
    {
        using var req = new HttpRequestMessage(HttpMethod.Get, $"{self}/employees?limit=1");
        req.Headers.Add("X-Priority", priority);
        req.Headers.Add("X-Simulate-Delay-Ms", delay.ToString());
        req.Headers.Add("X-Bypass-Cache", "true");
        var sent = sw.ElapsedMilliseconds;
        using var res = await client.SendAsync(req);
        string? H(string name) => res.Headers.TryGetValues(name, out var v) ? v.First() : null;
        lock (results)
            results.Add(($"{priority}#{index}", sent, sw.ElapsedMilliseconds,
                long.TryParse(H("X-Admission-Order"), out var a) ? a : 0, H("X-Queue-Wait-Ms"), H("X-Served-By")));
    }

    var tasks = Enumerable.Range(1, n).Select(i => Send("low", i)).ToList();
    await Task.Delay(200);
    tasks.Add(Send("high", 1));
    await Task.WhenAll(tasks);

    var ordered = results.OrderBy(r => r.Admission).ToList();
    var first = ordered[0].Admission;
    var high = ordered.FindIndex(r => r.Request.StartsWith("high")) + 1;
    return new
    {
        description = $"{n} cereri low (câte {delay} ms) trimise primele; după 200 ms o cerere high, trimisă ULTIMA (#{n + 1}). " +
                      $"Gateway-ul lasă doar {gate.MaxConcurrent} cereri simultan spre noduri, restul stau în coada cu prioritate.",
        result = $"cererea high a fost a {high}-a primită la procesare din {n + 1} (imediat ce s-a eliberat un loc), " +
                 $"înaintea celor {n - high + 1} cereri low care așteptau deja în coadă",
        admissionOrder = ordered.Select(r => new
        {
            admitted = r.Admission - first + 1,
            request = r.Request,
            sentAtMs = r.Sent,
            waitedInQueueMs = r.Waited,
            finishedAtMs = r.Finished,
            servedBy = r.Node
        })
    };
});

// ───────────── Reverse proxy spre nodurile DW ─────────────
app.MapReverseProxy(proxy =>
{
    // 1. Prioritate: așteaptă un loc liber; cererile "high" sunt servite primele din coadă
    proxy.Use(async (ctx, next) =>
    {
        var priority = PriorityGate.Parse(ctx.Request.Headers["X-Priority"]);
        var sw = Stopwatch.StartNew();
        long admission;
        try { admission = await gate.EnterAsync(priority, ctx.RequestAborted); }
        catch (OperationCanceledException) { return; }

        var waited = sw.ElapsedMilliseconds;
        ctx.Response.OnStarting(() =>
        {
            ctx.Response.Headers["X-Admission-Order"] = admission.ToString();
            ctx.Response.Headers["X-Priority"] = priority.ToString().ToLowerInvariant();
            ctx.Response.Headers["X-Queue-Wait-Ms"] = waited.ToString();
            return Task.CompletedTask;
        });
        try { await next(); }
        finally { gate.Exit(); }
    });

    // 2. Circuit breaker + retry: gateway-ul ține minte cererea (metodă, URL, headere, corp).
    //    Dacă nodul ales nu răspunde (timeout 2 s), conexiunea e tăiată și ACEEAȘI cerere
    //    se retrimite la alt nod; clientul primește un răspuns normal (X-Attempts: 2).
    proxy.Use(async (ctx, next) =>
    {
        ctx.Request.EnableBuffering(); // corpul cererii poate fi recitit la retry
        if (string.IsNullOrEmpty(ctx.Request.Headers["X-Request-Id"]))
            ctx.Request.Headers["X-Request-Id"] = Guid.NewGuid().ToString("N");

        var feature = ctx.GetReverseProxyFeature();
        var candidates = feature.AvailableDestinations.ToList(); // nodurile UP după health check
        var state = new RetryState();
        ctx.Items[nameof(RetryState)] = state;
        // headerele de diagnostic se scriu chiar înainte de a pleca răspunsul (supraviețuiesc retry-ului)
        ctx.Response.OnStarting(() =>
        {
            ctx.Response.Headers["X-Attempts"] = state.Attempted.Count.ToString();
            if (state.Attempted.Count > 0) ctx.Response.Headers["X-Tried-Nodes"] = string.Join(",", state.Attempted);
            return Task.CompletedTask;
        });

        while (true)
        {
            var remaining = candidates
                .Where(d => !state.Excluded.Contains(d.DestinationId) && !breakers.IsOpen(d.DestinationId))
                .ToList();

            if (remaining.Count == 0 || state.Attempted.Count >= maxAttempts)
            {
                if (!ctx.Response.HasStarted && (state.Attempted.Count == 0 || ctx.GetForwarderErrorFeature() is not null))
                {
                    ctx.Response.Clear();
                    ctx.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
                    await ctx.Response.WriteAsJsonAsync(new
                    {
                        error = "Niciun nod DW disponibil",
                        tried = state.Attempted,
                        hint = "nodurile sunt oprite, nu răspund sau au circuitul deschis (GET /registry/instances)"
                    });
                }
                return;
            }

            feature.AvailableDestinations = remaining;
            state.Node = null;
            state.Skipped = false;
            ctx.Request.Body.Position = 0;

            await next(); // → round-robin → forward spre nod

            if (state.Node is not { } node) return;
            state.Excluded.Add(node);
            if (state.Skipped) continue; // HALF_OPEN cu proba deja în curs → alt nod

            var error = ctx.GetForwarderErrorFeature();
            if (error is null && ctx.Response.StatusCode < 500)
            {
                breakers.Success(node);
                return;
            }

            var reason = error is not null ? error.Error.ToString() : $"HTTP {ctx.Response.StatusCode}";
            breakers.Failure(node, reason);
            app.Logger.LogWarning("Cererea {Method} {Path} a eșuat pe {Node} ({Reason}), încercarea {N}",
                ctx.Request.Method, ctx.Request.Path, node, reason, state.Attempted.Count);

            if (ctx.Response.HasStarted) return; // răspunsul a plecat deja spre client, nu mai putem reîncerca

            // pregătim retry-ul: ștergem eroarea și răspunsul parțial
            ctx.Features.Set<IForwarderErrorFeature>(null);
            ctx.Response.Clear();
        }
    });

    // 3. Round-robin (YARP) alege un nod din cele rămase
    proxy.UseLoadBalancing();

    // 4. Nodul ales: circuit breaker-ul decide dacă poate primi cererea
    proxy.Use(async (ctx, next) =>
    {
        var state = (RetryState)ctx.Items[nameof(RetryState)]!;
        var node = ctx.GetReverseProxyFeature().AvailableDestinations[0].DestinationId;
        state.Node = node;
        if (!breakers.TryAcquire(node))
        {
            state.Skipped = true;
            return;
        }
        state.Attempted.Add(node);
        await next(); // forward-ul propriu-zis spre nod
    });
});

app.Run();

record InstanceDto(string Id, string Url);

// Ce ține minte gateway-ul despre o cerere în timpul retry-urilor
class RetryState
{
    public List<string> Attempted { get; } = [];      // nodurile la care s-a trimis efectiv cererea
    public HashSet<string> Excluded { get; } = [];    // nodurile care nu mai trebuie alese
    public string? Node { get; set; }                 // nodul ales de round-robin la pasul curent
    public bool Skipped { get; set; }                 // circuitul nodului nu a lăsat cererea să treacă
}
