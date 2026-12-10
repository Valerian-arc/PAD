using DwNode.Data;
using DwNode.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddHttpClient();
builder.Services.AddHostedService<NodeRegistration>();
builder.Services.AddSingleton<EmployeeRepository>();
builder.Services
    .AddControllers(o => o.ReturnHttpNotAcceptable = true) // Accept nesuportat → 406
    .AddXmlSerializerFormatters();                          // pe lângă JSON, acceptă și întoarce XML

var app = builder.Build();

long served = 0;
app.Use(async (ctx, next) =>
{
    // ?format=xml|json are prioritate față de Accept (comod din browser / Postman)
    var format = ctx.Request.Query["format"].ToString().ToLowerInvariant();
    if (format is "xml" or "json")
        ctx.Request.Headers.Accept = $"application/{format}";

    // Doar pentru demonstrații (circuit breaker, prioritate): nodul „se gândește” X ms.
    // Cu X-Simulate-Delay-Node: wh1 doar nodul wh1 întârzie, celelalte răspund normal.
    var slowNode = ctx.Request.Headers["X-Simulate-Delay-Node"].ToString();
    if (int.TryParse(ctx.Request.Headers["X-Simulate-Delay-Ms"], out var delay) && delay is > 0 and <= 30000
        && (slowNode.Length == 0 || slowNode.Equals(NodeRegistration.NodeId, StringComparison.OrdinalIgnoreCase)))
        await Task.Delay(delay, ctx.RequestAborted);

    // Kestrel preia fiecare cerere pe un fir din thread pool (thread-per-request);
    // contorul e incrementat atomic fiindcă cererile rulează în paralel
    var n = Interlocked.Increment(ref served);
    ctx.Response.Headers["X-Served-By"] = NodeRegistration.NodeId;
    if (ctx.Request.Path != "/health")
        app.Logger.LogInformation("DW {Node} #{N} {Method} {Path}{Query} pe firul {Thread}",
            NodeRegistration.NodeId, n, ctx.Request.Method, ctx.Request.Path, ctx.Request.QueryString,
            Environment.CurrentManagedThreadId);

    await next();
});

// Health check: gateway-ul îl apelează periodic; 503 dacă nodul nu-și vede baza de date
app.MapGet("/health", async (EmployeeRepository repo, CancellationToken ct) =>
    await repo.PingAsync(ct)
        ? Results.Ok(new { node = NodeRegistration.NodeId, status = "UP" })
        : Results.Json(new { node = NodeRegistration.NodeId, status = "DOWN" }, statusCode: 503));

app.MapControllers();
app.Run();

// Declarat explicit public: testele de integrare (WebApplicationFactory<Program>) pornesc serviciul prin această clasă
public partial class Program;
