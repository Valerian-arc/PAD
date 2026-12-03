using System.Net;
using System.Net.Sockets;

namespace DwNode.Services;

// Service discovery – partea nodului: nodul se anunță singur la gateway.
//   POST   {gateway}/registry/instances  { id, url }   la pornire și apoi la fiecare 3 s (heartbeat)
//   DELETE {gateway}/registry/instances/{id}           la oprire normală
// Nicio adresă de nod nu e scrisă în gateway: gateway-ul află de noduri doar din aceste mesaje.
// Dacă nodul cade brusc, gateway-ul îl scoate din rotație prin health check (GET /health)
// și îl uită complet când heartbeat-ul lipsește prea mult.
public class NodeRegistration(IHttpClientFactory http, IConfiguration cfg, ILogger<NodeRegistration> log)
    : BackgroundService
{
    // Numele nodului: din config (ex. "wh1"); altfel numele mașinii (= id-ul containerului / pod-ului)
    public static string NodeId { get; private set; } = Environment.MachineName;

    private string _gateway = "";

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        NodeId = cfg["Node:Id"] is { Length: > 0 } id ? id : Environment.MachineName;
        _gateway = cfg["Gateway:Url"]!.TrimEnd('/');
        var url = cfg["Node:AdvertiseUrl"] is { Length: > 0 } adv
            ? adv
            : $"http://{GetOwnIp()}:{cfg.GetValue("Node:Port", 8080)}";

        var client = http.CreateClient();
        client.Timeout = TimeSpan.FromSeconds(2);
        var registered = false;

        while (!ct.IsCancellationRequested)
        {
            try
            {
                var r = await client.PostAsJsonAsync($"{_gateway}/registry/instances", new { id = NodeId, url }, ct);
                r.EnsureSuccessStatusCode();
                if (!registered) log.LogInformation("Nodul {Id} ({Url}) s-a înregistrat în gateway", NodeId, url);
                registered = true;
            }
            catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException && !ct.IsCancellationRequested)
            {
                if (registered || !_warned) log.LogWarning("Gateway indisponibil, reîncerc înregistrarea: {Msg}", ex.Message);
                _warned = true;
                registered = false;
            }

            try { await Task.Delay(TimeSpan.FromSeconds(3), ct); }
            catch (OperationCanceledException) { break; }
        }
    }

    private bool _warned;

    public override async Task StopAsync(CancellationToken ct)
    {
        await base.StopAsync(ct);
        try
        {
            var client = http.CreateClient();
            client.Timeout = TimeSpan.FromSeconds(2);
            await client.DeleteAsync($"{_gateway}/registry/instances/{NodeId}", ct);
            log.LogInformation("Nodul {Id} s-a scos din gateway", NodeId);
        }
        catch { /* gateway-ul îl scoate oricum după health check / heartbeat lipsă */ }
    }

    // IP-ul containerului / pod-ului în rețea: folosit când nu e dată o adresă explicită
    private static string GetOwnIp() =>
        Dns.GetHostAddresses(Dns.GetHostName())
           .First(a => a.AddressFamily == AddressFamily.InterNetwork && !IPAddress.IsLoopback(a))
           .ToString();
}
