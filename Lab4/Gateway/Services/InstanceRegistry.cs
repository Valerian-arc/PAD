using System.Collections.Concurrent;
using Yarp.ReverseProxy.Configuration;
using Yarp.ReverseProxy.Health;
using Yarp.ReverseProxy.LoadBalancing;

namespace Gateway.Services;

// Service discovery – partea gateway-ului (registrul de servicii).
// Nodurile DW se anunță singure: POST /registry/instances { id, url } la fiecare 3 s (heartbeat).
// La fiecare schimbare a listei, configurația YARP e actualizată din mers, deci round-robin-ul
// lucrează imediat cu noua listă – fără restart și fără adrese de noduri scrise în gateway.
//
// Două mecanisme scot un nod căzut:
//   1. health check activ (YARP): GET /health la fiecare 2 s; 2 eșecuri la rând → nodul iese din rotație,
//      iar când /health răspunde iar OK nodul revine singur;
//   2. heartbeat lipsă > 15 s → nodul e șters complet din registru.
public class InstanceRegistry(InMemoryConfigProvider yarp, ILogger<InstanceRegistry> log) : BackgroundService
{
    public const string ClusterId = "dw-cluster";
    private static readonly TimeSpan HeartbeatTimeout = TimeSpan.FromSeconds(15);

    public record Instance(string Id, string Url, DateTime RegisteredAt, DateTime LastHeartbeat);

    private readonly ConcurrentDictionary<string, Instance> _instances = new();
    private readonly Lock _configLock = new();

    public IReadOnlyCollection<Instance> All => _instances.Values.OrderBy(i => i.Id).ToList();

    // Rutele gateway-ului: tot ce începe cu /employees merge spre nodurile DW
    public static readonly IReadOnlyList<RouteConfig> Routes =
    [
        new RouteConfig
        {
            RouteId = "employees",
            ClusterId = ClusterId,
            Match = new RouteMatch { Path = "/employees/{**rest}" }
        }
    ];

    public static ClusterConfig Cluster(IEnumerable<Instance> instances) => new()
    {
        ClusterId = ClusterId,
        LoadBalancingPolicy = LoadBalancingPolicies.RoundRobin,
        // un nod care nu răspunde în 2 s = eșec (circuit breaker + retry pe alt nod)
        HttpRequest = new Yarp.ReverseProxy.Forwarder.ForwarderRequestConfig { ActivityTimeout = TimeSpan.FromSeconds(2) },
        HealthCheck = new HealthCheckConfig
        {
            Active = new ActiveHealthCheckConfig
            {
                Enabled = true,
                Interval = TimeSpan.FromSeconds(2),
                Timeout = TimeSpan.FromSeconds(1),
                Policy = HealthCheckConstants.ActivePolicy.ConsecutiveFailures,
                Path = "/health"
            },
            AvailableDestinationsPolicy = HealthCheckConstants.AvailableDestinations.HealthyOrPanic
        },
        Metadata = new Dictionary<string, string> { ["ConsecutiveFailuresHealthPolicy.Threshold"] = "2" },
        Destinations = instances.ToDictionary(i => i.Id, i => new DestinationConfig { Address = i.Url })
    };

    public void Register(string id, string url)
    {
        var now = DateTime.UtcNow;
        var isNew = false;
        _instances.AddOrUpdate(id,
            _ => { isNew = true; return new Instance(id, url, now, now); },
            (_, old) =>
            {
                if (old.Url != url) isNew = true;
                return old with { Url = url, LastHeartbeat = now };
            });

        if (isNew)
        {
            log.LogInformation("Service discovery: nod nou {Id} → {Url}", id, url);
            Publish();
        }
    }

    public bool Remove(string id, string reason)
    {
        if (!_instances.TryRemove(id, out _)) return false;
        log.LogWarning("Service discovery: nodul {Id} scos din registru ({Reason})", id, reason);
        Publish();
        return true;
    }

    private void Publish()
    {
        lock (_configLock)
        {
            yarp.Update(Routes, [Cluster(_instances.Values)]);
            log.LogInformation("Noduri DW în registru ({Count}): {Nodes}", _instances.Count,
                _instances.IsEmpty ? "niciunul" : string.Join(", ", _instances.Keys.Order()));
        }
    }

    // Curățenie: nodurile fără heartbeat de prea mult timp sunt uitate
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(3));
        while (await timer.WaitForNextTickAsync(ct))
            foreach (var i in _instances.Values)
                if (DateTime.UtcNow - i.LastHeartbeat > HeartbeatTimeout)
                    Remove(i.Id, $"fără heartbeat de {HeartbeatTimeout.TotalSeconds:0} s");
    }
}
