using DwNode.Services;
using EphemeralMongo;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace IntegrationTests;

// Pornește serviciul DwNode întreg (pipeline HTTP, controller, serializare JSON/XML, repository)
// legat la un MongoDB real, pornit doar pe durata testelor (EphemeralMongo – fără Docker).
public class DwNodeFactory : WebApplicationFactory<Program>, IAsyncLifetime
{
    private IMongoRunner? _mongo;

    public async Task InitializeAsync()
    {
        _mongo = await MongoRunner.RunAsync(new MongoRunnerOptions { UseSingleNodeReplicaSet = true });
    }

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        builder.UseSetting("Mongo:ConnectionString", _mongo!.ConnectionString);
        builder.UseSetting("Mongo:Database", "PadLab4Tests");

        // În teste nodul nu are la ce gateway să se înregistreze: oprim heartbeat-ul spre gateway
        builder.ConfigureServices(services =>
        {
            var registration = services.Single(d => d.ImplementationType == typeof(NodeRegistration));
            services.Remove(registration);
        });
    }

    async Task IAsyncLifetime.DisposeAsync()
    {
        await base.DisposeAsync();
        _mongo?.Dispose();
    }
}
