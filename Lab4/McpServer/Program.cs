using McpServer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

// Server MCP (Model Context Protocol) local pentru Data Warehouse-ul din Azure.
//
// Agentul (Claude Desktop / Claude Code) pornește acest program și vorbește cu el prin stdin/stdout
// (transportul „stdio” din MCP). La conectare, serverul îi trimite lista de tool-uri: nume, descriere
// și parametri (JSON Schema). Agentul citește descrierile, alege singur tool-ul potrivit pentru cererea
// scrisă de om („dă-mi toți angajații din IT”), completează parametrii și îl apelează.
// Fiecare tool face o cerere HTTP la gateway-ul din Azure Container Apps.
var builder = Host.CreateApplicationBuilder(args);

// stdout e rezervat mesajelor MCP (JSON-RPC): toate logurile merg pe stderr
builder.Logging.AddConsole(o => o.LogToStandardErrorThreshold = LogLevel.Trace);

var gatewayUrl = Environment.GetEnvironmentVariable("GATEWAY_URL")
                 ?? "https://gateway.calmisland-1decd281.westeurope.azurecontainerapps.io";
var syncUrl = Environment.GetEnvironmentVariable("SYNC_URL")
              ?? "https://sync.calmisland-1decd281.westeurope.azurecontainerapps.io";

builder.Services.AddSingleton(new GatewayClient(
    new HttpClient { BaseAddress = new Uri(gatewayUrl), Timeout = TimeSpan.FromSeconds(30) },
    new HttpClient { BaseAddress = new Uri(syncUrl), Timeout = TimeSpan.FromSeconds(30) }));

builder.Services
    .AddMcpServer(o => o.ServerInfo = new() { Name = "padlab4-warehouse", Version = "1.0.0" })
    .WithStdioServerTransport()
    .WithToolsFromAssembly(); // găsește toate metodele marcate cu [McpServerTool]

await builder.Build().RunAsync();
