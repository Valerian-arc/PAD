using System.ComponentModel;
using System.Net;
using System.Text.Json.Nodes;
using ModelContextProtocol.Server;

namespace McpServer;

// Tool-urile expuse agentului. Descrierile ([Description]) sunt citite de agent:
// după ele decide ce tool să apeleze și ce valori să pună în parametri.
[McpServerToolType]
public class EmployeeTools(GatewayClient api)
{
    [McpServerTool(Name = "get_all_employees", Title = "Toți angajații", ReadOnly = true)]
    [Description("Returnează lista tuturor angajaților din Data Warehouse-ul distribuit (Azure). " +
                 "Opțional filtrează după departament. Folosește acest tool când utilizatorul cere toți angajații, " +
                 "o listă de angajați sau angajații dintr-un departament.")]
    public async Task<string> GetAllEmployees(
        [Description("Departamentul după care se filtrează, exact cum e scris în date: IT, HR, Finance, Management, Marketing, Sales, QA. Lasă gol pentru toți.")]
        string? department = null,
        CancellationToken ct = default)
    {
        // Gateway-ul dă maximum 100 de angajați pe pagină: cerem pagină după pagină până îi luăm pe toți
        var all = new JsonArray();
        var servedBy = new HashSet<string>();
        for (var offset = 0; ; offset += 100)
        {
            var query = $"/employees?offset={offset}&limit=100" +
                        (string.IsNullOrWhiteSpace(department) ? "" : $"&department={Uri.EscapeDataString(department)}");
            var r = await api.SendAsync(HttpMethod.Get, query, ct: ct);
            if (r.Status != HttpStatusCode.OK) return Error(r);
            if (r.ServedBy is not null) servedBy.Add(r.ServedBy);

            var page = r.Body!.AsArray();
            foreach (var e in page) all.Add(e!.DeepClone());
            if (page.Count < 100) break;
        }

        return GatewayClient.ToJson(new { count = all.Count, servedBy, employees = all });
    }

    [McpServerTool(Name = "get_employee", Title = "Un angajat după id", ReadOnly = true)]
    [Description("Returnează un singur angajat după id-ul lui. Folosește-l când utilizatorul indică un id concret.")]
    public async Task<string> GetEmployee(
        [Description("Id-ul angajatului, de exemplu \"7\".")] string id,
        CancellationToken ct = default)
    {
        var r = await api.SendAsync(HttpMethod.Get, $"/employees/{Uri.EscapeDataString(id)}", ct: ct);
        return r.Status == HttpStatusCode.OK
            ? GatewayClient.ToJson(new { servedBy = r.ServedBy, cache = r.Cache, employee = r.Body })
            : Error(r);
    }

    [McpServerTool(Name = "create_employee", Title = "Adaugă angajat")]
    [Description("Creează un angajat nou. Id-ul îl generează sistemul. Angajatul ajunge automat (prin serviciul Sync) în toate cele 3 warehouse-uri.")]
    public async Task<string> CreateEmployee(
        [Description("Numele complet, de exemplu \"Ion Popescu\".")] string name,
        [Description("Funcția, de exemplu \"Backend Developer\".")] string position,
        [Description("Departamentul, de exemplu IT, HR, Finance, Management, Marketing, Sales.")] string department,
        [Description("Salariul lunar, număr pozitiv.")] double salary,
        CancellationToken ct = default)
    {
        if (salary < 0) return "Eroare: salariul nu poate fi negativ.";
        var r = await api.SendAsync(HttpMethod.Post, "/employees",
            new { name, position, department, salary }, ct);
        return r.Status == HttpStatusCode.Created
            ? GatewayClient.ToJson(new { message = "Angajat creat", servedBy = r.ServedBy, employee = r.Body })
            : Error(r);
    }

    [McpServerTool(Name = "update_employee", Title = "Modifică angajat", Idempotent = true)]
    [Description("Modifică datele unui angajat existent. Se trimit doar câmpurile care se schimbă; celelalte rămân cum erau.")]
    public async Task<string> UpdateEmployee(
        [Description("Id-ul angajatului de modificat.")] string id,
        [Description("Numele nou (opțional).")] string? name = null,
        [Description("Funcția nouă (opțional).")] string? position = null,
        [Description("Departamentul nou (opțional).")] string? department = null,
        [Description("Salariul nou (opțional).")] double? salary = null,
        CancellationToken ct = default)
    {
        var current = await api.SendAsync(HttpMethod.Get, $"/employees/{Uri.EscapeDataString(id)}", ct: ct);
        if (current.Status != HttpStatusCode.OK) return Error(current);

        var e = current.Body!.AsObject();
        var updated = new
        {
            name = name ?? (string?)e["name"],
            position = position ?? (string?)e["position"],
            department = department ?? (string?)e["department"],
            salary = salary ?? (double?)e["salary"]
        };
        var r = await api.SendAsync(HttpMethod.Put, $"/employees/{Uri.EscapeDataString(id)}", updated, ct);
        return r.Status is HttpStatusCode.OK or HttpStatusCode.Created
            ? GatewayClient.ToJson(new { message = "Angajat actualizat", before = e, after = r.Body })
            : Error(r);
    }

    [McpServerTool(Name = "delete_employee", Title = "Șterge angajat", Destructive = true)]
    [Description("Șterge definitiv un angajat după id (din toate warehouse-urile, prin Sync). " +
                 "Înainte de a-l apela, confirmă cu utilizatorul ce angajat se șterge.")]
    public async Task<string> DeleteEmployee(
        [Description("Id-ul angajatului de șters.")] string id,
        CancellationToken ct = default)
    {
        var r = await api.SendAsync(HttpMethod.Delete, $"/employees/{Uri.EscapeDataString(id)}", ct: ct);
        return r.Status == HttpStatusCode.NoContent ? $"Angajatul {id} a fost șters." : Error(r);
    }

    [McpServerTool(Name = "get_system_status", Title = "Starea sistemului din cloud", ReadOnly = true)]
    [Description("Arată starea infrastructurii din Azure: nodurile warehouse înregistrate în gateway (health check, " +
                 "circuit breaker) și starea sincronizării dintre bazele de date (câți angajați are fiecare warehouse).")]
    public async Task<string> GetSystemStatus(CancellationToken ct = default)
    {
        var nodes = await api.SendAsync(HttpMethod.Get, "/registry/instances", ct: ct);
        JsonNode? sync;
        try { sync = await api.GetSyncStatusAsync(ct); }
        catch (Exception ex) { sync = JsonValue.Create($"sync indisponibil: {ex.Message}"); }

        return GatewayClient.ToJson(new { gatewayNodes = nodes.Body, sync });
    }

    private static string Error(GatewayClient.Result r) =>
        $"Eroare de la gateway: HTTP {(int)r.Status} {r.Status}. {r.Body?.ToJsonString()}";
}
