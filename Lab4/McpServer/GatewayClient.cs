using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace McpServer;

// Clientul HTTP spre sistemul din Azure: gateway-ul (singurul punct de intrare) și serviciul sync.
public class GatewayClient(HttpClient gateway, HttpClient sync)
{
    private static readonly JsonSerializerOptions Pretty = new() { WriteIndented = true };

    public record Result(HttpStatusCode Status, JsonNode? Body, string? ServedBy, string? Cache, string? Total);

    public async Task<Result> SendAsync(HttpMethod method, string path, object? body = null, CancellationToken ct = default)
    {
        using var req = new HttpRequestMessage(method, path);
        req.Headers.Accept.ParseAdd("application/json");
        if (body is not null) req.Content = JsonContent.Create(body);

        using var res = await gateway.SendAsync(req, ct);
        var text = await res.Content.ReadAsStringAsync(ct);
        JsonNode? json = null;
        if (!string.IsNullOrWhiteSpace(text))
            try { json = JsonNode.Parse(text); } catch (JsonException) { json = JsonValue.Create(text); }

        return new Result(res.StatusCode, json, Header(res, "X-Served-By"), Header(res, "X-Cache"), Header(res, "X-Total-Count"));
    }

    public async Task<JsonNode?> GetSyncStatusAsync(CancellationToken ct) =>
        JsonNode.Parse(await sync.GetStringAsync("/status", ct));

    public static string ToJson(object? value) => JsonSerializer.Serialize(value, Pretty);

    private static string? Header(HttpResponseMessage res, string name) =>
        res.Headers.TryGetValues(name, out var v) ? v.FirstOrDefault() : null;
}
