using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using DwNode.Models;

namespace IntegrationTests;

// Teste de integrare: cereri HTTP reale prin tot serviciul DwNode până în MongoDB și înapoi.
public class EmployeesApiTests(DwNodeFactory factory) : IClassFixture<DwNodeFactory>
{
    private readonly HttpClient _client = factory.CreateClient();

    private static Employee NewEmployee(string name = "Ion Popescu") =>
        new() { Name = name, Position = "Developer", Department = "IT", Salary = 25000 };

    // 1. /health: nodul își vede baza de date → 200 și status UP
    [Fact]
    public async Task Health_CuBazaDeDatePornita_ReturneazaUp()
    {
        var res = await _client.GetAsync("/health");

        Assert.Equal(HttpStatusCode.OK, res.StatusCode);
        Assert.Contains("UP", await res.Content.ReadAsStringAsync());
    }

    // 2. POST creează angajatul (201 + Location), iar GET pe acea adresă îl găsește în MongoDB
    [Fact]
    public async Task Post_ApoiGet_ReturneazaAngajatulSalvat()
    {
        var post = await _client.PostAsJsonAsync("/employees", NewEmployee("Maria Rusu"));
        Assert.Equal(HttpStatusCode.Created, post.StatusCode);
        Assert.NotNull(post.Headers.Location);

        var saved = await _client.GetFromJsonAsync<Employee>(post.Headers.Location);
        Assert.NotNull(saved);
        Assert.Equal("Maria Rusu", saved.Name);
        Assert.Equal("IT", saved.Department);
    }

    // 3. PUT pe un id nou creează (201); al doilea PUT pe același id înlocuiește (200)
    [Fact]
    public async Task Put_CreeazaApoiActualizeaza()
    {
        var id = Guid.NewGuid().ToString("N");

        var first = await _client.PutAsJsonAsync($"/employees/{id}", NewEmployee());
        Assert.Equal(HttpStatusCode.Created, first.StatusCode);

        var update = NewEmployee();
        update.Salary = 30000;
        var second = await _client.PutAsJsonAsync($"/employees/{id}", update);
        Assert.Equal(HttpStatusCode.OK, second.StatusCode);

        var saved = await _client.GetFromJsonAsync<Employee>($"/employees/{id}");
        Assert.Equal(30000, saved!.Salary);
    }

    // 4. DELETE șterge (204); după aceea GET dă 404, iar un al doilea DELETE tot 404
    [Fact]
    public async Task Delete_StergeAngajatul()
    {
        var post = await _client.PostAsJsonAsync("/employees", NewEmployee("De Sters"));
        var location = post.Headers.Location!;

        Assert.Equal(HttpStatusCode.NoContent, (await _client.DeleteAsync(location)).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await _client.GetAsync(location)).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await _client.DeleteAsync(location)).StatusCode);
    }

    // 5. Același endpoint întoarce XML când clientul cere application/xml
    [Fact]
    public async Task Get_CuAcceptXml_ReturneazaXml()
    {
        await _client.PostAsJsonAsync("/employees", NewEmployee("Xml Test"));

        var req = new HttpRequestMessage(HttpMethod.Get, "/employees?limit=5");
        req.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/xml"));
        var res = await _client.SendAsync(req);

        Assert.Equal(HttpStatusCode.OK, res.StatusCode);
        Assert.Equal("application/xml", res.Content.Headers.ContentType?.MediaType);
        Assert.Contains("<ArrayOfEmployee", await res.Content.ReadAsStringAsync());
    }
}
