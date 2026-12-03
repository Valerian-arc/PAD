using DwNode.Data;
using DwNode.Models;
using Microsoft.AspNetCore.Mvc;

namespace DwNode.Controllers;

// Controller: mapează cererile HTTP pe operațiile serviciului DW.
// URL-urile conțin doar substantive (resursa /employees); acțiunea e dată de metoda HTTP:
//   GET    /employees          listă (paginare + filtre)
//   GET    /employees/{id}     un angajat
//   POST   /employees          creare, id generat         → 201 + Location
//   PUT    /employees/{id}     creare sau înlocuire        → 201 / 200
//   DELETE /employees/{id}     ștergere                    → 204 / 404
// Formatul răspunsului (JSON/XML) se alege cu header-ul Accept sau ?format=xml|json;
// formatul cererii se alege cu Content-Type: application/json | application/xml.
[ApiController]
[Route("employees")]
public class EmployeesController(EmployeeRepository repo) : ControllerBase
{
    [HttpGet]
    public async Task<ActionResult<List<Employee>>> GetPage(
        int offset = 0, int limit = 10, string? department = null, DateTime? updatedSince = null)
    {
        if (offset < 0 || limit is < 1 or > 100)
            return Problem("offset >= 0, limit între 1 și 100", statusCode: 400);

        var (items, total) = await repo.GetPageAsync(offset, limit, department, updatedSince?.ToUniversalTime());
        Response.Headers["X-Total-Count"] = total.ToString();
        return items;
    }

    [HttpGet("{id}")]
    public async Task<ActionResult<Employee>> GetById(string id)
    {
        var e = await repo.GetByIdAsync(id);
        return e is null ? NotFound() : e;
    }

    [HttpPost]
    public async Task<ActionResult<Employee>> Create(Employee e)
    {
        // Gateway-ul pune un X-Request-Id unic pe fiecare cerere și îl păstrează la retry:
        // folosit ca id, un POST retrimis la alt nod nu creează un al doilea angajat
        var requestId = Request.Headers["X-Request-Id"].ToString();
        e.Id = string.IsNullOrWhiteSpace(e.Id)
            ? (string.IsNullOrWhiteSpace(requestId) ? Guid.NewGuid().ToString("N") : requestId)
            : e.Id;

        var (saved, _) = await repo.InsertAsync(e);
        return Created($"/employees/{saved.Id}", saved); // URL relativ: clientul nu află adresa nodului
    }

    [HttpPut("{id}")]
    public async Task<ActionResult<Employee>> Put(string id, Employee e)
    {
        e.Id = id;
        var created = await repo.UpsertAsync(e);
        return created ? Created($"/employees/{id}", e) : Ok(e);
    }

    [HttpDelete("{id}")]
    public async Task<IActionResult> Delete(string id) =>
        await repo.DeleteAsync(id) ? NoContent() : NotFound();
}
