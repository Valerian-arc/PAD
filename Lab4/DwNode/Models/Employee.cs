using MongoDB.Bson.Serialization.Attributes;

namespace DwNode.Models;

// Clasă publică cu constructor implicit: cerută de XmlSerializer pentru XML (cerere și răspuns).
// Id-ul e string: fiecare warehouse are baza lui, deci un contor numeric local ar da coliziuni
// între warehouse-uri; un id nou se generează ca GUID (sau vine de la gateway în X-Request-Id).
[BsonIgnoreExtraElements]
public class Employee
{
    [BsonId] // Id-ul angajatului devine _id în MongoDB
    public string Id { get; set; } = "";
    public string Name { get; set; } = "";
    public string Position { get; set; } = "";
    public string Department { get; set; } = "";
    public double Salary { get; set; }

    // Momentul ultimei modificări: după el serviciul Sync decide care versiune e mai nouă
    // (last-writer-wins) și după el clientul poate cere doar modificările (?updatedSince=)
    public DateTime UpdatedAt { get; set; }
}
