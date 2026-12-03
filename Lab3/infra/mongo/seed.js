// Script de populare: aceleași 20 de angajați în fiecare warehouse, la fiecare pornire.
// Rulează doar dacă colecția e goală (nu suprascrie ce ai adăugat tu).
// UpdatedAt e fix, deci datele sunt identice în toate bazele și Sync nu are ce copia.
const seedTime = ISODate("2026-01-01T00:00:00Z");
const employees = [
  ["1",  "Ion Popescu",        "Backend Developer",   "IT",         2500],
  ["2",  "Maria Rusu",         "Frontend Developer",  "IT",         2300],
  ["3",  "Andrei Ceban",       "DevOps Engineer",     "IT",         2800],
  ["4",  "Elena Munteanu",     "HR Manager",          "HR",         1900],
  ["5",  "Victor Lungu",       "QA Engineer",         "IT",         2000],
  ["6",  "Ana Cojocaru",       "Accountant",          "Finance",    1800],
  ["7",  "Mihai Botnari",      "Project Manager",     "Management", 3000],
  ["8",  "Cristina Sârbu",     "UX Designer",         "IT",         2200],
  ["9",  "Dumitru Rotaru",     "Data Engineer",       "IT",         2700],
  ["10", "Natalia Grosu",      "Recruiter",           "HR",         1600],
  ["11", "Sergiu Țurcanu",     "Security Engineer",   "IT",         2900],
  ["12", "Olga Bivol",         "Financial Analyst",   "Finance",    2100],
  ["13", "Alexandru Vrabie",   "Mobile Developer",    "IT",         2400],
  ["14", "Irina Moraru",       "Office Manager",      "Management", 1700],
  ["15", "Vlad Ciobanu",       "Team Lead",           "IT",         3300],
  ["16", "Diana Popa",         "Marketing Specialist","Marketing",  1900],
  ["17", "Nicolae Răileanu",   "Sales Manager",       "Sales",      2600],
  ["18", "Tatiana Leahu",      "Content Writer",      "Marketing",  1500],
  ["19", "Radu Bostan",        "System Administrator","IT",         2300],
  ["20", "Valentina Stratan",  "Payroll Specialist",  "Finance",    1800]
].map(([id, name, position, department, salary]) => ({
  _id: id, Name: name, Position: position, Department: department,
  Salary: Double(salary), UpdatedAt: seedTime
}));

const col = db.getSiblingDB("PadLab3").employees;
if (col.countDocuments() === 0) {
  col.insertMany(employees, { writeConcern: { w: "majority" } });
  print(`seed: ${employees.length} angajați inserați`);
} else {
  print(`seed: colecția are deja ${col.countDocuments()} documente, nu modific nimic`);
}
