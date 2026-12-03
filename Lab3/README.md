# PAD Lab 3 – Data Warehouse distribuit în spatele unui API Gateway (.NET 10)

Clientul (Postman) vorbește **doar cu gateway-ul** (`http://localhost:5100`). Nu știe câte noduri
Data Warehouse (DW) există, unde rulează sau ce bază de date are fiecare.

```
                      ┌──────────── gateway :5100 (YARP) ────────────┐
Postman ──HTTP──────► │ cache Redis · prioritate · circuit breaker   │──► wh1-api ──► rs-wh1: wh1-db-1 (PRIMARY), wh1-db-2, wh1-db-3
                      │ retry · round-robin · service discovery      │──► wh2-api ──► rs-wh2: wh2-db-1, wh2-db-2, wh2-db-3
                      │ health check                                 │──► wh3-api ──► rs-wh3: wh3-db-1, wh3-db-2, wh3-db-3
                      └──────────────┬───────────────────────────────┘
                                     └──► Redis (cache + evidența clienților)
          sync ── change streams ──► ține identice bazele wh1 / wh2 / wh3
```

| Proiect | Rol |
|---|---|
| `DwNode/` | API REST (CRUD complet) peste MongoDB; JSON + XML; se înregistrează singur în gateway |
| `Gateway/` | API Gateway pe **YARP** (reverse proxy gata făcut de la Microsoft): service discovery, health check, round-robin, cache Redis, prioritate, circuit breaker + retry |
| `Sync/` | sincronizează bazele de date ale warehouse-urilor (MongoDB change streams) |
| `infra/mongo/` | inițializarea replica set-urilor + **scriptul de populare** (`seed.js`, 20 de angajați) |
| `postman/` | colecția Postman cu toate cererile |
| `docker-compose.yml`, `k8s/` | rulare în Docker / Kubernetes |

## Pornire

Ai nevoie de Docker Desktop (6–8 GB RAM alocați) și de Postman.

```bash
cd ~/Desktop/PadLab3
docker compose up -d --build     # pornește simultan tot: 9 baze, 3 API-uri, gateway, Redis, sync, UI-uri
docker compose ps                # whN-init trebuie să fie "Exited (0)", restul "running"
docker compose down -v           # oprire + ștergerea datelor (la următoarea pornire seed-ul reîncarcă datele)
```

La prima pornire build-ul durează câteva minute. Apoi, în Postman: **Import** → `postman/PadLab3.postman_collection.json`.

### Adrese (totul e deschis, nimic ascuns)

| Ce | Adresă |
|---|---|
| **Gateway** (singura adresă de care are nevoie clientul) | http://localhost:5100 |
| UI baza wh1 / wh2 / wh3 (mongo-express) | http://localhost:8081 · 8082 · 8083 → `PadLab3` → `employees` |
| UI cache Redis (Redis Commander) | http://localhost:8090 |
| Starea sincronizării | http://localhost:5200/status |
| Nodurile din registrul gateway-ului | http://localhost:5100/registry/instances |
| API-urile direct (doar diagnostic) | http://localhost:5101 · 5102 · 5103 |
| MongoDB Compass | `mongodb://localhost:27011/?directConnection=true` (wh1-db-1; 27012, 27013 · wh2: 27021–27023 · wh3: 27031–27033) |

## API (fără verbe în URL)

| Metodă | URL | Rezultat |
|---|---|---|
| GET | `/employees?offset=0&limit=10&department=IT&updatedSince=2026-01-02T00:00:00Z` | listă (paginare, filtre); `X-Total-Count` |
| GET | `/employees/{id}` | un angajat / 404 |
| POST | `/employees` | creare, id generat → `201` + `Location: /employees/{id}` |
| PUT | `/employees/{id}` | creare (`201`) sau înlocuire (`200`) |
| DELETE | `/employees/{id}` | `204` / `404` |

**JSON sau XML:** formatul răspunsului cu `Accept: application/xml` sau `?format=xml`; formatul cererii cu
`Content-Type: application/xml`. Se pot combina (trimiți JSON, primești XML).

```xml
<Employee><Name>Ion</Name><Position>Dev</Position><Department>IT</Department><Salary>2000</Salary></Employee>
```

**Headerele răspunsului** arată ce s-a întâmplat în gateway:

| Header | Semnificație |
|---|---|
| `X-Served-By` | nodul DW care a răspuns (`wh1` / `wh2` / `wh3`) |
| `X-Cache` | `MISS` (de la nod, salvat în Redis) · `HIT` (din Redis) · `BYPASS` |
| `X-Attempts`, `X-Tried-Nodes` | câte noduri au fost încercate (retry după circuit breaker) |
| `X-Priority`, `X-Queue-Wait-Ms`, `X-Admission-Order` | prioritatea cererii și cât a așteptat în coadă |

Headere pe care le poți trimite: `X-Priority: high|normal|low`, `X-Bypass-Cache: true`,
`X-Simulate-Delay-Ms: 3000` + `X-Simulate-Delay-Node: wh1` (doar wh1 întârzie – pentru demo circuit breaker).

## Cum e rezolvată fiecare cerință

### Nota 5 – API REST + NoSQL + JSON/XML + CRUD
- **NoSQL:** MongoDB (bază de tip *document*). Fiecare angajat e un document în colecția `employees`.
- **CRUD complet** în `DwNode/Controllers/EmployeesController.cs`; URL-ul conține doar resursa (`/employees`),
  acțiunea e dată de metoda HTTP.
- **JSON și XML** (`AddXmlSerializerFormatters`): clientul alege formatul.
- **Concurență:** Kestrel procesează fiecare cerere pe un fir din thread pool (thread-per-request);
  `IMongoCollection` e thread-safe; în gateway: `ConcurrentDictionary`, `Interlocked`, `lock`.

### Nota 8 – scalabilitate
- **3 API-uri, fiecare cu baza lui de date:** `wh1-api` → `rs-wh1`, `wh2-api` → `rs-wh2`, `wh3-api` → `rs-wh3`.
- **Sincronizarea bazelor** (`Sync/SyncManager.cs`). Sensul ei: fiindcă cererile se împart round-robin,
  un angajat creat prin wh1 trebuie să existe și în wh2/wh3, altfel clientul ar primi rezultate diferite
  de la o cerere la alta. Sync ascultă **change stream**-ul fiecărei baze (Mongo îi trimite fiecare
  insert/update/delete) și aplică modificarea în celelalte baze. Conflicte: *last-writer-wins* după `UpdatedAt`.
  Fără bucle: un document deja identic nu se mai scrie. Dacă o bază e căzută, modificările așteaptă într-o
  coadă și se aplică la revenire; la reconectare se face și o copie completă.
- **Gateway gata făcut:** YARP (echivalentul .NET pentru Ocelot / nginx), configurat din cod (`Gateway/Program.cs`).
- **Service discovery:** fiecare API se anunță singur la pornire, `POST /registry/instances {id, url}`,
  repetat la 3 s (heartbeat); la oprire face `DELETE`. În gateway nu e scrisă nicio adresă de nod
  (`Gateway/Services/InstanceRegistry.cs`).
- **Health check:** YARP face `GET /health` pe fiecare nod la 2 s; 2 eșecuri → nodul `DOWN` iese din
  rotație; când revine, intră singur înapoi. `/health` întoarce 503 dacă nodul nu-și vede baza.
  Fără heartbeat 15 s → nodul e șters din registru.
- **Round-robin:** politica `RoundRobin` din YARP; `X-Served-By` arată nodurile pe rând.
- **Cache Redis** (`Gateway/Middleware/RedisCacheMiddleware.cs`): doar `GET 200`, **expiră după 30 s**;
  cheia conține URL-ul + formatul (JSON/XML). Orice scriere crește `cache:version` → tot cache-ul vechi
  devine invalid instant.
- **Pornire simultană** a tuturor microserviciilor și bazelor: `docker compose up`; containerele `whN-init`
  creează replica set-ul și rulează **scriptul de populare** `infra/mongo/seed.js` (20 de angajați, de fiecare dată).
- **UI pentru baze:** mongo-express (8081–8083), Redis Commander (8090), plus Compass.

### Bonusuri
- **Docker + Kubernetes:** vezi secțiunea de mai jos.
- **XML și JSON la alegere:** da (vezi mai sus).
- **Prioritate** (`Gateway/Services/PriorityGate.cs`): gateway-ul trimite cel mult 4 cereri simultan spre
  noduri; restul așteaptă într-o `PriorityQueue` ordonată după `X-Priority`, apoi după sosire.
  Demo: `POST /priority-tests` – 16 cereri `low` lente + o cerere `high` trimisă ultima: `high` e
  primită la procesare a 5-a (imediat după primele 4), înaintea celor 12 `low` care așteptau.
- **Circuit breaker + retry** (`Gateway/Services/CircuitBreakers.cs` + `Program.cs`): gateway-ul ține minte
  cererea (metodă, URL, headere, corp). Dacă nodul nu răspunde în **2 s**, conexiunea e tăiată și
  **aceeași cerere e retrimisă la alt nod** – clientul primește răspunsul normal (`X-Attempts: 2`).
  După 2 eșecuri la rând circuitul nodului devine `OPEN` (ocolit 15 s), apoi `HALF_OPEN` (o cerere de probă),
  apoi `CLOSED`. Un `POST` retrimis nu creează duplicate: gateway-ul pune un `X-Request-Id`, folosit ca id.
- **Replicare (1 + 2) cu alegerea masterului:** baza fiecărui warehouse e un **replica set de 3 membri**:
  1 PRIMARY + 2 SECONDARY (backup). Scrierile se confirmă cu `w=majority`. Dacă PRIMARY-ul cade,
  ceilalți doi **votează un nou master** (în ~1–10 s), iar API-ul continuă să meargă.

## Scenarii de demonstrație

```bash
# 1. Round-robin + cache: rulează în Postman "GET → MISS, apoi HIT" de 2 ori; apoi "Round-robin" de 3 ori.

# 2. Un nod cade → health check îl scoate, cererile merg la celelalte; pornit la loc → revine singur
docker compose stop wh2-api          # Postman: GET /registry/instances → wh2 dispare / DOWN
docker compose start wh2-api

# 3. Circuit breaker cu un nod care NU răspunde (acceptă conexiunea, dar tace)
docker compose pause wh1-api         # GET /employees/3 de câteva ori: X-Attempts: 2, X-Tried-Nodes: wh1,wh3
docker compose unpause wh1-api       # sau din Postman, folderul 5 (X-Simulate-Delay-Node: wh1)

# 4. Alegerea unui nou master
docker exec padlab3-wh1-db-1-1 mongosh --quiet --eval 'rs.status().members.map(m=>m.name+" "+m.stateStr)'
docker compose stop wh1-db-1         # după câteva secunde alt membru devine PRIMARY; CRUD merge în continuare
docker exec padlab3-wh1-db-2-1 mongosh --quiet --eval 'rs.status().members.map(m=>m.name+" "+m.stateStr)'
docker compose start wh1-db-1        # revine ca SECONDARY (apoi preia iar rolul, având prioritate 2)

# 5. Sincronizare: creează un angajat prin gateway și verifică în mongo-express 8081, 8082 și 8083
#    (sau în Postman, folderul 7). Starea: http://localhost:5200/status
```

## Docker și Kubernetes

**Docker:** fiecare proiect .NET are un `Dockerfile` multi-stage (compilare cu SDK, rulare cu runtime-ul mic).
`docker-compose.yml` descrie tot sistemul; serviciile se găsesc între ele după nume (DNS-ul rețelei Docker).

**Kubernetes** (Docker Desktop → Settings → Kubernetes → Enable). Oprește întâi compose-ul (RAM):

```bash
docker compose stop
./k8s/deploy.sh                 # construiește imaginile și aplică manifestele (namespace padlab3)
kubectl -n padlab3 get pods
./k8s/deploy.sh down            # șterge tot
./k8s/add-warehouse.sh 4        # adaugă wh4 (se înregistrează singur la gateway, Sync îi copiază datele)
./k8s/add-warehouse.sh 4 remove # îl șterge
```

- Mongo pentru fiecare warehouse = **StatefulSet** cu 3 pod-uri + **Service headless** (nume DNS stabile
  `wh1-db-0.wh1-db`, necesare replica set-ului); `Job` de inițializare cu scripturile din `ConfigMap`.
- API-uri, gateway, sync, Redis, UI-uri = **Deployment** + **Service**.
- Adrese: gateway http://localhost:30100, sync 30200, mongo-express 30081–30083, Redis UI 30090.

## Limitări cunoscute
- Numărul de warehouse-uri e fixat la 3 în `docker-compose.yml` (pentru unul nou se copiază un bloc).
- Sync ține coada în memorie: dacă Sync e oprit, la repornire face o copie completă, dar **ștergerile**
  făcute cât era oprit se pot pierde.
- Registrul gateway-ului e în memorie; după un restart al gateway-ului nodurile se reînregistrează în ≤ 3 s.
- Headerele `X-Simulate-Delay-*` există doar pentru demonstrații.
