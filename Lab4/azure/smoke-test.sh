#!/usr/bin/env bash
# Teste pe sistemul din cloud (smoke tests), rulate după fiecare deploy în Azure.
# Verifică sistemul real, prin adresele publice, așa cum îl folosește un client.
# Folosire:  ./smoke-test.sh            (adresele implicite)
#            DOMAIN=xxx.azurecontainerapps.io ./smoke-test.sh
set -uo pipefail

DOMAIN=${DOMAIN:-calmisland-1decd281.westeurope.azurecontainerapps.io}
GATEWAY=https://gateway.$DOMAIN
FAILED=0
BODY=$(mktemp); trap 'rm -f "$BODY"' EXIT

ok()   { echo "  ✔ $1"; }
fail() { echo "  ✖ $1"; FAILED=1; }

# După un deploy containerele repornesc, iar nodurile se reînregistrează în gateway: așteptăm până la 3 minute
echo "▶ Aștept ca gateway-ul să vadă toate cele 3 noduri UP…"
for i in $(seq 1 36); do
  up=$(curl -s --max-time 5 "$GATEWAY/registry/instances" | grep -o '"health":"Healthy"\|"health":"UP"' | wc -l | tr -d ' ')
  [ "$up" = "3" ] && break
  sleep 5
done

echo "▶ 1. Service discovery"
[ "$up" = "3" ] && ok "3 noduri înregistrate și sănătoase" || fail "doar $up/3 noduri UP"

echo "▶ 2. Fiecare nod DW răspunde direct pe adresa lui"
for wh in wh1 wh2 wh3; do
  body=$(curl -s --max-time 10 "https://$wh.$DOMAIN/health")
  echo "$body" | grep -q '"status":"UP"' && ok "$wh: $body" || fail "$wh: ${body:-fără răspuns}"
done

echo "▶ 3. GET /employees prin gateway"
code=$(curl -s -o "$BODY" -w "%{http_code}" --max-time 10 "$GATEWAY/employees?limit=5")
[ "$code" = "200" ] && grep -q '"name"' "$BODY" && ok "200 OK, angajați primiți" || fail "HTTP $code"

echo "▶ 4. Round-robin între noduri"
nodes=$(for i in $(seq 1 9); do
  curl -s -o /dev/null -D - --max-time 10 -H "X-Bypass-Cache: true" "$GATEWAY/employees?limit=1&rr=$i" \
    | grep -i '^x-served-by' | awk '{print $2}' | tr -d '\r'
done | sort -u | tr '\n' ' ')
[ "$(echo $nodes | wc -w | tr -d ' ')" = "3" ] && ok "cereri servite de: $nodes" || fail "servite doar de: ${nodes:-niciun nod}"

echo "▶ 5. Sync: un angajat creat prin gateway ajunge în toate warehouse-urile"
id="smoke-$(date +%s)"
curl -s -o /dev/null --max-time 10 -X POST "$GATEWAY/employees" -H "Content-Type: application/json" \
  -d "{\"id\":\"$id\",\"name\":\"Smoke Test\",\"position\":\"CI\",\"department\":\"QA\",\"salary\":1}"
for wh in wh1 wh2 wh3; do
  for i in $(seq 1 10); do
    code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 5 "https://$wh.$DOMAIN/employees/$id")
    [ "$code" = "200" ] && break; sleep 2
  done
  [ "$code" = "200" ] && ok "$wh îl are" || fail "$wh nu îl are (HTTP $code)"
done
curl -s -o /dev/null --max-time 10 -X DELETE "$GATEWAY/employees/$id" # curățenie

echo ""
if [ $FAILED = 0 ]; then echo "✔ Toate testele pe cloud au trecut."; else echo "✖ Unele teste pe cloud au picat."; fi
exit $FAILED
