#!/usr/bin/env bash
# Demonstrație pentru prezentare: round-robin și cache Redis pe gateway-ul din Azure.
# Folosire:  cd ~/Desktop/PAD/Lab4/azure && ./demo.sh
G=${GATEWAY:-https://gateway.calmisland-1decd281.westeurope.azurecontainerapps.io}

header() { grep -i "^$1:" | awk '{print $2}' | tr -d '\r'; }

echo "▶ 1. ROUND-ROBIN: 6 cereri la gateway (fără cache) – cine răspunde?"
for i in 1 2 3 4 5 6; do
  node=$(curl -s -o /dev/null -D - -H "X-Bypass-Cache: true" "$G/employees?limit=1&r=$i" | header X-Served-By)
  echo "   cererea $i → a răspuns nodul $node"
done
echo "   ⇒ gateway-ul împarte cererile pe rând între wh1, wh2, wh3"
echo ""

echo "▶ 2. CACHE REDIS: aceeași cerere de 2 ori"
q="$G/employees?department=IT&demo=$(date +%s)"   # cerere nouă de fiecare dată, ca prima să fie sigur MISS
for i in 1 2; do
  res=$(curl -s -o /dev/null -D - "$q")
  cache=$(echo "$res" | header X-Cache)
  node=$(echo "$res" | header X-Served-By); from=$(echo "$res" | header X-Cached-From)
  if [ "$cache" = "HIT" ]; then
    echo "   cererea $i → X-Cache: HIT  (răspuns direct din Redis, salvat inițial de la $from; niciun nod întrebat)"
  else
    echo "   cererea $i → X-Cache: $cache (nu era în cache → a răspuns nodul $node, răspunsul s-a salvat în Redis)"
  fi
done
