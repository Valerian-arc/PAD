#!/bin/bash
# Adaugă (sau șterge) un warehouse în Kubernetes cu o singură comandă.
#   ./k8s/add-warehouse.sh 4            adaugă wh4  (mongo-express pe http://localhost:30084)
#   ./k8s/add-warehouse.sh 4 remove     șterge wh4
# Gateway-ul nu trebuie modificat: noul nod se înregistrează singur (service discovery).
# Sync-ul primește adresa noii baze și copiază automat datele existente în ea.
set -e
cd "$(dirname "$0")"

N="$1"
if ! [[ "$N" =~ ^[4-9]$ ]]; then
  echo "Folosire: ./k8s/add-warehouse.sh <număr 4-9> [remove]"; exit 1
fi
WH="wh$N"
FILE="3$((N-1))-$WH.yaml"
SYNC_LINE="            - { name: Warehouses__$WH, value: \"mongodb://$WH-db-0.$WH-db:27017,$WH-db-1.$WH-db:27017,$WH-db-2.$WH-db:27017/?replicaSet=rs-$WH\" }"

if [ "$2" = "remove" ]; then
  echo "==> șterg $WH"
  [ -f "$FILE" ] && kubectl delete -f "$FILE" --ignore-not-found
  rm -f "$FILE"
  sed -i '' "/  - $FILE/d" kustomization.yaml
  sed -i '' "/Warehouses__$WH,/d" 40-sync.yaml
  kubectl apply -k . >/dev/null
  kubectl -n padlab3 rollout status deploy/sync --timeout=120s
  echo "Gata: $WH a fost șters."
  exit 0
fi

echo "==> creez $FILE (copie a lui wh3 cu numele $WH)"
sed -e "s/wh3/$WH/g" -e "s/30083/3008$N/" 32-wh3.yaml > "$FILE"

grep -q "  - $FILE" kustomization.yaml || sed -i '' "s/^  - 40-sync.yaml/  - $FILE\\
  - 40-sync.yaml/" kustomization.yaml
grep -q "Warehouses__$WH," 40-sync.yaml || awk -v line="$SYNC_LINE" '{print} /Warehouses__wh3,/{print line}' 40-sync.yaml > 40-sync.tmp && mv 40-sync.tmp 40-sync.yaml

echo "==> aplic în Kubernetes"
kubectl apply -k . >/dev/null
kubectl -n padlab3 wait --for=condition=complete "job/$WH-init" --timeout=300s
kubectl -n padlab3 rollout status "deploy/$WH-api" deploy/sync --timeout=180s

cat <<MSG

Gata: $WH rulează.
  În Postman: "Nodurile înregistrate" arată acum și $WH, round-robin trece și prin el.
  mongo-express pentru $WH: http://localhost:3008$N
  Ștergere: ./k8s/add-warehouse.sh $N remove
MSG
