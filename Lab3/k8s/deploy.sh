#!/bin/bash
# Pornește tot sistemul în Kubernetes (Docker Desktop).
#   ./k8s/deploy.sh          construiește imaginile și aplică manifestele
#   ./k8s/deploy.sh down     șterge tot (namespace-ul padlab3)
set -e
cd "$(dirname "$0")/.."

if [ "$1" = "down" ]; then
  kubectl delete namespace padlab3 --ignore-not-found
  exit 0
fi

echo "==> construiesc imaginile (aceleași ca în docker compose)"
docker compose build wh1-api gateway sync

echo "==> copiez scripturile Mongo pentru ConfigMap"
mkdir -p k8s/mongo-scripts && cp infra/mongo/*.sh infra/mongo/*.js k8s/mongo-scripts/

echo "==> aplic manifestele"
kubectl apply -k k8s

echo "==> aștept ca replica set-urile să fie gata"
kubectl -n padlab3 wait --for=condition=complete job/wh1-init job/wh2-init job/wh3-init --timeout=300s
kubectl -n padlab3 rollout status deploy/wh1-api deploy/wh2-api deploy/wh3-api deploy/gateway deploy/sync --timeout=180s

cat <<MSG

Gata. Adrese:
  gateway        http://localhost:30100   (în Postman schimbă variabila gateway)
  sync           http://localhost:30200/status
  mongo-express  http://localhost:30081 / 30082 / 30083
  redis UI       http://localhost:30090
  kubectl -n padlab3 get pods
MSG
