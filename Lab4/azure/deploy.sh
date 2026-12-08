#!/usr/bin/env bash
# Deploy Lab 3 (Data Warehouse distribuit) în Azure Container Apps.
#
#   gateway  – YARP + Redis (container sidecar), adresă publică HTTPS
#   wh1..wh3 – nodurile DW; fiecare cu baza lui: un cluster MongoDB Atlas M0 (replica set de 3)
#   sync     – sincronizarea bazelor (change streams)
#
# Imaginile sunt construite de GitHub Actions și urcate în Azure Container Registry.
# Adresele Mongo (cu parolă) se citesc din ../../atlas.env (nu e pe GitHub) și devin
# „secrets” în Container Apps – nu apar în cod și nici în variabilele vizibile în portal.
#
# Folosire:   ./deploy.sh          creează / actualizează tot
#             ./deploy.sh status   adresele și starea fiecărui serviciu
#             ./deploy.sh stop     oprește serviciile (0 replici → ~0 cost); ./deploy.sh start le repornește
#             ./deploy.sh down     ȘTERGE tot resource group-ul (după prezentare)
set -euo pipefail

RG=padlab4-rg
LOCATION=westeurope
ENV=padlab4-env
ACR=padlab4acr22630
TAG=${TAG:-latest}
WAREHOUSES=(wh1 wh2 wh3)
APPS=(gateway "${WAREHOUSES[@]}" sync)

HERE=$(cd "$(dirname "$0")" && pwd)
ATLAS_ENV="$HERE/../../atlas.env"

case "${1:-up}" in
  status)
    az containerapp list -g $RG --query "[].{serviciu:name, adresa:join('', ['https://', properties.configuration.ingress.fqdn]), stare:properties.runningStatus}" -o table
    exit 0 ;;
  stop|start)
    # dezactivarea reviziei active oprește containerele (nu se mai plătește nimic pentru ele)
    action=$([ "$1" = stop ] && echo deactivate || echo activate)
    for app in "${APPS[@]}"; do
      rev=$(az containerapp revision list -g $RG -n $app --all --query "sort_by([], &properties.createdTime)[-1].name" -o tsv)
      az containerapp revision $action -g $RG -n $app --revision "$rev" -o none && echo "$1: $app"
    done
    exit 0 ;;
  down)
    read -r -p "Șterg TOT resource group-ul $RG? (scrie da) " ok
    [ "$ok" = "da" ] && az group delete -n $RG --yes --no-wait && echo "Ștergere pornită."
    exit 0 ;;
esac

[ -f "$ATLAS_ENV" ] || { echo "Lipsește $ATLAS_ENV (WH1=..., WH2=..., WH3=...)"; exit 1; }
# shellcheck disable=SC1090
source "$ATLAS_ENV"

REGISTRY=$(az acr show -n $ACR --query loginServer -o tsv)
ACR_PASSWORD=$(az acr credential show -n $ACR --query "passwords[0].value" -o tsv)
REG_ARGS=(--registry-server "$REGISTRY" --registry-username "$ACR" --registry-password "$ACR_PASSWORD")

exists() { az containerapp show -g $RG -n "$1" -o none 2>/dev/null; }

# ── gateway + Redis (sidecar: același „pod”, Redis pe localhost:6379) ──
echo "▶ gateway"
YAML=$(mktemp)
cat > "$YAML" <<EOF
location: $LOCATION
properties:
  managedEnvironmentId: $(az containerapp env show -g $RG -n $ENV --query id -o tsv)
  configuration:
    ingress: { external: true, targetPort: 8080, allowInsecure: true }
    registries: [ { server: $REGISTRY, username: $ACR, passwordSecretRef: acr-password } ]
    secrets: [ { name: acr-password, value: "$ACR_PASSWORD" } ]
  template:
    containers:
      - name: gateway
        image: $REGISTRY/gateway:$TAG
        resources: { cpu: 0.25, memory: 0.5Gi }
        env:
          - { name: Redis, value: "localhost:6379" }
          - { name: DEPLOYED_AT, value: "$(date -u +%FT%TZ)" }
      - name: redis
        image: docker.io/library/redis:7-alpine
        resources: { cpu: 0.25, memory: 0.5Gi }
    scale: { minReplicas: 1, maxReplicas: 1 }
EOF
if exists gateway; then
  az containerapp update -g $RG -n gateway --yaml "$YAML" -o none
else
  az containerapp create -g $RG -n gateway --yaml "$YAML" -o none
fi
rm -f "$YAML"

# ── warehouse-urile ──
for wh in "${WAREHOUSES[@]}"; do
  echo "▶ $wh"
  var=$(echo $wh | tr a-z A-Z)          # WH1
  mongo=${!var}                         # adresa din atlas.env
  envs=(Node__Id=$wh Node__AdvertiseUrl=http://$wh Gateway__Url=http://gateway
        Mongo__ConnectionString=secretref:mongo DEPLOYED_AT=$(date -u +%FT%TZ))
  if exists $wh; then
    az containerapp secret set -g $RG -n $wh --secrets "mongo=$mongo" -o none
    az containerapp update -g $RG -n $wh --image $REGISTRY/dwnode:$TAG --set-env-vars "${envs[@]}" -o none
  else
    az containerapp create -g $RG -n $wh --environment $ENV --image $REGISTRY/dwnode:$TAG "${REG_ARGS[@]}" \
      --ingress external --target-port 8080 --allow-insecure --cpu 0.25 --memory 0.5Gi \
      --min-replicas 1 --max-replicas 1 --secrets "mongo=$mongo" --env-vars "${envs[@]}" -o none
  fi
done

# ── sync ──
echo "▶ sync"
envs=(Warehouses__wh1=secretref:wh1 Warehouses__wh2=secretref:wh2 Warehouses__wh3=secretref:wh3 DEPLOYED_AT=$(date -u +%FT%TZ))
secrets=("wh1=$WH1" "wh2=$WH2" "wh3=$WH3")
if exists sync; then
  az containerapp secret set -g $RG -n sync --secrets "${secrets[@]}" -o none
  az containerapp update -g $RG -n sync --image $REGISTRY/sync:$TAG --set-env-vars "${envs[@]}" -o none
else
  az containerapp create -g $RG -n sync --environment $ENV --image $REGISTRY/sync:$TAG "${REG_ARGS[@]}" \
    --ingress external --target-port 8080 --cpu 0.25 --memory 0.5Gi \
    --min-replicas 1 --max-replicas 1 --secrets "${secrets[@]}" --env-vars "${envs[@]}" -o none
fi

echo ""
"$0" status
