#!/bin/bash
# 建置三個 consumer 的 Docker image 並匯入 K3s，然後套用 deployment

set -e

export HOST_IP=${HOST_IP:-192.168.0.18}
echo "HOST_IP=$HOST_IP"

declare -A SERVICES=(
  [inventory-service]="kafka-inventory-service"
  [payment-service]="kafka-payment-service"
  [notification-service]="kafka-notification-service"
)

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

for SERVICE in "${!SERVICES[@]}"; do
  IMAGE="${SERVICES[$SERVICE]}"
  echo ""
  echo "==> Building $IMAGE ..."
  docker build -t "$IMAGE:latest" "$PROJECT_ROOT/$SERVICE"

  echo "==> Importing $IMAGE into K3s containerd ..."
  docker save "$IMAGE:latest" | sudo k3s ctr images import -
done

echo ""
echo "==> Applying K3s deployments ..."
for YAML in "$SCRIPT_DIR"/*.yaml; do
  echo "  Applying $YAML"
  envsubst < "$YAML" | kubectl apply -f -
done

echo ""
echo "Done! Check status with: kubectl get pods"
