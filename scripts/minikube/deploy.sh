#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

kubectl_cmd() {
  if command -v kubectl >/dev/null 2>&1; then
    kubectl "$@"
  else
    minikube kubectl -- "$@"
  fi
}

echo "[1/6] Building project jars"
mvn -DskipTests package -f "$ROOT_DIR/pom.xml"

echo "[2/6] Switching Docker env to minikube"
eval "$(minikube docker-env)"

echo "[3/6] 构建本地镜像"
docker build -t service-registry:local "$ROOT_DIR/service-registry"
docker build -t tcp-ingress:local "$ROOT_DIR/tcp-ingress"
docker build -t stream-processing:local "$ROOT_DIR/stream-processing"
docker build -t operations-api:local "$ROOT_DIR/operations-api"

echo "[4/6] Applying Kubernetes manifests"
kubectl_cmd apply -f "$ROOT_DIR/k8s/minikube/00-namespace.yaml"
kubectl_cmd apply -f "$ROOT_DIR/k8s/minikube/10-kafka.yaml"
kubectl_cmd apply -f "$ROOT_DIR/k8s/minikube/15-nacos.yaml"
kubectl_cmd apply -f "$ROOT_DIR/k8s/minikube/16-sentinel-dashboard.yaml"
kubectl_cmd apply -f "$ROOT_DIR/k8s/minikube/20-oceanbase.yaml"

echo "[5/6] Waiting middleware readiness"
kubectl_cmd wait --for=condition=Available deployment/kafka -n data-pipeline --timeout=300s
kubectl_cmd wait --for=condition=Available deployment/nacos -n data-pipeline --timeout=300s
kubectl_cmd wait --for=condition=Available deployment/sentinel-dashboard -n data-pipeline --timeout=300s
kubectl_cmd wait --for=condition=Available deployment/oceanbase -n data-pipeline --timeout=600s

echo "[6/6] Creating Kafka topic with 8 partitions"
if ! kubectl_cmd exec -n data-pipeline deployment/kafka -- rpk topic create remote-raw-data -p 8; then
  echo "Topic remote-raw-data may already exist, continuing deployment"
fi

echo "[7/6] Initializing DB and deploying apps"
kubectl_cmd delete job oceanbase-init -n data-pipeline --ignore-not-found
kubectl_cmd apply -f "$ROOT_DIR/k8s/minikube/30-init-db-job.yaml"
kubectl_cmd wait --for=condition=complete job/oceanbase-init -n data-pipeline --timeout=300s
kubectl_cmd apply -f "$ROOT_DIR/k8s/minikube/40-service-registry.yaml"
kubectl_cmd apply -f "$ROOT_DIR/k8s/minikube/50-tcp-ingress.yaml"
kubectl_cmd apply -f "$ROOT_DIR/k8s/minikube/60-stream-processing.yaml"
kubectl_cmd apply -f "$ROOT_DIR/k8s/minikube/70-operations-api.yaml"

kubectl_cmd wait --for=condition=Available deployment/service-registry -n data-pipeline --timeout=300s
kubectl_cmd wait --for=condition=Available deployment/tcp-ingress -n data-pipeline --timeout=300s
kubectl_cmd wait --for=condition=Available deployment/stream-processing -n data-pipeline --timeout=300s
kubectl_cmd wait --for=condition=Available deployment/operations-api -n data-pipeline --timeout=300s

echo "Deployment finished. Run scripts/minikube/smoke-test.sh to verify pipeline."
