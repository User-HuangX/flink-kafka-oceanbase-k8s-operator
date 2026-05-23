#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

echo "[1/6] Building project jars"
mvn -DskipTests package -f "$ROOT_DIR/pom.xml"

echo "[2/6] Switching Docker env to minikube"
eval "$(minikube docker-env)"

echo "[3/6] Building local images"
docker build -t service-registry:local "$ROOT_DIR/service-registry"
docker build -t tcp-ingress:local "$ROOT_DIR/tcp-ingress"
docker build -t stream-processing:local "$ROOT_DIR/stream-processing"
docker build -t operations-api:local "$ROOT_DIR/operations-api"

echo "[4/6] Applying Kubernetes manifests"
kubectl apply -f "$ROOT_DIR/k8s/minikube/00-namespace.yaml"
kubectl apply -f "$ROOT_DIR/k8s/minikube/10-kafka.yaml"
kubectl apply -f "$ROOT_DIR/k8s/minikube/20-oceanbase.yaml"

echo "[5/6] Waiting middleware readiness"
kubectl wait --for=condition=Available deployment/kafka -n data-pipeline --timeout=300s
kubectl wait --for=condition=Available deployment/oceanbase -n data-pipeline --timeout=600s

echo "[6/6] Initializing DB and deploying apps"
kubectl apply -f "$ROOT_DIR/k8s/minikube/30-init-db-job.yaml"
kubectl wait --for=condition=complete job/oceanbase-init -n data-pipeline --timeout=300s
kubectl apply -f "$ROOT_DIR/k8s/minikube/40-service-registry.yaml"
kubectl apply -f "$ROOT_DIR/k8s/minikube/50-tcp-ingress.yaml"
kubectl apply -f "$ROOT_DIR/k8s/minikube/60-stream-processing.yaml"
kubectl apply -f "$ROOT_DIR/k8s/minikube/70-operations-api.yaml"

kubectl wait --for=condition=Available deployment/service-registry -n data-pipeline --timeout=300s
kubectl wait --for=condition=Available deployment/tcp-ingress -n data-pipeline --timeout=300s
kubectl wait --for=condition=Available deployment/stream-processing -n data-pipeline --timeout=300s
kubectl wait --for=condition=Available deployment/operations-api -n data-pipeline --timeout=300s

echo "Deployment finished. Run scripts/minikube/smoke-test.sh to verify pipeline."
