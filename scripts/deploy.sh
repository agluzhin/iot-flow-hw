#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
profile=flowlab
minikube start -p "$profile" --cpus=2 --memory=4096mb --driver=docker --kubernetes-version=v1.34.0
minikube -p "$profile" addons enable metrics-server
minikube -p "$profile" addons enable ingress
kubectl --context "$profile" -n ingress-nginx rollout status deploy/ingress-nginx-controller --timeout=6m
kub=(kubectl --context "$profile" -n flow)
helmctx=(--kube-context "$profile" -n flow)
kubectl --context "$profile" create namespace flow --dry-run=client -o yaml | kubectl --context "$profile" apply -f -
docker build -t flow-go:1.0 .
minikube -p "$profile" image load flow-go:1.0
helm upgrade --install flow-redis oci://registry-1.docker.io/bitnamicharts/redis --version 20.13.4 "${helmctx[@]}" -f deploy/redis.yaml
"${kub[@]}" apply -f deploy/app.yaml
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts --force-update
helm upgrade --install mon prometheus-community/prometheus --version 27.20.0 "${helmctx[@]}" -f monitoring/prometheus.yaml
"${kub[@]}" create configmap flow-dashboards --from-file=monitoring/traffic.json --from-file=monitoring/anomaly.json --dry-run=client -o yaml | "${kub[@]}" apply -f -
if ! "${kub[@]}" get secret grafana-admin >/dev/null 2>&1; then
  openssl rand -hex 32 | "${kub[@]}" create secret generic grafana-admin --from-file=password=/dev/stdin
fi
"${kub[@]}" apply -f monitoring/grafana.yaml
for app in flow flow-redis-master mon-prometheus-server grafana; do
  "${kub[@]}" rollout status deployment/"$app" --timeout=8m
done
