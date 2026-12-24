#!/usr/bin/env bash

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KUBECTL="$ROOT/setup/kubectl"
KUBECTL_VERSION="v1.37.0"

export KUBECONFIG="$ROOT/setup/kubeconfig"

cd "$ROOT/setup"

echo "[ESIT-Island] Downloading kubectl..."
curl -fsSLo kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64/kubectl"
curl -fsSLo kubectl.sha256 "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64/kubectl.sha256"

echo "$(cat kubectl.sha256)  kubectl" | sha256sum --check
chmod +x kubectl

echo "[ESIT-Island] Checking Kubernetes connection..."
"$KUBECTL" cluster-info

echo "[ESIT-Island] Building environment file in root directory..."
cp "$ROOT/setup/.env.example" "$ROOT/.env"

echo "[ESIT-Island] Applying runtime configuration..."
"$KUBECTL" apply -f "$ROOT/pods/runtime/"

echo "[ESIT-Island] Creating namespace..."
"$KUBECTL" apply -f "$ROOT/pods/config/namespace.yaml"

echo "[ESIT-Island] Applying configuration..."
"$KUBECTL" apply -f "$ROOT/pods/config/rbac.yaml"
"$KUBECTL" apply -f "$ROOT/pods/config/resourcequota.yaml"
"$KUBECTL" apply -f "$ROOT/pods/config/networkpolicy.yaml"


sed "s|\${KUBERNETES_GATEWAY}|$KUBERNETES_GATEWAY|g" \
    ../pods/config/networkpolicy.yaml | ./kubectl apply -f -

echo "[ESIT-Island] Building sandbox image..."
source "$ROOT/attachment/base/build.sh"

echo "[ESIT-Island] Installation completed."