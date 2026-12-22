
# kubectl setup
cd setup
curl -LO "https://dl.k8s.io/release/v1.37.0/bin/linux/amd64/kubectl"
curl -LO "https://dl.k8s.io/release/v1.37.0/bin/linux/amd64/kubectl.sha256"
echo "$(cat kubectl.sha256)  kubectl" | sha256sum --check
chmod +x kubectl

# loading gVisor
./kubectl apply -f ../pods/runtime/
./kubectl apply -f ../pods/config/

cd ../
export KUBECONFIG="$PWD/setup/kubeconfig"

# prebuilding base image
source ./attachment/base/build.sh