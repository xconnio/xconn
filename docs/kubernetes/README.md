# Run a static router cluster on Kubernetes

The controller requires a default StorageClass for its node reservation volume.

Use an isolated IPv4 test namespace. The example permits anonymous demo
RPC within the pod network. Allow TCP 8443 to the controller and TCP 9000
between routers. Use an image with this version of `xconn` on PATH.
Load it as `xconn:local` on each node or replace both image names.

Save [cluster.yaml](cluster.yaml) and [smoke.sh](smoke.sh) in the same directory.
Run these commands there. Keep generated secrets outside
the repository.

```bash
kubectl create namespace xconn-demo
(
  set -eu
  umask 077
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  openssl req -x509 -newkey rsa:2048 -nodes -days 7 \
    -subj /CN=xconn-controller -addext subjectAltName=DNS:xconn-controller \
    -addext basicConstraints=critical,CA:FALSE \
    -keyout "$tmp/key" -out "$tmp/cert"
  openssl rand -hex 32 > "$tmp/token"
  openssl rand 32 > "$tmp/cluster.key"
  kubectl -n xconn-demo create secret tls xconn-tls --cert="$tmp/cert" --key="$tmp/key"
  kubectl -n xconn-demo create secret generic xconn-cluster \
    --from-file=ca.pem="$tmp/cert" --from-file="$tmp/token" --from-file="$tmp/cluster.key"
)
kubectl -n xconn-demo apply -f cluster.yaml
bash smoke.sh xconn-demo
kubectl -n xconn-demo scale deployment/xconn-router --replicas=4
bash smoke.sh xconn-demo
```

The downward API supplies each pod address. The readiness probe checks
that provisioning opened the application listener. The smoke test registers
a procedure on one pod and calls it from another. Increment the desired
revision when editing the ConfigMap. Mounted updates may take time to
propagate. Keep sensitive application configuration in a Secret.

Remove the disposable example with `kubectl delete namespace xconn-demo`.
