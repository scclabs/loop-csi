#!/usr/bin/env bash
# Copyright 2026 scclabs.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Compares a loop.csi.scclabs.dev volume with a volume of the shared
# filesystem's own CSI driver on the same node: fio sequential and 4k random
# I/O, and a small-file metadata workload (create, stat, delete).
#
#   NODE=gn-1 IMAGE=ghcr.io/scclabs/loop-csi:0.3.0 NATIVE_SC=shared-vast-cs \
#   POOL_DIR=/mnt/vast/loop-csi-bench ./hack/loop-csi-bench.sh
#
# Env:
#   NODE             node to run on; the pool must be mounted there
#   IMAGE            loop-csi image (required)
#   NATIVE_SC        StorageClass of the shared filesystem's own driver (required)
#   POOL_NAME        pool name (default: shared)
#   POOL_DIR         pool directory on the shared filesystem (default: /mnt/loop-csi-bench)
#   DIRECT_IO        directIO StorageClass parameter (default: required)
#   IO_BACKEND       ioBackend StorageClass parameter (default: loop; set nbd for GPFS)
#   HOST_NETWORK     enable node.hostNetwork (default: false; recommended true with nbd)
#   NODE_HEALTH_PORT node liveness port override (default: 19808 when HOST_NETWORK=true)
#   NODE_METRICS_PORT node metrics port override (default: 19809 when HOST_NETWORK=true)
#   DRIVER           isolated CSI driver name (default: bench.loop.csi.scclabs.dev)
#   FIO_IMAGE        image with bash and apt-get / fio (default: ubuntu:22.04)
#   SIZE             sequential file size (default: 4G)
#   RUNTIME          seconds per random I/O test (default: 30)
#   FILES            small files for the metadata test (default: 20000)
#   NS               namespace (default: loop-csi-bench)
#   PULL_SECRET_SRC  <namespace>/<name> of an image pull secret to copy (optional)
#   OUT              markdown report path (default: /tmp/loop-csi-bench-$POOL_NAME.md)
set -euo pipefail
cd "$(dirname "$0")/.."

: "${IMAGE:?set IMAGE}"
: "${NODE:?set NODE}"
: "${NATIVE_SC:?set NATIVE_SC}"
POOL_NAME=${POOL_NAME:-shared}
POOL_DIR=${POOL_DIR:-/mnt/loop-csi-bench}
DIRECT_IO=${DIRECT_IO:-required}
IO_BACKEND=${IO_BACKEND:-loop}
HOST_NETWORK=${HOST_NETWORK:-false}
if [[ $HOST_NETWORK == true ]]; then
	NODE_HEALTH_PORT=${NODE_HEALTH_PORT:-19808}
	NODE_METRICS_PORT=${NODE_METRICS_PORT:-19809}
else
	NODE_HEALTH_PORT=${NODE_HEALTH_PORT:-}
	NODE_METRICS_PORT=${NODE_METRICS_PORT:-}
fi
FIO_IMAGE=${FIO_IMAGE:-ubuntu:22.04}
SIZE=${SIZE:-4G}
RUNTIME=${RUNTIME:-30}
FILES=${FILES:-20000}
NS=${NS:-loop-csi-bench}
PULL_SECRET=${PULL_SECRET:-harbor-pull}
PULL_SECRET_SRC=${PULL_SECRET_SRC:-}
OUT=${OUT:-/tmp/loop-csi-bench-$POOL_NAME.md}
DRIVER=${DRIVER:-bench.loop.csi.scclabs.dev}
SC=loop-bench-$POOL_NAME
LABEL_KEY=loop.csi.scclabs.dev/bench
RESULTS=$(mktemp -d)

kc() { kubectl -n "$NS" "$@"; }

wait_for() { # wait_for <timeout> <desc> <cmd...>
	local deadline=$((SECONDS + $1)) desc=$2
	shift 2
	while ((SECONDS < deadline)); do
		if "$@" >/dev/null 2>&1; then return 0; fi
		sleep 3
	done
	echo "timed out waiting for $desc" >&2
	return 1
}

cleanup() {
	echo "== cleanup"
	kc delete pod bench-loop bench-native bench-prep --ignore-not-found >/dev/null 2>&1 || true
	kc delete pvc bench-loop bench-native --ignore-not-found --wait=false >/dev/null 2>&1 || true
	wait_for 180 "PVCs deleted" bash -c "[[ -z \$(kubectl -n $NS get pvc bench-loop bench-native -o name 2>/dev/null) ]]" || true
	# The driver must outlive its PVs: DeleteVolume runs after the PVC is gone.
	wait_for 300 "loop PVs deleted" bash -c "
		[[ -z \$(kubectl get pv -o jsonpath='{range .items[?(@.spec.storageClassName==\"$SC\")]}{.metadata.name}{end}') ]]" || true
	kc delete -f "$RESULTS/rendered.yaml" --ignore-not-found --wait=false >/dev/null 2>&1 || true
	kubectl delete namespace "$NS" --ignore-not-found --wait=false >/dev/null 2>&1 || true
	kubectl label node "$NODE" "$LABEL_KEY"- >/dev/null 2>&1 || true
	rm -rf "$RESULTS"
}
trap cleanup EXIT

kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl label node "$NODE" "$LABEL_KEY=true" --overwrite >/dev/null
if [[ -n $PULL_SECRET_SRC ]]; then
	kubectl -n "${PULL_SECRET_SRC%%/*}" get secret "${PULL_SECRET_SRC##*/}" -o json |
		python3 -c '
import json, sys
s = json.load(sys.stdin)
print(json.dumps({"apiVersion": "v1", "kind": "Secret", "type": s["type"],
                  "metadata": {"name": sys.argv[1]}, "data": s["data"]}))
' "$PULL_SECRET" | kc apply -f - >/dev/null
	kc patch serviceaccount default -p "{\"imagePullSecrets\":[{\"name\":\"$PULL_SECRET\"}]}" >/dev/null
fi

# The pool directory must exist before the driver's hostPath volume.
cat <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata: {name: bench-prep}
spec:
  nodeSelector: {kubernetes.io/hostname: $NODE}
  hostPID: true
  restartPolicy: Never
  tolerations: [{operator: Exists}]
  containers:
    - name: prep
      image: $FIO_IMAGE
      command: ["nsenter", "-t", "1", "-m", "--", "mkdir", "-p", "$POOL_DIR"]
      securityContext: {privileged: true}
EOF
wait_for 120 "pool directory" bash -c "[[ \$(kubectl -n $NS get pod bench-prep -o jsonpath='{.status.phase}') == Succeeded ]]"
kc delete pod bench-prep --ignore-not-found >/dev/null

echo "== deploy the driver"
IMG_TAIL="${IMAGE##*/}"
if [[ $IMG_TAIL == *:* ]]; then
	IMG_REPO="${IMAGE%:*}"
	IMG_TAG="${IMAGE##*:}"
else
	IMG_REPO="$IMAGE"
	IMG_TAG="latest"
fi
cat >"$RESULTS/values.yaml" <<EOF
driverName: $DRIVER
image: {repository: $IMG_REPO, tag: $IMG_TAG}
pools: [{name: $POOL_NAME, path: $POOL_DIR}]
storageClasses: [{name: $SC, pool: $POOL_NAME, ioBackend: "$IO_BACKEND", directIO: "$DIRECT_IO"}]
controller: {nodeSelector: {$LABEL_KEY: "true"}}
node:
  hostNetwork: $HOST_NETWORK
  nodeSelector: {$LABEL_KEY: "true"}
EOF
if [[ -n $NODE_HEALTH_PORT ]]; then
	echo "  healthPort: $NODE_HEALTH_PORT" >>"$RESULTS/values.yaml"
fi
if [[ -n $NODE_METRICS_PORT ]]; then
	echo "  metricsPort: $NODE_METRICS_PORT" >>"$RESULTS/values.yaml"
fi
if [[ -n $PULL_SECRET_SRC ]]; then
	echo "imagePullSecrets: [{name: $PULL_SECRET}]" >>"$RESULTS/values.yaml"
fi
helm template loop-bench ./charts/loop-csi -n "$NS" -f "$RESULTS/values.yaml" >"$RESULTS/rendered.yaml"
kc apply -f "$RESULTS/rendered.yaml" >/dev/null
wait_for 180 "driver" bash -c "
	[[ \$(kubectl -n $NS get pod -l app.kubernetes.io/component=controller -o jsonpath='{.items[0].status.containerStatuses[*].ready}' | grep -o true | wc -l) -eq 5 &&
	   \$(kubectl -n $NS get pod -l app.kubernetes.io/component=node -o jsonpath='{.items[0].status.containerStatuses[*].ready}' | grep -o true | wc -l) -eq 3 ]]"

for kind in loop native; do
	sc=$SC
	[[ $kind == native ]] && sc=$NATIVE_SC
	cat <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: bench-$kind}
spec:
  storageClassName: $sc
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 20Gi}}
---
apiVersion: v1
kind: Pod
metadata: {name: bench-$kind}
spec:
  nodeSelector: {kubernetes.io/hostname: $NODE}
  terminationGracePeriodSeconds: 1
  containers:
    - name: fio
      image: $FIO_IMAGE
      command: ["sleep", "infinity"]
      volumeMounts: [{name: data, mountPath: /data}]
  volumes:
    - name: data
      persistentVolumeClaim: {claimName: bench-$kind}
EOF
done
for kind in loop native; do
	wait_for 300 "bench-$kind" bash -c "[[ \$(kubectl -n $NS get pod bench-$kind -o jsonpath='{.status.phase}') == Running ]]"
	kc exec "bench-$kind" -- sh -c 'command -v fio >/dev/null 2>&1 || (apt-get update -qq && apt-get install -y -qq --no-install-recommends fio >/dev/null)'
done

fio_run() { # fio_run <kind> <name> <fio args...>
	local kind=$1 name=$2
	shift 2
	echo "-- $kind $name"
	kc exec "bench-$kind" -- fio --name="$name" --directory=/data --ioengine=libaio --direct=1 \
		--group_reporting --output-format=json "$@" >"$RESULTS/$kind-$name.json"
}

for kind in loop native; do
	fio_run "$kind" seqwrite --filename=/data/seq.dat --rw=write --bs=1M --iodepth=16 --size="$SIZE" --end_fsync=1
	fio_run "$kind" seqread --filename=/data/seq.dat --rw=read --bs=1M --iodepth=16 --size="$SIZE"
	fio_run "$kind" randwrite --filename=/data/rand.dat --rw=randwrite --bs=4k --iodepth=32 --numjobs=4 --size=1G \
		--runtime="$RUNTIME" --time_based
	fio_run "$kind" randread --filename=/data/rand.dat --rw=randread --bs=4k --iodepth=32 --numjobs=4 --size=1G \
		--runtime="$RUNTIME" --time_based
	kc exec "bench-$kind" -- rm -f /data/seq.dat /data/rand.dat
	echo "-- $kind metadata ($FILES files)"
	kc exec -i "bench-$kind" -- bash -s "$FILES" >"$RESULTS/$kind-meta.json" <<'SCRIPT'
set -e
files=$1 per=200
dirs=$((files / per))
cd /data && rm -rf meta && mkdir meta && cd meta
t0=$(date +%s.%N)
for d in $(seq 1 $dirs); do
	mkdir d$d
	for f in $(seq 1 $per); do printf "%04096d" 0 > d$d/f$f; done
done
sync
t1=$(date +%s.%N)
find . -type f -exec stat -c %s {} + > /dev/null
t2=$(date +%s.%N)
cd /data && rm -rf meta && sync
t3=$(date +%s.%N)
awk -v a="$t0" -v b="$t1" -v c="$t2" -v e="$t3" -v n="$files" \
	'BEGIN { printf "{\"create\": %f, \"stat\": %f, \"delete\": %f, \"files\": %d}\n", b-a, c-b, e-c, n }'
SCRIPT
done

python3 - "$RESULTS" "$POOL_NAME" "$NATIVE_SC" "$IO_BACKEND" "$DIRECT_IO" "$NODE" "$SIZE" >"$OUT" <<'EOF'
import json, sys, os
d, pool, native, backend, dio, node, size = sys.argv[1:]
def fio(kind, name):
    j = json.load(open(os.path.join(d, f"{kind}-{name}.json")))["jobs"][0]
    side = j["read"] if j["read"]["io_bytes"] else j["write"]
    return side["bw_bytes"] / 2**20, side["iops"], side["clat_ns"]["mean"] / 1000
def meta(kind):
    return json.load(open(os.path.join(d, f"{kind}-meta.json")))
print(f"## {pool}: loop-csi (ioBackend={backend}, directIO={dio}) vs {native} on {node}\n")
print("| test | loop-csi | native | loop/native |")
print("| --- | --- | --- | --- |")
for name, unit in [("seqwrite", "MiB/s"), ("seqread", "MiB/s"), ("randwrite", "IOPS"), ("randread", "IOPS")]:
    l, n = fio("loop", name), fio("native", name)
    i = 0 if unit == "MiB/s" else 1
    print(f"| {name} ({'1M x' + size if i == 0 else '4k qd32x4'}) | {l[i]:,.0f} {unit} (lat {l[2]:,.0f}us) | "
          f"{n[i]:,.0f} {unit} (lat {n[2]:,.0f}us) | {l[i] / n[i]:.2f}x |")
lm, nm = meta("loop"), meta("native")
for op in ("create", "stat", "delete"):
    lr, nr = lm["files"] / lm[op], nm["files"] / nm[op]
    print(f"| {op} {lm['files']} files | {lr:,.0f} files/s ({lm[op]:.1f}s) | {nr:,.0f} files/s ({nm[op]:.1f}s) | {lr / nr:.2f}x |")
EOF
cat "$OUT"
