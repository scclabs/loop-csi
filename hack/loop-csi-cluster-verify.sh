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

# Verifies loop.csi.scclabs.dev on a real multi-node cluster against a pool
# directory that lives on a shared filesystem (VAST NFS, Storage Scale,
# CephFS). It provisions a volume, exercises it from two nodes, expands it,
# snapshots and restores it, and checks the single-writer fence, read-only
# and raw readers, plugin restarts, and the security boundaries (pool guard,
# parameter validation, unprivileged workloads, RBAC).
#
# Both nodes must already have the shared filesystem mounted at POOL_DIR's
# parent (the script creates POOL_DIR itself). Every node the driver runs on
# needs that mount; use a pool path that is not on the node's local disk.
#
#   NODE_A=gn-1 NODE_B=gn-2 \
#   IMAGE=ghcr.io/scclabs/loop-csi:0.4.0 \
#   POOL_DIR=/mnt/vast/loop-csi-pool ./hack/loop-csi-cluster-verify.sh
#
# Env:
#   NODE_A, NODE_B   schedulable nodes with the shared filesystem mounted
#   IMAGE            loop-csi image (required)
#   POOL_NAME        pool name used in the StorageClass (default: shared)
#   POOL_DIR         pool directory on the shared filesystem (default: /mnt/loop-csi-pool)
#   SC_NAME          StorageClass to create (default: loop-verify-$POOL_NAME)
#   DIRECT_IO        directIO parameter for StorageClass (default: required)
#   READ_ONLY_MODE   readOnlyMode parameter for StorageClass (default: mount)
#   NS               namespace for the test resources (default: loop-csi-verify)
#   KEEP=1           keep everything on exit instead of cleaning up
#   PULL_SECRET_SRC  <namespace>/<name> of an image pull secret to copy into NS (optional)
#   PULL_SECRET      name of the copied secret (default: harbor-pull)
#   DRIVER           CSI driver name (default: loop.csi.scclabs.dev); set another
#                    name, e.g. verify.loop.csi.scclabs.dev, to verify next to an
#                    installed release of the driver
#   TOLERATE_TAINTS  set 1 to add operator: Exists tolerations on controller and
#                    test pods (useful when NODE_A/NODE_B carry workload taints)
#   NODE_HOST_NETWORK true|false for node DaemonSet hostNetwork (default: false)
#   NODE_HEALTH_PORT optional node healthPort override (default: chart 9808)
#   NODE_METRICS_PORT optional node metricsPort override (default: chart 9809)
#   VERIFY_NBD       set 1 to run V15 multi-connection NBD backend verification
#   VERIFY_V04       set 1 to run V16 v0.4.0 hardening/trash/coalesce/preallocate checks
#   VERIFY_PVC_POOL_SC RWX StorageClass name (e.g. shared-gpfs) to also verify PVC-backed
#                    pool-mounter anchor in V16 (requires VERIFY_V04=1)
set -euo pipefail

cd "$(dirname "$0")/.."

: "${IMAGE:?set IMAGE to the loop-csi image reference}"
: "${NODE_A:?set NODE_A to the first node}"
: "${NODE_B:?set NODE_B to the second node}"
POOL_NAME=${POOL_NAME:-shared}
POOL_DIR=${POOL_DIR:-/mnt/loop-csi-pool}
SC_NAME=${SC_NAME:-loop-verify-$POOL_NAME}
DIRECT_IO=${DIRECT_IO:-required}
READ_ONLY_MODE=${READ_ONLY_MODE:-mount}
NS=${NS:-loop-csi-verify}
KEEP=${KEEP:-0}
PULL_SECRET=${PULL_SECRET:-harbor-pull}
PULL_SECRET_SRC=${PULL_SECRET_SRC:-}
VERIFY_TMP=$(mktemp -d)
DRIVER=${DRIVER:-loop.csi.scclabs.dev}
# LOCAL_DIR is a pool on the node's local disk: the driver must refuse it.
LOCAL_DIR=/var/lib/loop-csi-verify-local
SHELL_IMAGE=${SHELL_IMAGE:-ubuntu:22.04}
LABEL_KEY=loop.csi.scclabs.dev/verify
CTRL_REPLICAS=${CTRL_REPLICAS:-2}
TOLERATE_TAINTS=${TOLERATE_TAINTS:-0}
NODE_HOST_NETWORK=${NODE_HOST_NETWORK:-false}
NODE_HEALTH_PORT=${NODE_HEALTH_PORT:-}
NODE_METRICS_PORT=${NODE_METRICS_PORT:-}
NODE_METRICS_PORT_EFF=${NODE_METRICS_PORT:-9809}
VERIFY_NBD=${VERIFY_NBD:-0}
VERIFY_V04=${VERIFY_V04:-0}
VERIFY_PVC_POOL_SC=${VERIFY_PVC_POOL_SC:-}
PVC_POOL_HOST_ROOT=/var/lib/loop-csi-verify-pools
if [[ $TOLERATE_TAINTS == 1 ]]; then
	POD_TOLERATIONS="[{operator: Exists}]"
else
	POD_TOLERATIONS="[]"
fi

PASS=0
FAIL=0

pass() { PASS=$((PASS + 1)); echo "PASS  $*"; }
fail() { FAIL=$((FAIL + 1)); echo "FAIL  $*"; }
note() { echo "NOTE  $*"; }
section() { echo; echo "== $* =="; }

kc() { kubectl -n "$NS" "$@"; }

wait_for() { # wait_for <timeout-seconds> <description> <command...>
	local timeout=$1 desc=$2
	shift 2
	local deadline=$((SECONDS + timeout))
	while ((SECONDS < deadline)); do
		if "$@" >/dev/null 2>&1; then return 0; fi
		sleep 3
	done
	echo "timed out waiting for $desc" >&2
	return 1
}

pod_running_on() { # pod_running_on <pod> <node>
	[[ "$(kubectl -n "$NS" get pod "$1" -o jsonpath='{.spec.nodeName} {.status.phase}' 2>/dev/null)" == "$2 Running" ]]
}

shell_pod() { # shell_pod <node> -> pod name of the privileged helper on that node
	kubectl -n "$NS" get pod -l app.kubernetes.io/component=verify-shell \
		--field-selector "spec.nodeName=$1,status.phase=Running" -o jsonpath='{.items[0].metadata.name}'
}

on_node() { # on_node <node> <command...> - run a shell command in the node's mount namespace
	local node=$1
	shift
	kc exec "$(shell_pod "$node")" -- nsenter -t 1 -m -- "$@"
}

pool_du() { # pool_du <node> <file> -> allocated bytes of a file
	on_node "$1" du -s --block-size=1 "$2" | cut -f1
}

volume_unpublished() { # volume_unpublished <node> <pv-name>
	! on_node "$1" test -e "/var/lib/kubelet/plugins/$DRIVER/state/${POOL_NAME}_$2.json"
}

loops_of() { # loops_of <node> <image> -> loop devices backed by the image
	on_node "$1" losetup -n -O NAME -j "$2" 2>/dev/null | tr -d ' '
}

pod_event() { # pod_event <pod> <regex> - true when the pod's events match
	kc get events --field-selector "involvedObject.name=$1" -o jsonpath='{range .items[*]}{.message}{"\n"}{end}' 2>/dev/null |
		grep -Eqi "$2"
}

refused_with() { # refused_with <pod> <regex> <timeout> - pod stays pending with a matching event
	local deadline=$((SECONDS + $3))
	while ((SECONDS < deadline)); do
		if [[ $(kc get pod "$1" -o jsonpath='{.status.phase}' 2>/dev/null) == Running ]]; then return 1; fi
		if pod_event "$1" "$2"; then return 0; fi
		sleep 3
	done
	return 1
}

run_pod() { # run_pod <name> <node> <claim> [readOnly] [securityContext-json]
	local ro=${4:-false} sc=${5:-"{}"}
	cat <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  nodeSelector: {kubernetes.io/hostname: $2}
  tolerations: $POD_TOLERATIONS
  securityContext: $sc
  terminationGracePeriodSeconds: 1
  containers:
    - name: shell
      image: $IMAGE
      command: ["sleep", "infinity"]
      volumeMounts: [{name: root, mountPath: /data, readOnly: $ro}]
  volumes:
    - name: root
      persistentVolumeClaim: {claimName: $3, readOnly: $ro}
EOF
}

del_pod() { kc delete pod "$@" --force --grace-period=0 --ignore-not-found >/dev/null 2>&1 || true; }

pvc() { # pvc <name> <storageclass> <size> [dataSource-json]
	cat <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: $1}
spec:
  storageClassName: $2
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: $3}}
  dataSource: ${4:-null}
EOF
}

pvc_bound() { [[ $(kc get pvc "$1" -o jsonpath='{.status.phase}' 2>/dev/null) == Bound ]]; }

restart_node_plugin() { # restart_node_plugin <node>
	kc delete pod -l app.kubernetes.io/component=node --field-selector "spec.nodeName=$1" --wait=true >/dev/null
	wait_for 180 "node plugin on $1" bash -c "
		[[ \$(kubectl -n $NS get pod -l app.kubernetes.io/component=node --field-selector spec.nodeName=$1 \
			-o jsonpath='{.items[0].status.containerStatuses[*].ready}' | tr ' ' '\n' | grep -c true) == 3 ]]"
}

vol_dir() { # vol_dir <volume-name> -> the volume directory in the sharded v1 layout
	python3 -c 'import hashlib, sys
h = hashlib.sha256(sys.argv[2].encode()).hexdigest()
print(f"{sys.argv[1]}/volumes/{h[0:2]}/{h[2:4]}/{sys.argv[2]}")' "$POOL_DIR" "$1"
}

lease_heartbeat() { # lease_heartbeat <node> <lease-file> -> "node heartbeat [activeVolumes]"
	on_node "$1" cat "$2" 2>/dev/null |
		python3 -c 'import json,sys; l=json.load(sys.stdin); print(l["node"], l["heartbeat"], l.get("activeVolumes", ""))' 2>/dev/null || true
}

fs_uuid() { # fs_uuid <node> <image> -> filesystem UUID
	on_node "$1" blkid -p -o value -s UUID "$2" 2>/dev/null || true
}

pod_sha() { # pod_sha <pod> <dir> -> stable digest of the tree's names and contents
	kc exec "$1" -- bash -c "cd $2 && find . -type f | sort | xargs -r sha256sum | sha256sum" | cut -d' ' -f1
}

run_block_pod() { # run_block_pod <name> <node> <claim>
	cat <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  nodeSelector: {kubernetes.io/hostname: $2}
  tolerations: $POD_TOLERATIONS
  terminationGracePeriodSeconds: 1
  containers:
    - name: shell
      image: $IMAGE
      command: ["sleep", "infinity"]
      volumeDevices: [{name: blk, devicePath: /dev/xvdblk}]
  volumes:
    - name: blk
      persistentVolumeClaim: {claimName: $3}
EOF
}

ephemeral_dirs() { # ephemeral_dirs <node> -> CSI ephemeral volume directories in the pool
	on_node "$1" find "$POOL_DIR/ephemeral" "$POOL_DIR/.ephemeral" -mindepth 1 -maxdepth 3 -type d -name 'csi-*' 2>/dev/null || true
}

ephemeral_dir_empty() {
	[[ -z $(ephemeral_dirs "$1") ]]
}

pvc_deleted() {
	! kc get pvc "$1" >/dev/null 2>&1
}

df_mb_at_least() {
	local mb
	mb=$(kc exec "$1" -- df -BM --output=size /data 2>/dev/null | tail -1 | tr -dc 0-9 || true)
	[[ -n $mb ]] && ((mb >= $2))
}

block_size_is() {
	local sz
	sz=$(kc exec "$1" -- blockdev --getsize64 /dev/xvdblk 2>/dev/null | tr -dc 0-9 || true)
	[[ $sz == "$2" ]]
}

csi_capacity_present() {
	kubectl -n "$NS" get csistoragecapacities -o json 2>/dev/null | python3 -c '
import json, sys
for item in json.load(sys.stdin).get("items") or []:
    cap = str(item.get("capacity") or "")
    if item.get("storageClassName") == sys.argv[1] and cap and cap != "0":
        sys.exit(0)
sys.exit(1)
' "$1"
}

scrape_metrics_path() { # scrape_metrics_path <api-res> <pf-target> <port>
	local api_res=$1 pf_target=$2 port=$3
	local out
	if out=$(kubectl get --raw "/api/v1/namespaces/$NS/$api_res:$port/proxy/metrics" 2>/dev/null) && [[ -n $out ]]; then
		printf '%s\n' "$out"
		return 0
	fi
	local local_port=$((39800 + (RANDOM % 1000)))
	kubectl -n "$NS" port-forward "$pf_target" "$local_port:$port" >/dev/null 2>&1 &
	local pf_pid=$!
	local body=""
	for _ in $(seq 1 20); do
		if body=$(python3 -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:$local_port/metrics', timeout=2).read().decode())" 2>/dev/null); then
			break
		fi
		sleep 0.5
	done
	kill "$pf_pid" >/dev/null 2>&1 || true
	wait "$pf_pid" >/dev/null 2>&1 || true
	printf '%s\n' "$body"
}

trim_periodic_count() { # trim_periodic_count <node-pod>
	scrape_metrics_path "pods/$1" "pod/$1" "$NODE_METRICS_PORT_EFF" | python3 -c '
import re, sys
total = 0.0
for line in sys.stdin:
    if line.startswith("loop_csi_trim_runs_total{") and "trigger=\"periodic\"" in line:
        m = re.search(r"\}\s+([0-9eE.+_-]+)\s*$", line)
        if m:
            total += float(m.group(1))
print(int(total))
'
}

wait_for_controller() {
	wait_for 600 "controller ($CTRL_REPLICAS replicas)" bash -c "
		ready=\$(kubectl -n $NS get deployment loop-verify-loop-csi-controller -o jsonpath='{.status.readyReplicas}' 2>/dev/null)
		avail=\$(kubectl -n $NS get deployment loop-verify-loop-csi-controller -o jsonpath='{.status.availableReplicas}' 2>/dev/null)
		[[ \$ready == $CTRL_REPLICAS && \$avail == $CTRL_REPLICAS ]]"
}

cleanup() {
	if [[ $KEEP == 1 ]]; then
		echo
		echo "KEEP=1: leaving namespace $NS, StorageClass $SC_NAME and pool $POOL_DIR in place"
		return
	fi
	section "cleanup"
	kc delete pod -l '!app.kubernetes.io/name,app.kubernetes.io/component!=verify-shell' --force --grace-period=0 --ignore-not-found --wait=false >/dev/null 2>&1 || true
	kc delete volumesnapshot --all --ignore-not-found --wait=false >/dev/null 2>&1 || true
	kc delete pvc -l 'app.kubernetes.io/component!=pool-storage' --ignore-not-found --wait=false >/dev/null 2>&1 || true
	# The driver has to outlive the snapshots and volumes: their finalizers are
	# only released once DeleteSnapshot and DeleteVolume have run.
	wait_for 120 "snapshots and PVCs to be deleted" bash -c "
		[[ -z \$(kubectl -n $NS get volumesnapshot -o name 2>/dev/null) &&
		   -z \$(kubectl -n $NS get pvc -l 'app.kubernetes.io/component!=pool-storage' -o name 2>/dev/null) ]]" ||
		note "snapshots or PVCs still present; deleting the driver anyway"
	# If the cluster runs voltrash, purge test TrashedVolumes and restore
	# Delete reclaimPolicy on Released verify PVs so csi-provisioner calls
	# DeleteVolume cleanly instead of holding them in Retain.
	if kubectl get crd trashedvolumes.voltrash.scclabs.dev >/dev/null 2>&1; then
		kc delete trashedvolume --all --ignore-not-found --wait=false >/dev/null 2>&1 || true
		kubectl get pv -o json 2>/dev/null |
			python3 -c '
import json, sys
for pv in json.load(sys.stdin).get("items") or []:
    sc = (pv.get("spec") or {}).get("storageClassName", "")
    if (sc == sys.argv[1] or sc.startswith(sys.argv[1] + "-")) and (pv.get("spec") or {}).get("persistentVolumeReclaimPolicy") == "Retain":
        print(pv["metadata"]["name"])
' "$SC_NAME" | xargs -r -I{} kubectl patch pv {} -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}' --type=merge >/dev/null 2>&1 || true
	fi
	# DeleteVolume is refused while a volume is still published, so this also
	# waits for kubelet to unpublish volumes of force-deleted pods.
	wait_for 300 "PVs to be deleted" bash -c "
		[[ -z \$(kubectl get pv -o jsonpath='{range .items[*]}{.spec.storageClassName}{\"\\n\"}{end}' | grep -E '^${SC_NAME}($|-)') ]]" ||
		note "PVs still present; deleting the driver anyway"
	kc delete daemonset,deployment,pdb,service -l app.kubernetes.io/name=loop-csi --ignore-not-found --wait=false >/dev/null 2>&1 || true
	if kubectl get crd servicemonitors.monitoring.coreos.com >/dev/null 2>&1; then
		kc delete servicemonitor -l app.kubernetes.io/name=loop-csi --ignore-not-found --wait=false >/dev/null 2>&1 || true
	fi
	if kubectl get crd prometheusrules.monitoring.coreos.com >/dev/null 2>&1; then
		kc delete prometheusrule -l app.kubernetes.io/name=loop-csi --ignore-not-found --wait=false >/dev/null 2>&1 || true
	fi
	if [[ -n $VERIFY_PVC_POOL_SC ]]; then
		wait_for 90 "pool-mounter and controller pods to terminate" bash -c "
			[[ -z \$(kubectl -n $NS get pod -l app.kubernetes.io/name=loop-csi -o name 2>/dev/null) ]]" || true
		for n in "$NODE_A" "$NODE_B"; do
			if on_node "$n" mountpoint -q "$PVC_POOL_HOST_ROOT/pvcpool" 2>/dev/null; then
				on_node "$n" umount "$PVC_POOL_HOST_ROOT/pvcpool" >/dev/null 2>&1 ||
					on_node "$n" umount -l "$PVC_POOL_HOST_ROOT/pvcpool" >/dev/null 2>&1 || true
			fi
			if on_node "$n" test -d "$PVC_POOL_HOST_ROOT" && ! on_node "$n" mountpoint -q "$PVC_POOL_HOST_ROOT" 2>/dev/null &&
				! on_node "$n" mountpoint -q "$PVC_POOL_HOST_ROOT/pvcpool" 2>/dev/null; then
				on_node "$n" rm -rf "$PVC_POOL_HOST_ROOT" >/dev/null 2>&1 || true
			fi
		done
		POOL_STORAGE_PVS=$(kc get pvc -l app.kubernetes.io/component=pool-storage -o jsonpath='{range .items[*]}{.spec.volumeName}{"\n"}{end}' 2>/dev/null || true)
		kc delete pvc -l app.kubernetes.io/component=pool-storage --ignore-not-found --wait=false >/dev/null 2>&1 || true
		if [[ -n $POOL_STORAGE_PVS ]] && kubectl get crd trashedvolumes.voltrash.scclabs.dev >/dev/null 2>&1; then
			sleep 3
			kc delete trashedvolume --all --ignore-not-found --wait=false >/dev/null 2>&1 || true
			for pspv in $POOL_STORAGE_PVS; do
				kubectl patch pv "$pspv" -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}' --type=merge >/dev/null 2>&1 || true
			done
		fi
	fi
	kc delete secret verify-luks-secret verify-nbd-luks-secret --ignore-not-found >/dev/null 2>&1 || true
	kubectl delete csidriver "$DRIVER" --ignore-not-found >/dev/null 2>&1 || true
	kubectl delete storageclass \
		"$SC_NAME" "$SC_NAME-raw" "$SC_NAME-block" "$SC_NAME-local" "$SC_NAME-bad" \
		"$SC_NAME-inodes" "$SC_NAME-opts" "$SC_NAME-badopts" \
		"$SC_NAME-wffc" "$SC_NAME-trim" "$SC_NAME-liveclone" \
		"$SC_NAME-xfs" "$SC_NAME-luks" "$SC_NAME-qos" \
		"$SC_NAME-nbd" "$SC_NAME-nbd-block" "$SC_NAME-nbd-auto" "$SC_NAME-nbd-luks" \
		"$SC_NAME-gpfs-loop-dio" \
		"$SC_NAME-pvcpool" "$SC_NAME-nbd-sync" "$SC_NAME-nbd-off" "$SC_NAME-bad-barrier" \
		--ignore-not-found >/dev/null 2>&1 || true
	kubectl delete volumesnapshotclass "$SC_NAME-snap" "$SC_NAME-live" --ignore-not-found >/dev/null 2>&1 || true
	kubectl delete clusterrole,clusterrolebinding loop-verify-loop-csi-controller loop-verify-loop-csi-node --ignore-not-found >/dev/null 2>&1 || true
	# Leftover PVs keep their pool directory, so remove both.
	kubectl get pv -o json 2>/dev/null |
		python3 -c '
import json, sys
for pv in json.load(sys.stdin)["items"]:
    sc = pv.get("spec", {}).get("storageClassName", "")
    if sc == sys.argv[1] or sc.startswith(sys.argv[1] + "-"):
        print(pv["metadata"]["name"])
' "$SC_NAME" | xargs -r kubectl delete pv --wait=false
	for n in "$NODE_A" "$NODE_B"; do
		# Never delete a mount point: the pool directory is ours, its parent
		# mount is not.
		if on_node "$n" test -d "$POOL_DIR" && ! on_node "$n" mountpoint -q "$POOL_DIR" 2>/dev/null; then
			on_node "$n" rm -rf "$POOL_DIR" >/dev/null 2>&1 || true
		fi
		on_node "$n" rm -rf "$LOCAL_DIR" >/dev/null 2>&1 || true
	done
	kc delete daemonset verify-shell --ignore-not-found --wait=false >/dev/null 2>&1 || true
	# Unlabeling evicts the helper pods, so it comes after the last on_node.
	kubectl label node "$NODE_A" "$NODE_B" "$LABEL_KEY"- >/dev/null 2>&1 || true
	kubectl delete namespace "$NS" --ignore-not-found --wait=false >/dev/null 2>&1 || true
	rm -rf "$VERIFY_TMP"
	echo "cleanup requested"
}
trap cleanup EXIT

section "preflight"
cordoned=$(kubectl get nodes "$NODE_A" "$NODE_B" -o jsonpath='{range .items[*]}{.metadata.name}={.spec.unschedulable}{" "}{end}')
echo "nodes: $cordoned"
if grep -q "true" <<<"$cordoned"; then
	fail "both nodes must be schedulable (uncordon them first)"
	exit 1
fi
kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl label node "$NODE_A" "$NODE_B" "$LABEL_KEY=true" --overwrite >/dev/null
if [[ -n $PULL_SECRET_SRC ]]; then
	# PULL_SECRET_SRC is <namespace>/<name>; copy it here and attach it to the
	# default service account so the test pods can pull IMAGE as well.
	kubectl -n "${PULL_SECRET_SRC%%/*}" get secret "${PULL_SECRET_SRC##*/}" -o json |
		python3 -c '
import json, sys
s = json.load(sys.stdin)
print(json.dumps({"apiVersion": "v1", "kind": "Secret", "type": s["type"],
                  "metadata": {"name": sys.argv[1]}, "data": s["data"]}))
' "$PULL_SECRET" | kc apply -f - >/dev/null
	kc patch serviceaccount default -p "{\"imagePullSecrets\":[{\"name\":\"$PULL_SECRET\"}]}" >/dev/null
fi
pass "namespace $NS ready and nodes labeled $LABEL_KEY"

# A privileged helper on the pool nodes: creates the pool directory before the
# driver starts (hostPath type Directory needs it) and measures the image file.
cat <<EOF | kc apply -f - >/dev/null
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: verify-shell
spec:
  selector:
    matchLabels: {app.kubernetes.io/component: verify-shell}
  template:
    metadata:
      labels: {app.kubernetes.io/component: verify-shell}
    spec:
      hostPID: true
      hostNetwork: true
      tolerations: [{operator: Exists}]
      nodeSelector: {$LABEL_KEY: "true"}
      containers:
        - name: shell
          image: $SHELL_IMAGE
          command: ["sleep", "infinity"]
          securityContext: {privileged: true}
          volumeMounts: [{name: host, mountPath: /host}]
      volumes:
        - name: host
          hostPath: {path: /}
EOF
for n in "$NODE_A" "$NODE_B"; do
	wait_for 180 "verify-shell on $n" bash -c "
		[[ \$(kubectl -n $NS get pod -l app.kubernetes.io/component=verify-shell \
			--field-selector spec.nodeName=$n -o jsonpath='{.items[0].status.phase}') == Running ]]" ||
		{ fail "verify-shell did not start on $n"; exit 1; }
done
for n in "$NODE_A" "$NODE_B"; do
	on_node "$n" mkdir -p "$POOL_DIR" "$LOCAL_DIR"
done
pass "pool directory $POOL_DIR exists on both nodes"

# The cross-node cases are meaningless on a node-local directory, so refuse
# one: both nodes must see the same mount source, and a marker written on A
# must be readable on B.
MARKER="$POOL_DIR/.verify-marker"
mount_a=$(on_node "$NODE_A" findmnt -T "$POOL_DIR" -n -o SOURCE,FSTYPE)
mount_b=$(on_node "$NODE_B" findmnt -T "$POOL_DIR" -n -o SOURCE,FSTYPE)
note "pool mount on $NODE_A: $mount_a"
note "pool mount on $NODE_B: $mount_b"
token="verify-$$-$RANDOM"
on_node "$NODE_A" sh -c "echo $token > $MARKER && sync"
seen=$(on_node "$NODE_B" cat "$MARKER" 2>/dev/null || true)
on_node "$NODE_A" rm -f "$MARKER" || true
if [[ $mount_a != "$mount_b" || $seen != "$token" ]]; then
	fail "POOL_DIR $POOL_DIR is not one shared filesystem on $NODE_A and $NODE_B; mount the shared filesystem there first"
	exit 1
fi
pass "pool directory is the same filesystem on both nodes ($mount_a)"

section "deploy the driver"
IMG_TAIL="${IMAGE##*/}"
if [[ $IMG_TAIL == *:* ]]; then
	IMG_REPO="${IMAGE%:*}"
	IMG_TAG="${IMAGE##*:}"
else
	IMG_REPO="$IMAGE"
	IMG_TAG="latest"
fi
cat >"$VERIFY_TMP/values.yaml" <<EOF
driverName: $DRIVER
image: {repository: $IMG_REPO, tag: $IMG_TAG, pullPolicy: IfNotPresent}
# Enable Ephemeral alongside Persistent so V10 exercises inline CSI volumes.
volumeLifecycleModes: [Persistent, Ephemeral]
# v1 defaults to no per-node limit; set one so V3 can check CSINode allocatable.
maxVolumesPerNode: 256
pools:
  - name: $POOL_NAME
    path: $POOL_DIR
  - name: local
    path: $LOCAL_DIR
EOF
if [[ $VERIFY_V04 == 1 && -n $VERIFY_PVC_POOL_SC ]]; then
	cat >>"$VERIFY_TMP/values.yaml" <<EOF
  - name: pvcpool
    pvc:
      storageClassName: $VERIFY_PVC_POOL_SC
      size: 10Gi
      keepOnUninstall: false
EOF
fi
cat >>"$VERIFY_TMP/values.yaml" <<EOF
storageClasses:
  - name: $SC_NAME
    pool: $POOL_NAME
    directIO: "$DIRECT_IO"
    readOnlyMode: "$READ_ONLY_MODE"
    trimOnUnmount: true
  - name: $SC_NAME-raw
    pool: $POOL_NAME
    directIO: "$DIRECT_IO"
    readOnlyMode: raw
  - name: $SC_NAME-block
    pool: $POOL_NAME
    directIO: "$DIRECT_IO"
    volumeMode: block
  - name: $SC_NAME-local
    pool: local
EOF
if [[ $VERIFY_V04 == 1 && -n $VERIFY_PVC_POOL_SC ]]; then
	if [[ $VERIFY_NBD == 1 ]]; then
		cat >>"$VERIFY_TMP/values.yaml" <<EOF
  - name: $SC_NAME-pvcpool
    pool: pvcpool
    ioBackend: nbd
    directIO: required
    trimOnUnmount: true
EOF
	else
		cat >>"$VERIFY_TMP/values.yaml" <<EOF
  - name: $SC_NAME-pvcpool
    pool: pvcpool
    directIO: "$DIRECT_IO"
    trimOnUnmount: true
EOF
	fi
fi
if [[ $VERIFY_V04 == 1 ]]; then
	HAS_PR_CRD=0
	kubectl get crd prometheusrules.monitoring.coreos.com >/dev/null 2>&1 && HAS_PR_CRD=1
	NBD_REQ_NL=false
	[[ $NODE_HOST_NETWORK == true ]] && NBD_REQ_NL=true
	cat >>"$VERIFY_TMP/values.yaml" <<EOF
trashRetention: 24h
selfFence: true
nbd:
  requestTimeout: 120s
  coalesceMemoryLimit: 128Mi
  requireNetlink: $NBD_REQ_NL
EOF
	if [[ $HAS_PR_CRD == 1 ]]; then
		cat >>"$VERIFY_TMP/values.yaml" <<EOF
metrics:
  enabled: true
  prometheusRule:
    enabled: true
EOF
	fi
	if [[ -n $VERIFY_PVC_POOL_SC ]]; then
		cat >>"$VERIFY_TMP/values.yaml" <<EOF
poolMounter:
  hostRoot: $PVC_POOL_HOST_ROOT
  healthPort: 19810
EOF
	fi
fi
cat >>"$VERIFY_TMP/values.yaml" <<EOF
snapshotClasses:
  - name: $SC_NAME-snap
    strategy: auto
    allowLiveCopy: false
  # Copies of mounted volumes via automatic controller/node inbox FIFREEZE/FITHAW.
  - name: $SC_NAME-live
    strategy: auto
    allowLiveCopy: true
controller:
  replicas: $CTRL_REPLICAS
  nodeSelector: {$LABEL_KEY: "true"}
  tolerations: $POD_TOLERATIONS
node:
  hostNetwork: $NODE_HOST_NETWORK
  nodeSelector: {$LABEL_KEY: "true"}
EOF
if [[ -n $NODE_HEALTH_PORT ]]; then
	echo "  healthPort: $NODE_HEALTH_PORT" >>"$VERIFY_TMP/values.yaml"
fi
if [[ -n $NODE_METRICS_PORT ]]; then
	echo "  metricsPort: $NODE_METRICS_PORT" >>"$VERIFY_TMP/values.yaml"
fi
if [[ $VERIFY_NBD == 1 ]]; then
	cat >>"$VERIFY_TMP/values.yaml" <<EOF
  resources:
    requests: {cpu: 100m, memory: 128Mi}
    limits: {cpu: "4", memory: 512Mi}
EOF
fi
if [[ -n $PULL_SECRET_SRC ]]; then
	echo "imagePullSecrets: [{name: $PULL_SECRET}]" >>"$VERIFY_TMP/values.yaml"
fi
helm template loop-verify ./charts/loop-csi -n "$NS" -f "$VERIFY_TMP/values.yaml" \
	>"$VERIFY_TMP/rendered.yaml"
kc apply -f "$VERIFY_TMP/rendered.yaml" >/dev/null
rm -f "$VERIFY_TMP/values.yaml" "$VERIFY_TMP/rendered.yaml"
# A StorageClass with a typo the controller must reject.
cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-bad}
provisioner: $DRIVER
parameters: {pool: $POOL_NAME, directIo: required}
EOF
wait_for_controller
wait_for 600 "node plugin on both nodes" bash -c "
  [[ \$(kubectl -n $NS get pod -l app.kubernetes.io/component=node --field-selector spec.nodeName=$NODE_A -o jsonpath='{.items[0].status.containerStatuses[*].ready}' | tr ' ' '\n' | grep -c true) == 3 &&
     \$(kubectl -n $NS get pod -l app.kubernetes.io/component=node --field-selector spec.nodeName=$NODE_B -o jsonpath='{.items[0].status.containerStatuses[*].ready}' | tr ' ' '\n' | grep -c true) == 3 ]]"
pass "driver controller ($CTRL_REPLICAS replicas) and node plugins are ready"

section "T1 provision"
cat <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: verify-a}
spec:
  storageClassName: $SC_NAME
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 2Gi}}
EOF
wait_for 120 "PVC bound" bash -c "[[ \$(kubectl -n $NS get pvc verify-a -o jsonpath='{.status.phase}') == Bound ]]"
VOL=$(kc get pvc verify-a -o jsonpath='{.spec.volumeName}')
IMG="$(vol_dir "$VOL")/disk.img"
if on_node "$NODE_A" test -f "$IMG"; then
	pass "T1 disk.img created at $IMG ($(on_node "$NODE_A" du -sh "$IMG" | cut -f1) allocated)"
else
	fail "T1 $IMG not found"
fi

section "T2 mount and write"
cat <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata: {name: verify-a-a}
spec:
  nodeSelector: {kubernetes.io/hostname: $NODE_A}
  tolerations: $POD_TOLERATIONS
  containers:
    - name: shell
      image: $IMAGE
      command: ["sleep", "infinity"]
      volumeMounts: [{name: root, mountPath: /data}]
  volumes:
    - name: root
      persistentVolumeClaim: {claimName: verify-a}
EOF
wait_for 180 "pod on $NODE_A" pod_running_on verify-a-a "$NODE_A"
pass "T2 published on $NODE_A"
kc exec verify-a-a -- bash -c '
  set -e
  mkdir -p /data/project/.cache /data/tmp
  dd if=/dev/urandom of=/data/project/big.bin bs=1M count=256 status=none
  for i in $(seq 1 500); do echo "file-$i" > /data/project/.cache/f$i; done
  ln -s /data/project/big.bin /data/project/link
  df -hT /data | tail -1 > /data/df.txt
  stat -f -c "%T" /data
'
DIGEST_A=$(pod_sha verify-a-a /data/project)
note "T2 digest $DIGEST_A ($(kc exec verify-a-a -- cat /data/df.txt))"
pass "T2 wrote 256 MiB, 500 small files and a symlink"

section "T3 online expansion 2Gi -> 4Gi"
kc patch pvc verify-a -p '{"spec":{"resources":{"requests":{"storage":"4Gi"}}}}' --type=merge >/dev/null
wait_for 300 "filesystem expanded" bash -c "
  size=\$(kubectl -n $NS exec verify-a-a -- df -BG --output=size /data | tail -1 | tr -dc 0-9)
  [[ -n \$size && \$size -ge 3 ]]"
pass "T3 filesystem grew on the mounted volume ($(kc exec verify-a-a -- df -BG --output=size /data | tail -1))"

section "S1 workload isolation"
if [[ $(kc exec verify-a-a -- sh -c 'ls /dev | grep -c "^loop"' || true) == 0 ]]; then
	pass "S1 the workload pod sees no loop devices"
else
	fail "S1 loop devices are visible inside the workload pod"
fi
if kc exec verify-a-a -- sh -c 'mkdir -p /tmp/m && mount -t tmpfs t /tmp/m' >/dev/null 2>&1; then
	fail "S1 the workload pod can mount filesystems"
else
	pass "S1 the workload pod cannot mount (no CAP_SYS_ADMIN needed for the volume)"
fi

section "S2 node lease and static claim"
VOLDIR=$(vol_dir "$VOL")
NODE_LEASE="$POOL_DIR/.nodes/$NODE_A.lease"
c1=$(lease_heartbeat "$NODE_B" "$VOLDIR/disk.img.lease")
n1=$(lease_heartbeat "$NODE_B" "$NODE_LEASE")
sleep 12
c2=$(lease_heartbeat "$NODE_B" "$VOLDIR/disk.img.lease")
n2=$(lease_heartbeat "$NODE_B" "$NODE_LEASE")
note "S2 seen from $NODE_B: claim '$c1' -> '$c2', node lease '$n1' -> '$n2'"
if [[ ${c1%% *} == "$NODE_A" && $c1 == "$c2" && ${n1%% *} == "$NODE_A" && -n $n2 && $n1 != "$n2" ]]; then
	pass "S2 $NODE_A holds a static claim kept alive by its renewed node lease"
else
	fail "S2 claim not held by $NODE_A, rewritten on renewal, or node lease not renewed"
fi
if on_node "$NODE_B" test -d "$POOL_DIR/.nodes/$NODE_A/inbox"; then
	pass "S2 $NODE_A has a control inbox in the pool"
else
	fail "S2 control inbox of $NODE_A missing"
fi

section "S3 read-only publish is fenced by a writer"
run_pod verify-a-ro "$NODE_B" verify-a true
if refused_with verify-a-ro "mounted read-write|in use" 90; then
	pass "S3 read-only publish on $NODE_B refused while $NODE_A writes"
else
	fail "S3 read-only publish on $NODE_B was not refused"
fi
del_pod verify-a-ro

section "S4 snapshot of a mounted volume without allowLiveCopy"
cat <<EOF | kc apply -f - >/dev/null
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata: {name: verify-snap-refused}
spec:
  volumeSnapshotClassName: $SC_NAME-snap
  source: {persistentVolumeClaimName: verify-a}
EOF
sleep 30
ready=$(kc get volumesnapshot verify-snap-refused -o jsonpath='{.status.readyToUse}' 2>/dev/null || true)
err=$(kc get volumesnapshot verify-snap-refused -o jsonpath='{.status.error.message}' 2>/dev/null || true)
content=$(kc get volumesnapshot verify-snap-refused -o jsonpath='{.status.boundVolumeSnapshotContentName}' 2>/dev/null || true)
[[ -n $content ]] && err="$err $(kubectl get volumesnapshotcontent "$content" -o jsonpath='{.status.error.message}' 2>/dev/null || true)"
note "S4 readyToUse='$ready' error='$err'"
if [[ $ready != true && $err =~ "read-write" ]]; then
	pass "S4 snapshot refused while the volume is mounted read-write"
else
	fail "S4 snapshot of a mounted volume was not refused"
fi
kc delete volumesnapshot verify-snap-refused --wait=false >/dev/null 2>&1 || true

section "S5 node plugin restart keeps the writer fenced"
restart_node_plugin "$NODE_A"
if kc exec verify-a-a -- sh -c 'echo after-restart > /data/restart.txt && sync' >/dev/null 2>&1; then
	pass "S5 volume stays writable across a node plugin restart"
else
	fail "S5 volume not writable after the node plugin restarted"
fi
l3=$(lease_heartbeat "$NODE_B" "$NODE_LEASE")
sleep 12
l4=$(lease_heartbeat "$NODE_B" "$NODE_LEASE")
if [[ ${l4%% *} == "$NODE_A" && $l3 != "$l4" ]]; then
	pass "S5 restarted plugin resumed node lease renewal"
else
	fail "S5 lease not renewed after the restart ('$l3' -> '$l4')"
fi

section "T4 single-writer fence from the second node"
sed "s/NAME/verify-a-b/;s/NODE/$NODE_B/" <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata: {name: NAME}
spec:
  nodeSelector: {kubernetes.io/hostname: NODE}
  tolerations: $POD_TOLERATIONS
  containers:
    - name: shell
      image: $IMAGE
      command: ["sleep", "infinity"]
      volumeMounts: [{name: root, mountPath: /data}]
  volumes:
    - name: root
      persistentVolumeClaim: {claimName: verify-a}
EOF
fenced=0
for _ in $(seq 1 40); do
	if kc get pod verify-a-b -o jsonpath='{.status.phase}' | grep -q Running; then break; fi
	if kc describe pod verify-a-b 2>/dev/null | grep -qi "in use\|FailedPrecondition\|mounted on another node"; then fenced=1; break; fi
	sleep 3
done
if [[ $fenced == 1 ]] && ! pod_running_on verify-a-b "$NODE_B"; then
	pass "T4 second writer on $NODE_B was refused by the driver"
	kc describe pod verify-a-b 2>/dev/null | grep -i "in use\|FailedPrecondition" | tail -1
else
	fail "T4 the volume mounted read-write on two nodes at once"
fi
kc delete pod verify-a-b --force --grace-period=0 --ignore-not-found >/dev/null 2>&1 || true

section "T5 snapshot and restore"
cat <<EOF | kc apply -f - >/dev/null
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata: {name: verify-snap}
spec:
  volumeSnapshotClassName: $SC_NAME-live
  source: {persistentVolumeClaimName: verify-a}
EOF
wait_for 300 "snapshot ready" bash -c "[[ \$(kubectl -n $NS get volumesnapshot verify-snap -o jsonpath='{.status.readyToUse}') == true ]]"
pass "T5 snapshot readyToUse"
cat <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: verify-restore}
spec:
  storageClassName: $SC_NAME
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 4Gi}}
  dataSource: {name: verify-snap, kind: VolumeSnapshot, apiGroup: snapshot.storage.k8s.io}
EOF
wait_for 300 "restore PVC bound" bash -c "[[ \$(kubectl -n $NS get pvc verify-restore -o jsonpath='{.status.phase}') == Bound ]]"
sed "s/NAME/verify-restore-a/;s/CLAIM/verify-restore/;s/NODE/$NODE_A/" <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata: {name: NAME}
spec:
  nodeSelector: {kubernetes.io/hostname: NODE}
  tolerations: $POD_TOLERATIONS
  containers:
    - name: shell
      image: $IMAGE
      command: ["sleep", "infinity"]
      volumeMounts: [{name: root, mountPath: /data}]
  volumes:
    - name: root
      persistentVolumeClaim: {claimName: CLAIM}
EOF
wait_for 180 "restore pod" pod_running_on verify-restore-a "$NODE_A"
DIGEST_R=$(pod_sha verify-restore-a /data/project)
if [[ "$DIGEST_A" == "$DIGEST_R" ]]; then
	pass "T5 restored volume matches the source ($DIGEST_R)"
else
	fail "T5 restored tree differs: $DIGEST_A != $DIGEST_R"
fi
kc delete pod verify-restore-a --force --grace-period=0 --ignore-not-found >/dev/null 2>&1 || true

section "T6 cross-node takeover"
kc delete pod verify-a-a --force --grace-period=0 >/dev/null 2>&1 || true
# NodeUnpublish removes the mount under the plugin's state directory and
# detaches the loop device; wait for that state to clear before taking over.
wait_for 120 "volume unpublished on $NODE_A" volume_unpublished "$NODE_A" "$VOL" ||
	note "volume still present in the node state, continuing anyway"
sed "s/NAME/verify-a-c/;s/NODE/$NODE_B/" <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata: {name: NAME}
spec:
  nodeSelector: {kubernetes.io/hostname: NODE}
  tolerations: $POD_TOLERATIONS
  containers:
    - name: shell
      image: $IMAGE
      command: ["sleep", "infinity"]
      volumeMounts: [{name: root, mountPath: /data}]
  volumes:
    - name: root
      persistentVolumeClaim: {claimName: verify-a}
EOF
if wait_for 240 "pod on $NODE_B" pod_running_on verify-a-c "$NODE_B"; then
	DIGEST_B=$(pod_sha verify-a-c /data/project)
	if [[ "$DIGEST_A" == "$DIGEST_B" ]]; then
		pass "T6 volume moved to $NODE_B with identical contents ($DIGEST_B)"
	else
		fail "T6 contents differ after the move: $DIGEST_A != $DIGEST_B"
	fi
else
	fail "T6 volume did not mount on $NODE_B (the previous writer may still hold it)"
fi

section "T7 trim on unmount"
BEFORE=$(pool_du "$NODE_B" "$IMG")
note "T7 allocated before unpublish: $BEFORE bytes"
kc exec verify-a-c -- bash -c 'rm -rf /data/project /data/tmp; sync' >/dev/null 2>&1 || true
kc delete pod verify-a-c --force --grace-period=0 >/dev/null 2>&1 || true
sleep 20
AFTER=$(pool_du "$NODE_B" "$IMG")
note "T7 allocated after unpublish: $AFTER bytes (file size $(on_node "$NODE_B" stat -c %s "$IMG"))"
if ((AFTER < BEFORE)); then
	pass "T7 FITRIM returned space to the pool"
else
	note "T7 the shared filesystem did not reclaim space (expected where punch-hole is unsupported)"
fi

section "R1 concurrent read-only readers"
run_pod verify-r-a "$NODE_A" verify-restore true
run_pod verify-r-b "$NODE_B" verify-restore true
if wait_for 180 "reader on $NODE_A" pod_running_on verify-r-a "$NODE_A" &&
	wait_for 180 "reader on $NODE_B" pod_running_on verify-r-b "$NODE_B"; then
	if [[ $(pod_sha verify-r-b /data/project) == "$DIGEST_A" ]]; then
		pass "R1 two nodes read the volume at once with the expected contents"
	else
		fail "R1 reader sees different contents"
	fi
	if kc exec verify-r-a -- touch /data/x >/dev/null 2>&1; then
		fail "R1 read-only publish is writable"
	else
		pass "R1 read-only publish rejects writes"
	fi
else
	fail "R1 read-only readers did not start on both nodes"
fi

section "R2 readers fence a writer but not copies"
run_pod verify-r-w "$NODE_A" verify-restore
if refused_with verify-r-w "published read-only|already published|in use" 90; then
	pass "R2 read-write publish refused while readers exist"
else
	fail "R2 read-write publish was not refused while readers exist"
fi
cat <<EOF | kc apply -f - >/dev/null
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata: {name: verify-snap-readers}
spec:
  volumeSnapshotClassName: $SC_NAME-snap
  source: {persistentVolumeClaimName: verify-restore}
EOF
pvc verify-clone "$SC_NAME" 4Gi '{name: verify-restore, kind: PersistentVolumeClaim}'
if wait_for 300 "snapshot of a read volume" bash -c "[[ \$(kubectl -n $NS get volumesnapshot verify-snap-readers -o jsonpath='{.status.readyToUse}') == true ]]" &&
	wait_for 300 "clone of a read volume" pvc_bound verify-clone; then
	pass "R2 snapshot and clone of a volume with readers succeed without allowLiveCopy"
else
	fail "R2 readers blocked a snapshot or clone"
fi
del_pod verify-r-a verify-r-b
if wait_for 180 "writer after readers left" pod_running_on verify-r-w "$NODE_A"; then
	pass "R2 the waiting writer started once the readers left"
else
	fail "R2 the writer did not start after the readers left"
fi
del_pod verify-r-w

section "R3 raw read-only publish"
pvc verify-raw "$SC_NAME-raw" 1Gi
wait_for 120 "raw PVC bound" pvc_bound verify-raw
RAWVOL=$(kc get pvc verify-raw -o jsonpath='{.spec.volumeName}')
RAWIMG="$(vol_dir "$RAWVOL")/disk.img"
# An unprivileged writer with fsGroup also checks fsGroupPolicy: File.
run_pod verify-raw-w "$NODE_A" verify-raw false '{runAsUser: 1000, runAsGroup: 1000, fsGroup: 2000}'
if wait_for 180 "raw writer" pod_running_on verify-raw-w "$NODE_A" &&
	kc exec verify-raw-w -- sh -c 'echo raw-marker > /data/marker && sync' >/dev/null 2>&1; then
	pass "R3 unprivileged pod with fsGroup writes the volume (fsGroupPolicy File)"
else
	fail "R3 unprivileged pod with fsGroup cannot write the volume"
fi
del_pod verify-raw-w
wait_for 120 "raw volume unpublished" volume_unpublished "$NODE_A" "$RAWVOL" || true
run_pod verify-raw-r "$NODE_A" verify-raw true
if wait_for 180 "raw reader" pod_running_on verify-raw-r "$NODE_A"; then
	got=$(kc exec verify-raw-r -- debugfs -R "cat /marker" /data/disk.img 2>/dev/null || true)
	if [[ $got == raw-marker ]]; then
		pass "R3 raw reader parses disk.img from userspace"
	else
		fail "R3 raw reader could not read the image ('$got')"
	fi
	if kc exec verify-raw-r -- sh -c 'test ! -e /data/volume.json && test ! -e /data/disk.img.lease' >/dev/null 2>&1; then
		pass "R3 raw publish isolates disk.img and hides sibling pool metadata"
	else
		fail "R3 raw publish exposed sibling pool metadata files"
	fi
	if kc exec verify-raw-r -- sh -c 'touch /data/x || dd if=/dev/zero of=/data/disk.img bs=4k count=1 conv=notrunc' >/dev/null 2>&1; then
		fail "R3 raw publish is writable"
	else
		pass "R3 raw publish rejects writes to the directory and the image"
	fi
	if [[ -n $(loops_of "$NODE_A" "$RAWIMG") ]]; then
		pass "R3 a lock-holding loop device is bound for the raw reader"
	else
		fail "R3 no loop device holds the raw reader's lock"
	fi
	restart_node_plugin "$NODE_A"
	run_pod verify-raw-w2 "$NODE_B" verify-raw
	if refused_with verify-raw-w2 "published read-only|in use" 90; then
		pass "R3 raw reader still fences writers after a node plugin restart"
	else
		fail "R3 writer got in after the node plugin restarted under a raw reader"
	fi
	del_pod verify-raw-r
	if wait_for 120 "raw loop detached" bash -c "[[ -z \$(kubectl -n $NS exec $(shell_pod "$NODE_A") -- nsenter -t 1 -m -- losetup -n -O NAME -j $RAWIMG) ]]"; then
		pass "R3 unpublish detached the raw reader's loop device"
	else
		fail "R3 loop device left behind after the raw reader left"
	fi
	if wait_for 180 "writer after raw reader" pod_running_on verify-raw-w2 "$NODE_B"; then
		pass "R3 the waiting writer started on $NODE_B once the raw reader left"
	else
		fail "R3 the writer did not start after the raw reader left"
	fi
	del_pod verify-raw-w2
else
	fail "R3 raw reader did not start"
fi

section "S6 pool and parameter validation"
pvc verify-local "$SC_NAME-local" 1Gi
pvc verify-bad "$SC_NAME-bad" 1Gi
sleep 20
local_ev=$(kc get events --field-selector involvedObject.name=verify-local -o jsonpath='{range .items[*]}{.message}{"\n"}{end}')
bad_ev=$(kc get events --field-selector involvedObject.name=verify-bad -o jsonpath='{range .items[*]}{.message}{"\n"}{end}')
if ! pvc_bound verify-local && grep -q "not a shared filesystem" <<<"$local_ev"; then
	pass "S6 a pool on the node's local disk is refused"
else
	fail "S6 local pool was not refused: $(tail -1 <<<"$local_ev")"
fi
if ! pvc_bound verify-bad && grep -q "unknown parameter" <<<"$bad_ev"; then
	pass "S6 a StorageClass with an unknown parameter is refused"
else
	fail "S6 bad StorageClass was not refused: $(tail -1 <<<"$bad_ev")"
fi
kc delete pvc verify-local verify-bad --wait=false >/dev/null 2>&1 || true

section "S7 RBAC and plugin health"
ctrl_sa="system:serviceaccount:$NS:loop-verify-loop-csi-controller"
node_sa="system:serviceaccount:$NS:loop-verify-loop-csi-node"
if [[ $(kubectl auth can-i get secrets -A --as "$ctrl_sa" 2>/dev/null) == no &&
	$(kubectl auth can-i list pods -A --as "$node_sa" 2>/dev/null) == no &&
	$(kubectl auth can-i create pods -A --as "$ctrl_sa" 2>/dev/null) == no ]]; then
	pass "S7 controller cannot read secrets or create pods; node plugin has no API access"
else
	fail "S7 service accounts have more access than expected"
fi
restarts=$(kc get pod -l app.kubernetes.io/name=loop-csi -o jsonpath='{range .items[*]}{range .status.containerStatuses[*]}{.restartCount}{" "}{end}{end}')
note "S7 container restart counts: $restarts"
if [[ -n $restarts && -z $(tr ' ' '\n' <<<"$restarts" | grep -v '^0$' | grep -v '^$') ]]; then
	pass "S7 no driver container restarted (liveness probes healthy)"
else
	fail "S7 driver containers restarted: $restarts"
fi

section "V1 Prometheus metrics scrape"
CTRL_METRICS_SVC="loop-verify-loop-csi-controller-metrics"
NODE_METRICS_SVC="loop-verify-loop-csi-node-metrics"
if kc get svc "$CTRL_METRICS_SVC" "$NODE_METRICS_SVC" >/dev/null 2>&1; then
	pass "V1 controller and node metrics services exist"
else
	fail "V1 metrics services missing"
fi
pvc verify-v1 "$SC_NAME" 1Gi
wait_for 120 "V1 PVC bound" pvc_bound verify-v1
run_pod verify-v1-pod "$NODE_A" verify-v1
if wait_for 180 "V1 pod on $NODE_A" pod_running_on verify-v1-pod "$NODE_A"; then
	kc exec verify-v1-pod -- sh -c 'echo v1 > /data/v1 && sync' >/dev/null 2>&1 || true
	CTRL_METRICS=$(scrape_metrics_path "services/$CTRL_METRICS_SVC" "svc/$CTRL_METRICS_SVC" 9809)
	if grep -q '^loop_csi_rpc_requests_total{' <<<"$CTRL_METRICS" &&
		grep -q "^loop_csi_pool_bytes_available{pool=\"$POOL_NAME\"}" <<<"$CTRL_METRICS" &&
		grep -q "^loop_csi_pool_usable{pool=\"$POOL_NAME\"} 1" <<<"$CTRL_METRICS"; then
		pass "V1 controller /metrics exposes RPC and pool capacity metrics"
	else
		fail "V1 controller /metrics missing expected metrics"
	fi
	NODE_A_POD=$(kc get pod -l app.kubernetes.io/component=node --field-selector "spec.nodeName=$NODE_A" -o jsonpath='{.items[0].metadata.name}')
	NODE_METRICS=$(scrape_metrics_path "pods/$NODE_A_POD" "pod/$NODE_A_POD" "$NODE_METRICS_PORT_EFF")
	NODE_SVC_METRICS=$(scrape_metrics_path "services/$NODE_METRICS_SVC" "svc/$NODE_METRICS_SVC" "$NODE_METRICS_PORT_EFF")
	if grep -q '^loop_csi_rpc_requests_total{' <<<"$NODE_METRICS" &&
		grep -q '^loop_csi_node_published_volumes{mode="rw"}' <<<"$NODE_METRICS" &&
		grep -q '^loop_csi_node_lease_max_age_seconds' <<<"$NODE_METRICS" &&
		grep -q '^loop_csi_rpc_requests_total{' <<<"$NODE_SVC_METRICS"; then
		pass "V1 node /metrics exposes RPC, published volumes, and lease age metrics"
	else
		fail "V1 node /metrics missing expected metrics"
	fi
else
	fail "V1 pod did not start on $NODE_A"
fi
kc delete pod verify-v1-pod --wait=true --ignore-not-found >/dev/null 2>&1 || true
kc delete pvc verify-v1 --wait=true --ignore-not-found >/dev/null 2>&1 || true

section "V2 bytesPerInode and mountOptions"
cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-inodes}
provisioner: $DRIVER
parameters: {pool: $POOL_NAME, directIO: "$DIRECT_IO", bytesPerInode: "4096"}
---
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-opts}
provisioner: $DRIVER
mountOptions: [relatime, nodelalloc, nosuid]
parameters: {pool: $POOL_NAME, directIO: "$DIRECT_IO"}
---
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-badopts}
provisioner: $DRIVER
mountOptions: [errors=panic]
parameters: {pool: $POOL_NAME, directIO: "$DIRECT_IO"}
EOF
pvc verify-v2-def "$SC_NAME" 1Gi
pvc verify-v2-ino "$SC_NAME-inodes" 1Gi
wait_for 120 "V2 PVCs bound" bash -c "
	[[ \$(kubectl -n $NS get pvc verify-v2-def -o jsonpath='{.status.phase}') == Bound &&
	   \$(kubectl -n $NS get pvc verify-v2-ino -o jsonpath='{.status.phase}') == Bound ]]"
run_pod verify-v2-def-pod "$NODE_A" verify-v2-def
run_pod verify-v2-ino-pod "$NODE_A" verify-v2-ino
if wait_for 180 "V2 default pod" pod_running_on verify-v2-def-pod "$NODE_A" &&
	wait_for 180 "V2 dense-inode pod" pod_running_on verify-v2-ino-pod "$NODE_A"; then
	INO_DEF=$(kc exec verify-v2-def-pod -- df -Pi /data 2>/dev/null | python3 -c 'import sys; lines=sys.stdin.read().splitlines(); print(lines[-1].split()[1] if lines else "")' || true)
	INO_4K=$(kc exec verify-v2-ino-pod -- df -Pi /data 2>/dev/null | python3 -c 'import sys; lines=sys.stdin.read().splitlines(); print(lines[-1].split()[1] if lines else "")' || true)
	if [[ -n $INO_DEF && -n $INO_4K ]] && ((INO_4K >= INO_DEF * 3)); then
		pass "V2 bytesPerInode=4096 produced $INO_4K inodes vs default $INO_DEF"
	else
		fail "V2 bytesPerInode=4096 did not increase inodes sufficiently ($INO_4K vs $INO_DEF)"
	fi
else
	fail "V2 inode comparison pods did not start"
fi
kc delete pod verify-v2-def-pod verify-v2-ino-pod --wait=true --ignore-not-found >/dev/null 2>&1 || true
kc delete pvc verify-v2-def verify-v2-ino --wait=true --ignore-not-found >/dev/null 2>&1 || true

pvc verify-v2-opts "$SC_NAME-opts" 1Gi
wait_for 120 "V2 mountOptions PVC bound" pvc_bound verify-v2-opts
V2_OPTS_VOL=$(kc get pvc verify-v2-opts -o jsonpath='{.spec.volumeName}')
run_pod verify-v2-opts-pod "$NODE_A" verify-v2-opts
if wait_for 180 "V2 mountOptions pod" pod_running_on verify-v2-opts-pod "$NODE_A"; then
	MOUNT_LINE=$(kc exec verify-v2-opts-pod -- grep ' /data ' /proc/mounts || true)
	HOST_MOUNT_LINE=$(on_node "$NODE_A" grep "$V2_OPTS_VOL" /proc/mounts | head -1 || true)
	if grep -q 'relatime' <<<"$MOUNT_LINE" && grep -q 'nodelalloc' <<<"$MOUNT_LINE" &&
		grep -q 'relatime' <<<"$HOST_MOUNT_LINE" && grep -q 'nodelalloc' <<<"$HOST_MOUNT_LINE" && grep -q 'nosuid' <<<"$HOST_MOUNT_LINE"; then
		pass "V2 mountOptions applied in pod ($MOUNT_LINE) and host mount ($HOST_MOUNT_LINE)"
	else
		fail "V2 mountOptions missing (pod: $MOUNT_LINE ; host: $HOST_MOUNT_LINE)"
	fi
else
	fail "V2 mountOptions pod did not start"
fi
kc delete pod verify-v2-opts-pod --wait=true --ignore-not-found >/dev/null 2>&1 || true
kc delete pvc verify-v2-opts --wait=true --ignore-not-found >/dev/null 2>&1 || true

pvc verify-v2-badopts "$SC_NAME-badopts" 1Gi
sleep 15
badopts_ev=$(kc get events --field-selector involvedObject.name=verify-v2-badopts -o jsonpath='{range .items[*]}{.message}{"\n"}{end}')
if ! pvc_bound verify-v2-badopts && grep -Eqi 'not allowed|mount flag|InvalidArgument' <<<"$badopts_ev"; then
	pass "V2 invalid mountOptions StorageClass rejected"
else
	fail "V2 invalid mountOptions StorageClass was not rejected: $(tail -1 <<<"$badopts_ev")"
fi
kc delete pvc verify-v2-badopts --wait=false --ignore-not-found >/dev/null 2>&1 || true

section "V3 topology, CSINode capacity, CSIStorageCapacity, and WaitForFirstConsumer"
TOPO_KEY="$DRIVER/pool-$POOL_NAME"
for n in "$NODE_A" "$NODE_B"; do
	if kubectl get csinode "$n" -o json | python3 -c '
import json, sys
doc = json.load(sys.stdin)
drv, topo = sys.argv[1], sys.argv[2]
for d in (doc.get("spec") or {}).get("drivers") or []:
    if d.get("name") == drv:
        cnt = (d.get("allocatable") or {}).get("count", 0)
        keys = d.get("topologyKeys") or []
        if cnt and int(cnt) > 0 and topo in keys:
            sys.exit(0)
sys.exit(1)
' "$DRIVER" "$TOPO_KEY"; then
		pass "V3 CSINode $n has allocatable.count > 0 and topology key $TOPO_KEY"
	else
		fail "V3 CSINode $n missing allocatable.count or topology key $TOPO_KEY"
	fi
done
if wait_for 120 "CSIStorageCapacity populated" csi_capacity_present "$SC_NAME"; then
	pass "V3 CSIStorageCapacity populated for $SC_NAME"
else
	fail "V3 CSIStorageCapacity not populated for $SC_NAME"
fi
cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-wffc}
provisioner: $DRIVER
volumeBindingMode: WaitForFirstConsumer
parameters: {pool: $POOL_NAME, directIO: "$DIRECT_IO"}
EOF
pvc verify-v3-wffc "$SC_NAME-wffc" 1Gi
sleep 10
if [[ $(kc get pvc verify-v3-wffc -o jsonpath='{.status.phase}') == Pending ]]; then
	pass "V3 WaitForFirstConsumer PVC stays Pending until Pod is scheduled"
else
	fail "V3 WaitForFirstConsumer PVC bound prematurely"
fi
run_pod verify-v3-pod "$NODE_B" verify-v3-wffc
if wait_for 180 "V3 consumer pod" pod_running_on verify-v3-pod "$NODE_B" && pvc_bound verify-v3-wffc; then
	pass "V3 WaitForFirstConsumer PVC bound and mounted on $NODE_B after Pod scheduled"
else
	fail "V3 WaitForFirstConsumer pod/PVC failed to bind and run"
fi
kc delete pod verify-v3-pod --wait=true --ignore-not-found >/dev/null 2>&1 || true
kc delete pvc verify-v3-wffc --wait=true --ignore-not-found >/dev/null 2>&1 || true

section "V4 HA controller and PodDisruptionBudget"
CTRL_READY=$(kc get deployment loop-verify-loop-csi-controller -o jsonpath='{.status.readyReplicas}' 2>/dev/null || echo 0)
if [[ $CTRL_READY == "$CTRL_REPLICAS" ]] && kc get pdb loop-verify-loop-csi-controller >/dev/null 2>&1; then
	pass "V4 $CTRL_READY controller pods Ready and PodDisruptionBudget exists"
else
	fail "V4 expected $CTRL_REPLICAS Ready controller pods and PDB (ready=$CTRL_READY)"
fi
CTRL_VICTIM=$(kc get pod -l app.kubernetes.io/component=controller -o jsonpath='{.items[0].metadata.name}')
kc delete pod "$CTRL_VICTIM" --wait=false >/dev/null
pvc verify-v4-ha "$SC_NAME" 1Gi
if wait_for 120 "V4 HA PVC bound during controller failover" pvc_bound verify-v4-ha; then
	pass "V4 provisioning succeeded while controller pod $CTRL_VICTIM was deleted"
else
	fail "V4 provisioning failed during controller failover"
fi
kc delete pvc verify-v4-ha --wait=true --ignore-not-found >/dev/null 2>&1 || true
wait_for_controller

section "V5 periodic online FITRIM"
cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-trim}
provisioner: $DRIVER
parameters: {pool: $POOL_NAME, directIO: "$DIRECT_IO", trimInterval: "1m", trimMinLength: "1048576"}
EOF
pvc verify-v5-trim "$SC_NAME-trim" 1Gi
wait_for 120 "V5 PVC bound" pvc_bound verify-v5-trim
V5_VOL=$(kc get pvc verify-v5-trim -o jsonpath='{.spec.volumeName}')
V5_IMG="$(vol_dir "$V5_VOL")/disk.img"
run_pod verify-v5-pod "$NODE_A" verify-v5-trim
if wait_for 180 "V5 pod on $NODE_A" pod_running_on verify-v5-pod "$NODE_A"; then
	NODE_A_POD=$(kc get pod -l app.kubernetes.io/component=node --field-selector "spec.nodeName=$NODE_A" -o jsonpath='{.items[0].metadata.name}')
	BEFORE_TRIMS=$(trim_periodic_count "$NODE_A_POD" || echo 0)
	BEFORE_TRIMS=${BEFORE_TRIMS:-0}
	kc exec verify-v5-pod -- bash -c 'dd if=/dev/urandom of=/data/trim.bin bs=1M count=64 status=none && sync' >/dev/null
	BEFORE_V5_DU=$(pool_du "$NODE_A" "$V5_IMG" || echo 0)
	BEFORE_V5_DU=${BEFORE_V5_DU:-0}
	kc exec verify-v5-pod -- bash -c 'rm -f /data/trim.bin && sync' >/dev/null
	v5_ok=0
	AFTER_TRIMS=$BEFORE_TRIMS
	v5_deadline=$((SECONDS + 110))
	while ((SECONDS < v5_deadline)); do
		AFTER_TRIMS=$(trim_periodic_count "$NODE_A_POD" || echo 0)
		AFTER_TRIMS=${AFTER_TRIMS:-0}
		if ((AFTER_TRIMS > BEFORE_TRIMS)); then
			v5_ok=1
			break
		fi
		sleep 3
	done
	AFTER_V5_DU=$(pool_du "$NODE_A" "$V5_IMG" || echo 0)
	AFTER_V5_DU=${AFTER_V5_DU:-0}
	if ((v5_ok == 1)); then
		pass "V5 periodic FITRIM incremented loop_csi_trim_runs_total ($BEFORE_TRIMS -> $AFTER_TRIMS) while pod stayed running"
		if ((AFTER_V5_DU < BEFORE_V5_DU)); then
			pass "V5 periodic FITRIM reclaimed pool space ($BEFORE_V5_DU -> $AFTER_V5_DU bytes)"
		else
			note "V5 shared filesystem did not reclaim sparse space ($BEFORE_V5_DU -> $AFTER_V5_DU bytes)"
		fi
	else
		fail "V5 loop_csi_trim_runs_total did not increase ($BEFORE_TRIMS -> $AFTER_TRIMS)"
	fi
else
	fail "V5 pod did not start on $NODE_A"
fi
kc delete pod verify-v5-pod --wait=true --ignore-not-found >/dev/null 2>&1 || true
kc delete pvc verify-v5-trim --wait=true --ignore-not-found >/dev/null 2>&1 || true

section "V6 loop-csi inspect --json and --clean-temp"
pvc verify-v6-pvc "$SC_NAME" 1Gi
wait_for 120 "V6 PVC bound" pvc_bound verify-v6-pvc
V6_VOL=$(kc get pvc verify-v6-pvc -o jsonpath='{.spec.volumeName}')
run_pod verify-v6-pod "$NODE_A" verify-v6-pvc
if wait_for 180 "V6 pod on $NODE_A" pod_running_on verify-v6-pod "$NODE_A"; then
	V6_DIR=$(vol_dir "$V6_VOL")
	on_node "$NODE_A" sh -c "printf stale > '$V6_DIR/.disk.img.creating-test' && touch -d '2 hours ago' '$V6_DIR/.disk.img.creating-test'"
	CTRL_POD=$(kc get pod -l app.kubernetes.io/component=controller --field-selector "spec.nodeName=$NODE_A" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
	[[ -z $CTRL_POD ]] && CTRL_POD=$(kc get pod -l app.kubernetes.io/component=controller -o jsonpath='{.items[0].metadata.name}')
	if INSPECT_JSON=$(kc exec -c driver "$CTRL_POD" -- /loop-csi inspect --json --pool "$POOL_NAME=$POOL_DIR" --pool "local=$LOCAL_DIR") && python3 -c '
import json, sys
reports = json.loads(sys.stdin.read())
pool, vol = sys.argv[1], sys.argv[2]
by_pool = {r["pool"]: r for r in reports}
p = by_pool.get(pool)
assert p and p["usable"] and p["totalBytes"] > 0, p
vols = {v["name"]: v for v in (p.get("volumes") or [])}
v = vols.get(vol)
assert v and v["lockState"] == "exclusive" and v["leaseFresh"], v
assert ".disk.img.creating-test" in (v.get("tempFiles") or []), v
' "$POOL_NAME" "$V6_VOL" <<<"$INSPECT_JSON"; then
		pass "V6 loop-csi inspect --json reported usable pool, live lock/lease, and stale temp file"
	else
		fail "V6 loop-csi inspect --json output unexpected"
	fi
	if kc exec -c driver "$CTRL_POD" -- /loop-csi inspect --json --clean-temp --min-age 1h --pool "$POOL_NAME=$POOL_DIR" --pool "local=$LOCAL_DIR" >/dev/null &&
		! on_node "$NODE_A" test -e "$V6_DIR/.disk.img.creating-test" &&
		on_node "$NODE_A" test -f "$V6_DIR/disk.img"; then
		pass "V6 loop-csi inspect --clean-temp removed stale .disk.img.creating-test and kept disk.img"
	else
		fail "V6 loop-csi inspect --clean-temp did not clean .disk.img.creating-test properly"
	fi
else
	fail "V6 pod did not start on $NODE_A"
fi
kc delete pod verify-v6-pod --wait=true --ignore-not-found >/dev/null 2>&1 || true
kc delete pvc verify-v6-pvc --wait=true --ignore-not-found >/dev/null 2>&1 || true

section "V7 online volume clone (allowLiveClone)"
cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-liveclone}
provisioner: $DRIVER
parameters: {pool: $POOL_NAME, directIO: "$DIRECT_IO", allowLiveClone: "true"}
EOF
pvc verify-v7-src "$SC_NAME-liveclone" 1Gi
wait_for 120 "V7 source PVC bound" pvc_bound verify-v7-src
run_pod verify-v7-src-pod "$NODE_A" verify-v7-src
if wait_for 180 "V7 source pod" pod_running_on verify-v7-src-pod "$NODE_A"; then
	kc exec verify-v7-src-pod -- bash -c '
		set -e
		mkdir -p /data/live
		dd if=/dev/urandom of=/data/live/blob.bin bs=1M count=32 status=none
		echo live-clone > /data/live/note.txt
		sync
	'
	V7_SRC_SHA=$(pod_sha verify-v7-src-pod /data/live)
	pvc verify-v7-clone "$SC_NAME-liveclone" 1Gi '{name: verify-v7-src, kind: PersistentVolumeClaim}'
	wait_for 300 "V7 live clone PVC bound" pvc_bound verify-v7-clone
	run_pod verify-v7-clone-pod "$NODE_B" verify-v7-clone
	if wait_for 180 "V7 clone pod" pod_running_on verify-v7-clone-pod "$NODE_B"; then
		V7_CLONE_SHA=$(pod_sha verify-v7-clone-pod /data/live)
		if [[ $V7_SRC_SHA == "$V7_CLONE_SHA" ]]; then
			pass "V7 live clone of mounted RW PVC matched source digest ($V7_CLONE_SHA)"
		else
			fail "V7 live clone digest mismatch: $V7_SRC_SHA != $V7_CLONE_SHA"
		fi
	else
		fail "V7 clone pod did not start"
	fi
else
	fail "V7 source pod did not start"
fi
kc delete pod verify-v7-src-pod verify-v7-clone-pod --wait=true --ignore-not-found >/dev/null 2>&1 || true
kc delete pvc verify-v7-clone verify-v7-src --wait=true --ignore-not-found >/dev/null 2>&1 || true

section "V8 multi-FS xfs, online xfs_growfs, and concurrent clone mount"
cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-xfs}
provisioner: $DRIVER
allowVolumeExpansion: true
parameters: {pool: $POOL_NAME, directIO: "$DIRECT_IO", fsType: xfs}
EOF
pvc verify-v8-xfs "$SC_NAME-xfs" 1Gi
wait_for 120 "V8 xfs PVC bound" pvc_bound verify-v8-xfs
V8_VOL=$(kc get pvc verify-v8-xfs -o jsonpath='{.spec.volumeName}')
run_pod verify-v8-pod "$NODE_A" verify-v8-xfs
if wait_for 180 "V8 xfs pod" pod_running_on verify-v8-pod "$NODE_A"; then
	V8_FS=$(kc exec verify-v8-pod -- stat -f -c %T /data 2>/dev/null || true)
	kc exec verify-v8-pod -- bash -c '
		set -e
		mkdir -p /data/xfsdir
		dd if=/dev/urandom of=/data/xfsdir/data.bin bs=1M count=16 status=none
		echo xfs-ok > /data/xfsdir/hello.txt
		sync
	'
	V8_SHA=$(pod_sha verify-v8-pod /data/xfsdir)
	kc patch pvc verify-v8-xfs -p '{"spec":{"resources":{"requests":{"storage":"2Gi"}}}}' --type=merge >/dev/null
	if wait_for 300 "V8 xfs expanded" df_mb_at_least verify-v8-pod 1800 && [[ $V8_FS == xfs ]]; then
		pass "V8 xfs mounted ($V8_FS) and expanded online via xfs_growfs"
	else
		fail "V8 xfs mount or expansion failed (fs=$V8_FS)"
	fi
	kc delete pod verify-v8-pod --wait=true --ignore-not-found >/dev/null 2>&1 || true
	wait_for 120 "V8 volume unpublished" volume_unpublished "$NODE_A" "$V8_VOL" || true

	pvc verify-v8-xfs-clone "$SC_NAME-xfs" 2Gi '{name: verify-v8-xfs, kind: PersistentVolumeClaim}'
	wait_for 300 "V8 xfs clone PVC bound" pvc_bound verify-v8-xfs-clone
	V8_CLONE_VOL=$(kc get pvc verify-v8-xfs-clone -o jsonpath='{.spec.volumeName}')
	run_pod verify-v8-rw1 "$NODE_A" verify-v8-xfs
	run_pod verify-v8-rw2 "$NODE_A" verify-v8-xfs-clone
	if wait_for 180 "V8 original xfs RW on $NODE_A" pod_running_on verify-v8-rw1 "$NODE_A" &&
		wait_for 180 "V8 clone xfs RW on $NODE_A" pod_running_on verify-v8-rw2 "$NODE_A" &&
		[[ $(pod_sha verify-v8-rw2 /data/xfsdir) == "$V8_SHA" ]]; then
		pass "V8 original and cloned xfs volumes mounted concurrently RW on $NODE_A with matching data"
	else
		fail "V8 concurrent same-node xfs clone mount failed"
	fi
	kc delete pod verify-v8-rw1 verify-v8-rw2 --wait=true --ignore-not-found >/dev/null 2>&1 || true
	wait_for 120 "V8 source unpublished" volume_unpublished "$NODE_A" "$V8_VOL" || true
	wait_for 120 "V8 clone unpublished" volume_unpublished "$NODE_A" "$V8_CLONE_VOL" || true
	run_pod verify-v8-ro1 "$NODE_A" verify-v8-xfs true
	run_pod verify-v8-ro2 "$NODE_A" verify-v8-xfs-clone true
	if wait_for 180 "V8 original xfs RO on $NODE_A" pod_running_on verify-v8-ro1 "$NODE_A" &&
		wait_for 180 "V8 clone xfs RO on $NODE_A" pod_running_on verify-v8-ro2 "$NODE_A" &&
		kc exec verify-v8-ro1 -- grep ' /data ' /proc/mounts | grep -q 'nouuid'; then
		pass "V8 concurrent RO xfs mounts on $NODE_A use nouuid"
	else
		fail "V8 concurrent RO xfs mounts failed"
	fi
	kc delete pod verify-v8-ro1 verify-v8-ro2 --wait=true --ignore-not-found >/dev/null 2>&1 || true
else
	fail "V8 xfs pod did not start"
fi
kc delete pvc verify-v8-xfs-clone verify-v8-xfs --wait=true --ignore-not-found >/dev/null 2>&1 || true

section "V9 raw block volume, online expand, and cross-node fence"
cat <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: verify-v9-blk-denied}
spec:
  storageClassName: $SC_NAME
  volumeMode: Block
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: verify-v9-blk}
spec:
  storageClassName: $SC_NAME-block
  volumeMode: Block
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
EOF
sleep 10
blk_denied_ev=$(kc get events --field-selector involvedObject.name=verify-v9-blk-denied -o jsonpath='{range .items[*]}{.message}{"\n"}{end}')
if ! pvc_bound verify-v9-blk-denied && grep -Eqi 'allowBlockMode|volumeMode=block|InvalidArgument' <<<"$blk_denied_ev"; then
	pass "V9 block PVC on default filesystem StorageClass refused without allowBlockMode"
else
	fail "V9 block PVC on default filesystem StorageClass was not refused: $(tail -1 <<<"$blk_denied_ev")"
fi
kc delete pvc verify-v9-blk-denied --wait=false --ignore-not-found >/dev/null 2>&1 || true
wait_for 120 "V9 block PVC bound" pvc_bound verify-v9-blk
V9_VOL=$(kc get pvc verify-v9-blk -o jsonpath='{.spec.volumeName}')
run_block_pod verify-v9-pod-a "$NODE_A" verify-v9-blk
if wait_for 180 "V9 block pod on $NODE_A" pod_running_on verify-v9-pod-a "$NODE_A"; then
	if kc exec verify-v9-pod-a -- test -b /dev/xvdblk &&
		[[ $(kc exec verify-v9-pod-a -- blockdev --getsize64 /dev/xvdblk 2>/dev/null || true) == 1073741824 ]]; then
		pass "V9 block device exposed at /dev/xvdblk (1GiB)"
	else
		fail "V9 block device missing or unexpected initial size"
	fi
	kc exec verify-v9-pod-a -- sh -c 'printf "BLOCK-V9-MARKER" | dd of=/dev/xvdblk bs=512 count=1 conv=notrunc,fsync status=none'
	if [[ $(kc exec verify-v9-pod-a -- sh -c 'dd if=/dev/xvdblk bs=512 count=1 status=none | tr -d "\0"' 2>/dev/null || true) == BLOCK-V9-MARKER ]]; then
		pass "V9 raw block write and read-back succeeded"
	else
		fail "V9 raw block read-back mismatch"
	fi
	kc patch pvc verify-v9-blk -p '{"spec":{"resources":{"requests":{"storage":"2Gi"}}}}' --type=merge >/dev/null
	if wait_for 300 "V9 block expanded" block_size_is verify-v9-pod-a 2147483648; then
		pass "V9 raw block device expanded online to 2GiB"
	else
		fail "V9 raw block device did not expand online"
	fi
	run_block_pod verify-v9-pod-b "$NODE_B" verify-v9-blk
	if refused_with verify-v9-pod-b "in use|FailedPrecondition|mounted" 90; then
		pass "V9 cross-node second block writer on $NODE_B refused"
	else
		fail "V9 cross-node second block writer was not refused"
	fi
	del_pod verify-v9-pod-b
	kc delete pod verify-v9-pod-a --wait=true --ignore-not-found >/dev/null 2>&1 || true
	wait_for 120 "V9 block unpublished on $NODE_A" volume_unpublished "$NODE_A" "$V9_VOL" || true
	run_block_pod verify-v9-pod-b2 "$NODE_B" verify-v9-blk
	if wait_for 180 "V9 block takeover on $NODE_B" pod_running_on verify-v9-pod-b2 "$NODE_B" &&
		[[ $(kc exec verify-v9-pod-b2 -- sh -c 'dd if=/dev/xvdblk bs=512 count=1 status=none | tr -d "\0"' 2>/dev/null || true) == BLOCK-V9-MARKER ]]; then
		pass "V9 block takeover on $NODE_B preserved raw data"
	else
		fail "V9 block takeover on $NODE_B failed"
	fi
else
	fail "V9 block pod did not start on $NODE_A"
fi
kc delete pod verify-v9-pod-b2 --wait=true --ignore-not-found >/dev/null 2>&1 || true
kc delete pvc verify-v9-blk --wait=true --ignore-not-found >/dev/null 2>&1 || true

section "V10 CSI inline ephemeral and generic ephemeral volumes"
cat <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata: {name: verify-v10-inline}
spec:
  nodeSelector: {kubernetes.io/hostname: $NODE_A}
  tolerations: $POD_TOLERATIONS
  terminationGracePeriodSeconds: 1
  containers:
    - name: shell
      image: $IMAGE
      command: ["sleep", "infinity"]
      volumeMounts: [{name: eph, mountPath: /data}]
  volumes:
    - name: eph
      csi:
        driver: $DRIVER
        volumeAttributes:
          pool: $POOL_NAME
          directIO: "$DIRECT_IO"
          size: "1Gi"
EOF
if wait_for 180 "V10 inline ephemeral pod" pod_running_on verify-v10-inline "$NODE_A"; then
	kc exec verify-v10-inline -- sh -c 'echo inline-ok > /data/inline.txt && sync'
	if [[ -n $(ephemeral_dirs "$NODE_A") ]]; then
		pass "V10 inline ephemeral directory created under $POOL_DIR/ephemeral"
	else
		fail "V10 inline ephemeral directory missing under $POOL_DIR/ephemeral"
	fi
	kc delete pod verify-v10-inline --wait=true >/dev/null 2>&1 || true
	if wait_for 120 "V10 .ephemeral cleanup" ephemeral_dir_empty "$NODE_A"; then
		pass "V10 inline ephemeral directory cleaned up after pod deletion"
	else
		fail "V10 inline ephemeral directory left behind after pod deletion"
	fi
else
	fail "V10 inline ephemeral pod did not start"
fi
cat <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata: {name: verify-v10-generic}
spec:
  nodeSelector: {kubernetes.io/hostname: $NODE_B}
  tolerations: $POD_TOLERATIONS
  terminationGracePeriodSeconds: 1
  containers:
    - name: shell
      image: $IMAGE
      command: ["sleep", "infinity"]
      volumeMounts: [{name: eph, mountPath: /data}]
  volumes:
    - name: eph
      ephemeral:
        volumeClaimTemplate:
          spec:
            accessModes: [ReadWriteOnce]
            storageClassName: $SC_NAME
            resources:
              requests:
                storage: 1Gi
EOF
if wait_for 180 "V10 generic ephemeral pod" pod_running_on verify-v10-generic "$NODE_B"; then
	kc exec verify-v10-generic -- sh -c 'echo generic-ok > /data/generic.txt && sync'
	if pvc_bound verify-v10-generic-eph; then
		pass "V10 generic ephemeral PVC verify-v10-generic-eph bound and mounted"
	else
		fail "V10 generic ephemeral PVC verify-v10-generic-eph not bound"
	fi
	kc delete pod verify-v10-generic --wait=true >/dev/null 2>&1 || true
	if wait_for 180 "V10 generic ephemeral PVC cleanup" pvc_deleted verify-v10-generic-eph; then
		pass "V10 generic ephemeral PVC deleted after pod deletion"
	else
		fail "V10 generic ephemeral PVC survived pod deletion"
	fi
else
	fail "V10 generic ephemeral pod did not start"
fi

section "V11 LUKS2 encrypted volume, online expand, and cross-node move"
kc create secret generic verify-luks-secret --from-literal=passphrase='super-secret-luks2-passphrase-2026' --dry-run=client -o yaml | kc apply -f - >/dev/null
cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-luks}
provisioner: $DRIVER
allowVolumeExpansion: true
parameters:
  pool: $POOL_NAME
  directIO: "$DIRECT_IO"
  encrypted: "true"
  csi.storage.k8s.io/node-publish-secret-name: verify-luks-secret
  csi.storage.k8s.io/node-publish-secret-namespace: $NS
EOF
pvc verify-v11-luks "$SC_NAME-luks" 1Gi
wait_for 120 "V11 LUKS PVC bound" pvc_bound verify-v11-luks
V11_VOL=$(kc get pvc verify-v11-luks -o jsonpath='{.spec.volumeName}')
V11_IMG="$(vol_dir "$V11_VOL")/disk.img"
V11_MARKER="SECRET-CIPHERTEXT-CHECK-V11-998877"
run_pod verify-v11-pod-a "$NODE_A" verify-v11-luks
if wait_for 180 "V11 encrypted pod on $NODE_A" pod_running_on verify-v11-pod-a "$NODE_A"; then
	kc exec verify-v11-pod-a -- sh -c "printf '%s' '$V11_MARKER' > /data/secret.txt && sync"
	LUKS_MAGIC=$(on_node "$NODE_A" head -c 6 "$V11_IMG" 2>/dev/null | od -An -tx1 | tr -d ' \n' || true)
	if [[ $LUKS_MAGIC == 4c554b53babe ]] && ! on_node "$NODE_A" grep -F -q "$V11_MARKER" "$V11_IMG"; then
		pass "V11 backing disk.img has LUKS2 header and zero plaintext marker"
	else
		fail "V11 backing disk.img LUKS check failed (magic=$LUKS_MAGIC)"
	fi
	kc patch pvc verify-v11-luks -p '{"spec":{"resources":{"requests":{"storage":"2Gi"}}}}' --type=merge >/dev/null
	if wait_for 300 "V11 LUKS expanded" df_mb_at_least verify-v11-pod-a 1800; then
		pass "V11 LUKS2 encrypted volume expanded online"
	else
		fail "V11 LUKS2 encrypted volume did not expand online"
	fi
	kc delete pod verify-v11-pod-a --wait=true --ignore-not-found >/dev/null 2>&1 || true
	wait_for 120 "V11 encrypted volume unpublished on $NODE_A" volume_unpublished "$NODE_A" "$V11_VOL" || true
	run_pod verify-v11-pod-b "$NODE_B" verify-v11-luks
	if wait_for 180 "V11 encrypted pod on $NODE_B" pod_running_on verify-v11-pod-b "$NODE_B" &&
		[[ $(kc exec verify-v11-pod-b -- cat /data/secret.txt 2>/dev/null || true) == "$V11_MARKER" ]]; then
		pass "V11 encrypted volume moved to $NODE_B and read plaintext intact"
	else
		fail "V11 encrypted volume move to $NODE_B failed"
	fi
else
	fail "V11 encrypted pod did not start on $NODE_A"
fi
kc delete pod verify-v11-pod-b --wait=true --ignore-not-found >/dev/null 2>&1 || true
kc delete pvc verify-v11-luks --wait=true --ignore-not-found >/dev/null 2>&1 || true
kc delete secret verify-luks-secret --ignore-not-found >/dev/null 2>&1 || true

section "V12 block I/O QoS (iopsLimit/bpsLimit)"
cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-qos}
provisioner: $DRIVER
parameters: {pool: $POOL_NAME, directIO: "$DIRECT_IO", iopsLimit: "500", bpsLimit: "50Mi"}
EOF
pvc verify-v12-qos "$SC_NAME-qos" 1Gi
wait_for 120 "V12 QoS PVC bound" pvc_bound verify-v12-qos
run_pod verify-v12-pod "$NODE_A" verify-v12-qos
if wait_for 180 "V12 QoS pod on $NODE_A" pod_running_on verify-v12-pod "$NODE_A" &&
	kc exec verify-v12-pod -- sh -c 'echo qos-ok > /data/qos.txt && sync' >/dev/null 2>&1; then
	pass "V12 QoS-enabled volume published and writable on $NODE_A"
	V12_UID=$(kc get pod verify-v12-pod -o jsonpath='{.metadata.uid}')
	V12_UID_UNDER=${V12_UID//-/_}
	if on_node "$NODE_A" grep -qw io /sys/fs/cgroup/cgroup.controllers 2>/dev/null; then
		POD_CG=$(on_node "$NODE_A" find /sys/fs/cgroup -maxdepth 4 -type d \( -name "*pod${V12_UID}*" -o -name "*pod${V12_UID_UNDER}*" \) 2>/dev/null | head -1 || true)
		IOMAX=""
		if [[ -n $POD_CG ]]; then
			IOMAX=$(on_node "$NODE_A" cat "$POD_CG/io.max" 2>/dev/null || true)
		fi
		if grep -q 'rbps=52428800' <<<"$IOMAX" && grep -q 'riops=500' <<<"$IOMAX"; then
			pass "V12 cgroup v2 io.max enforced on $NODE_A ($IOMAX)"
		elif [[ -n $POD_CG ]] && on_node "$NODE_A" test -f "$POD_CG/io.max" 2>/dev/null; then
			fail "V12 $POD_CG/io.max exists on $NODE_A but expected limits were not written ($IOMAX)"
		else
			note "V12 cgroup v2 io controller not delegated to pod cgroup ($POD_CG); graceful fallback succeeded"
		fi
	else
		note "V12 host cgroup v2 io controller not enabled on $NODE_A; graceful fallback succeeded"
	fi
else
	fail "V12 QoS pod failed to start or write"
fi
kc delete pod verify-v12-pod --wait=true --ignore-not-found >/dev/null 2>&1 || true
kc delete pvc verify-v12-qos --wait=true --ignore-not-found >/dev/null 2>&1 || true

section "V13 live snapshot restore: unique UUIDs, no MMP stall"
for fs in ext4 xfs; do
	sc=$SC_NAME
	[[ $fs == xfs ]] && sc=$SC_NAME-xfs
	pvc "verify-v13-$fs" "$sc" 1Gi
	if ! wait_for 120 "V13 $fs PVC bound" pvc_bound "verify-v13-$fs"; then
		fail "V13 $fs source PVC not bound"
		continue
	fi
	run_pod "verify-v13-$fs-src" "$NODE_A" "verify-v13-$fs"
	if ! wait_for 180 "V13 $fs source pod" pod_running_on "verify-v13-$fs-src" "$NODE_A"; then
		fail "V13 $fs source pod did not start"
		continue
	fi
	kc exec "verify-v13-$fs-src" -- bash -c 'set -e; mkdir -p /data/d; dd if=/dev/urandom of=/data/d/x bs=1M count=8 status=none; sync'
	V13_SHA=$(pod_sha "verify-v13-$fs-src" /data/d)
	cat <<EOF | kc apply -f - >/dev/null
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata: {name: verify-v13-$fs-snap}
spec:
  volumeSnapshotClassName: $SC_NAME-live
  source: {persistentVolumeClaimName: verify-v13-$fs}
EOF
	wait_for 300 "V13 $fs snapshot ready" bash -c "[[ \$(kubectl -n $NS get volumesnapshot verify-v13-$fs-snap -o jsonpath='{.status.readyToUse}') == true ]]" || true
	t0=$(date +%s)
	pvc "verify-v13-$fs-r" "$sc" 1Gi "{name: verify-v13-$fs-snap, kind: VolumeSnapshot, apiGroup: snapshot.storage.k8s.io}"
	wait_for 300 "V13 $fs restore bound" pvc_bound "verify-v13-$fs-r" || true
	t1=$(date +%s)
	run_pod "verify-v13-$fs-dst" "$NODE_A" "verify-v13-$fs-r"
	if wait_for 180 "V13 $fs restore pod next to its source" pod_running_on "verify-v13-$fs-dst" "$NODE_A" &&
		[[ $(pod_sha "verify-v13-$fs-dst" /data/d) == "$V13_SHA" ]]; then
		src_uuid=$(fs_uuid "$NODE_A" "$(vol_dir "$(kc get pvc "verify-v13-$fs" -o jsonpath='{.spec.volumeName}')")/disk.img")
		dst_uuid=$(fs_uuid "$NODE_A" "$(vol_dir "$(kc get pvc "verify-v13-$fs-r" -o jsonpath='{.spec.volumeName}')")/disk.img")
		note "V13 $fs restore provisioned in $((t1 - t0))s; UUIDs $src_uuid / $dst_uuid"
		if [[ -n $src_uuid && -n $dst_uuid && $src_uuid != "$dst_uuid" && $((t1 - t0)) -lt 40 ]]; then
			pass "V13 $fs live-snapshot restore mounted RW next to its source with its own UUID in $((t1 - t0))s"
		else
			fail "V13 $fs restore UUID not unique or provisioning too slow ($((t1 - t0))s)"
		fi
	else
		fail "V13 $fs restore did not mount next to its source with matching data"
	fi
	kc delete pod "verify-v13-$fs-src" "verify-v13-$fs-dst" --wait=true --ignore-not-found >/dev/null 2>&1 || true
	kc delete volumesnapshot "verify-v13-$fs-snap" --wait=true --ignore-not-found >/dev/null 2>&1 || true
	kc delete pvc "verify-v13-$fs" "verify-v13-$fs-r" --wait=true --ignore-not-found >/dev/null 2>&1 || true
done

section "V14 template images"
for i in 1 2 3; do pvc "verify-v14-$i" "$SC_NAME" 3Gi; done
if wait_for 180 "V14 PVCs bound" bash -c "for i in 1 2 3; do [[ \$(kubectl -n $NS get pvc verify-v14-\$i -o jsonpath='{.status.phase}') == Bound ]] || exit 1; done"; then
	V14_UUIDS=""
	V14_METHODS=""
	for i in 1 2 3; do
		d=$(vol_dir "$(kc get pvc "verify-v14-$i" -o jsonpath='{.spec.volumeName}')")
		V14_UUIDS+="$(fs_uuid "$NODE_A" "$d/disk.img") "
		V14_METHODS+="$(on_node "$NODE_A" cat "$d/volume.json" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("copyMethod",""))') "
	done
	V14_TPL=$(on_node "$NODE_A" ls "$POOL_DIR/.templates" 2>/dev/null | tr '\n' ' ')
	note "V14 copy methods: $V14_METHODS; UUIDs: $V14_UUIDS; templates: $V14_TPL"
	if [[ $(tr ' ' '\n' <<<"$V14_METHODS" | grep -c '^template$') == 3 &&
		$(tr ' ' '\n' <<<"$V14_UUIDS" | grep -v '^$' | sort -u | wc -l | tr -d ' ') == 3 && -n $V14_TPL ]]; then
		pass "V14 three volumes cloned from one template, each with its own UUID"
	else
		fail "V14 volumes not created from a template or UUIDs repeat"
	fi
	run_pod verify-v14-pod "$NODE_A" verify-v14-2
	if wait_for 180 "V14 template volume pod" pod_running_on verify-v14-pod "$NODE_A" &&
		kc exec verify-v14-pod -- bash -c 'echo ok > /data/t && sync' >/dev/null; then
		pass "V14 template-cloned volume mounts and writes"
	else
		fail "V14 template-cloned volume did not mount"
	fi
	kc delete pod verify-v14-pod --wait=true --ignore-not-found >/dev/null 2>&1 || true
else
	fail "V14 PVCs not bound"
fi
kc delete pvc verify-v14-1 verify-v14-2 verify-v14-3 --wait=true --ignore-not-found >/dev/null 2>&1 || true

if [[ $VERIFY_NBD == 1 ]]; then
	section "V15 multi-connection NBD backend (FS, Block, LUKS2, online expand, zero-downtime restart, GPFS guard)"
	if on_node "$NODE_A" test -d /sys/module/nbd && on_node "$NODE_B" test -d /sys/module/nbd; then
		pass "V15 kernel nbd module loaded on $NODE_A and $NODE_B"
	else
		fail "V15 kernel nbd module missing on $NODE_A or $NODE_B"
	fi
	kc create secret generic verify-nbd-luks-secret --from-literal=passphrase='super-secret-nbd-luks2-2026' --dry-run=client -o yaml | kc apply -f - >/dev/null
	cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-nbd}
provisioner: $DRIVER
allowVolumeExpansion: true
parameters: {pool: $POOL_NAME, ioBackend: nbd, directIO: required, fsType: ext4, trimOnUnmount: "true"}
---
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-nbd-block}
provisioner: $DRIVER
allowVolumeExpansion: true
parameters: {pool: $POOL_NAME, ioBackend: nbd, directIO: required, volumeMode: block}
---
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-nbd-auto}
provisioner: $DRIVER
allowVolumeExpansion: true
parameters: {pool: $POOL_NAME, ioBackend: auto, directIO: required, fsType: ext4}
---
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-nbd-luks}
provisioner: $DRIVER
allowVolumeExpansion: true
parameters:
  pool: $POOL_NAME
  ioBackend: nbd
  directIO: required
  encrypted: "true"
  csi.storage.k8s.io/node-publish-secret-name: verify-nbd-luks-secret
  csi.storage.k8s.io/node-publish-secret-namespace: $NS
EOF

	# NBD Filesystem: mount, write (4 MiB coalescer), online expand, zero-downtime restart, trim & takeover
	pvc verify-v15-fs "$SC_NAME-nbd" 1Gi
	wait_for 120 "V15 NBD FS PVC bound" pvc_bound verify-v15-fs
	V15_FS_VOL=$(kc get pvc verify-v15-fs -o jsonpath='{.spec.volumeName}')
	V15_FS_IMG="$(vol_dir "$V15_FS_VOL")/disk.img"
	run_pod verify-v15-fs-a "$NODE_A" verify-v15-fs
	if wait_for 180 "V15 NBD FS pod on $NODE_A" pod_running_on verify-v15-fs-a "$NODE_A"; then
		V15_SRC=$(on_node "$NODE_A" grep "$V15_FS_VOL" /proc/mounts | head -1 | awk '{print $1}' || true)
		if [[ $V15_SRC == /dev/nbd* ]]; then
			pass "V15 NBD FS mounted via $V15_SRC with directIO=required"
		else
			fail "V15 NBD FS expected /dev/nbd*, got '$V15_SRC'"
		fi
		kc exec verify-v15-fs-a -- bash -c '
			set -e
			mkdir -p /data/keep /data/scratch
			dd if=/dev/urandom of=/data/scratch/big.bin bs=1M count=64 status=none
			for i in $(seq 1 100); do echo "nbd-$i" > "/data/keep/f$i"; done
			sync
		'
		V15_KEEP_SHA=$(pod_sha verify-v15-fs-a /data/keep)
		V15_ALL_SHA=$(pod_sha verify-v15-fs-a /data)
		kc patch pvc verify-v15-fs -p '{"spec":{"resources":{"requests":{"storage":"2Gi"}}}}' --type=merge >/dev/null
		if wait_for 300 "V15 NBD FS expanded" df_mb_at_least verify-v15-fs-a 1800 &&
			[[ $(pod_sha verify-v15-fs-a /data) == "$V15_ALL_SHA" ]]; then
			pass "V15 NBD FS expanded online 1Gi -> 2Gi with intact data"
		else
			fail "V15 NBD FS online expansion failed"
		fi
		if [[ $NODE_HOST_NETWORK == true ]]; then
			kc exec verify-v15-fs-a -- sh -c '
				(
					mkdir -p /data/io
					for i in $(seq 1 30); do
						dd if=/dev/urandom of="/data/io/w$i.bin" bs=1M count=1 status=none || { echo "FAIL:$i" > /tmp/nbd_io.status; exit 1; }
						sync || { echo "FAIL:sync-$i" > /tmp/nbd_io.status; exit 1; }
						sleep 0.5
					done
					echo OK > /tmp/nbd_io.status
				) </dev/null >/dev/null 2>&1 &
			'
			sleep 2
			restart_node_plugin "$NODE_A"
			if wait_for 120 "V15 continuous NBD I/O finished" bash -c "kubectl -n $NS exec verify-v15-fs-a -- test -f /tmp/nbd_io.status" &&
				[[ $(kc exec verify-v15-fs-a -- cat /tmp/nbd_io.status 2>/dev/null || true) == OK ]] &&
				[[ $(pod_sha verify-v15-fs-a /data/keep) == "$V15_KEEP_SHA" ]]; then
				pass "V15 NBD zero-downtime node plugin restart kept continuous I/O (30/30) and data intact"
			else
				fail "V15 NBD zero-downtime restart failed (status=$(kc exec verify-v15-fs-a -- cat /tmp/nbd_io.status 2>/dev/null || echo missing))"
			fi
		else
			note "V15 skipping NBD zero-downtime Netlink reconnect check because NODE_HOST_NETWORK!=true"
		fi
		V15_DU_BEFORE=$(pool_du "$NODE_A" "$V15_FS_IMG" || echo 0)
		kc exec verify-v15-fs-a -- sh -c 'rm -rf /data/scratch /data/io && sync' >/dev/null 2>&1 || true
		kc delete pod verify-v15-fs-a --wait=true --ignore-not-found >/dev/null 2>&1 || true
		wait_for 120 "V15 NBD FS unpublished on $NODE_A" volume_unpublished "$NODE_A" "$V15_FS_VOL" || true
		V15_DU_AFTER=$(pool_du "$NODE_A" "$V15_FS_IMG" || echo 0)
		if ((V15_DU_AFTER < V15_DU_BEFORE)); then
			pass "V15 NBD unmount FITRIM reclaimed pool space ($V15_DU_BEFORE -> $V15_DU_AFTER bytes)"
		else
			note "V15 NBD unmount FITRIM did not shrink allocated bytes ($V15_DU_BEFORE -> $V15_DU_AFTER bytes)"
		fi
		run_pod verify-v15-fs-b "$NODE_B" verify-v15-fs
		if wait_for 180 "V15 NBD FS takeover on $NODE_B" pod_running_on verify-v15-fs-b "$NODE_B" &&
			[[ $(pod_sha verify-v15-fs-b /data/keep) == "$V15_KEEP_SHA" ]]; then
			pass "V15 NBD FS cross-node takeover to $NODE_B preserved data"
		else
			fail "V15 NBD FS cross-node takeover to $NODE_B failed"
		fi
		kc delete pod verify-v15-fs-b --wait=true --ignore-not-found >/dev/null 2>&1 || true
	else
		fail "V15 NBD FS pod did not start on $NODE_A"
	fi
	kc delete pvc verify-v15-fs --wait=true --ignore-not-found >/dev/null 2>&1 || true

	# NBD Raw Block: mount, online expand, NodeGetVolumeStats, cross-node fence & takeover
	cat <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: verify-v15-blk}
spec:
  storageClassName: $SC_NAME-nbd-block
  volumeMode: Block
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
EOF
	wait_for 120 "V15 NBD block PVC bound" pvc_bound verify-v15-blk
	V15_BLK_VOL=$(kc get pvc verify-v15-blk -o jsonpath='{.spec.volumeName}')
	run_block_pod verify-v15-blk-a "$NODE_A" verify-v15-blk
	if wait_for 180 "V15 NBD block pod on $NODE_A" pod_running_on verify-v15-blk-a "$NODE_A"; then
		kc exec verify-v15-blk-a -- sh -c 'printf "NBD-BLOCK-V15-MARKER" | dd of=/dev/xvdblk bs=512 count=1 conv=notrunc,fsync status=none'
		kc patch pvc verify-v15-blk -p '{"spec":{"resources":{"requests":{"storage":"2Gi"}}}}' --type=merge >/dev/null
		if wait_for 300 "V15 NBD block expanded" block_size_is verify-v15-blk-a 2147483648 &&
			[[ $(kc exec verify-v15-blk-a -- sh -c 'dd if=/dev/xvdblk bs=512 count=1 status=none | tr -d "\0"' 2>/dev/null || true) == NBD-BLOCK-V15-MARKER ]]; then
			pass "V15 NBD raw block expanded online 1Gi -> 2Gi with marker intact"
		else
			fail "V15 NBD raw block online expand or marker check failed"
		fi
		# Trigger kubelet volume stats summary to exercise NodeGetVolumeStats on raw block global map path.
		kubectl get --raw "/api/v1/nodes/$NODE_A/proxy/stats/summary" >/dev/null 2>&1 || true
		NODE_A_POD=$(kc get pod -l app.kubernetes.io/component=node --field-selector "spec.nodeName=$NODE_A" -o jsonpath='{.items[0].metadata.name}')
		V15_METRICS=$(scrape_metrics_path "pods/$NODE_A_POD" "pod/$NODE_A_POD" "$NODE_METRICS_PORT_EFF")
		if ! grep -q 'loop_csi_rpc_requests_total{code="NotFound",method="/csi.v1.Node/NodeGetVolumeStats"}' <<<"$V15_METRICS"; then
			pass "V15 NodeGetVolumeStats on NBD raw block returned zero NotFound errors"
		else
			fail "V15 NodeGetVolumeStats returned NotFound on NBD raw block"
		fi
		run_block_pod verify-v15-blk-fence "$NODE_B" verify-v15-blk
		if refused_with verify-v15-blk-fence "in use|FailedPrecondition|mounted" 90; then
			pass "V15 NBD raw block second writer on $NODE_B refused"
		else
			fail "V15 NBD raw block second writer on $NODE_B was not refused"
		fi
		del_pod verify-v15-blk-fence
		kc delete pod verify-v15-blk-a --wait=true --ignore-not-found >/dev/null 2>&1 || true
		wait_for 120 "V15 NBD block unpublished on $NODE_A" volume_unpublished "$NODE_A" "$V15_BLK_VOL" || true
		run_block_pod verify-v15-blk-b "$NODE_B" verify-v15-blk
		if wait_for 180 "V15 NBD block takeover on $NODE_B" pod_running_on verify-v15-blk-b "$NODE_B" &&
			[[ $(kc exec verify-v15-blk-b -- sh -c 'dd if=/dev/xvdblk bs=512 count=1 status=none | tr -d "\0"' 2>/dev/null || true) == NBD-BLOCK-V15-MARKER ]]; then
			pass "V15 NBD raw block cross-node takeover to $NODE_B preserved marker"
		else
			fail "V15 NBD raw block cross-node takeover failed"
		fi
		kc delete pod verify-v15-blk-b --wait=true --ignore-not-found >/dev/null 2>&1 || true
	else
		fail "V15 NBD block pod did not start on $NODE_A"
	fi
	kc delete pvc verify-v15-blk --wait=true --ignore-not-found >/dev/null 2>&1 || true

	# NBD LUKS2 encrypted volume: header check, online expand, cross-node move
	pvc verify-v15-luks "$SC_NAME-nbd-luks" 1Gi
	wait_for 120 "V15 NBD LUKS PVC bound" pvc_bound verify-v15-luks
	V15_LUKS_VOL=$(kc get pvc verify-v15-luks -o jsonpath='{.spec.volumeName}')
	V15_LUKS_IMG="$(vol_dir "$V15_LUKS_VOL")/disk.img"
	V15_LUKS_MARKER="NBD-LUKS2-SECRET-V15-776655"
	run_pod verify-v15-luks-a "$NODE_A" verify-v15-luks
	if wait_for 180 "V15 NBD LUKS pod on $NODE_A" pod_running_on verify-v15-luks-a "$NODE_A"; then
		kc exec verify-v15-luks-a -- sh -c "printf '%s' '$V15_LUKS_MARKER' > /data/secret.txt && sync"
		V15_MAGIC=$(on_node "$NODE_A" head -c 6 "$V15_LUKS_IMG" 2>/dev/null | od -An -tx1 | tr -d ' \n' || true)
		if [[ $V15_MAGIC == 4c554b53babe ]] && ! on_node "$NODE_A" grep -F -q "$V15_LUKS_MARKER" "$V15_LUKS_IMG"; then
			pass "V15 NBD LUKS2 image has valid header and zero plaintext leak"
		else
			fail "V15 NBD LUKS2 ciphertext verification failed (magic=$V15_MAGIC)"
		fi
		kc patch pvc verify-v15-luks -p '{"spec":{"resources":{"requests":{"storage":"2Gi"}}}}' --type=merge >/dev/null
		if wait_for 300 "V15 NBD LUKS expanded" df_mb_at_least verify-v15-luks-a 1800; then
			pass "V15 NBD LUKS2 expanded online 1Gi -> 2Gi"
		else
			fail "V15 NBD LUKS2 online expand failed"
		fi
		kc delete pod verify-v15-luks-a --wait=true --ignore-not-found >/dev/null 2>&1 || true
		wait_for 120 "V15 NBD LUKS unpublished on $NODE_A" volume_unpublished "$NODE_A" "$V15_LUKS_VOL" || true
		run_pod verify-v15-luks-b "$NODE_B" verify-v15-luks
		if wait_for 180 "V15 NBD LUKS pod on $NODE_B" pod_running_on verify-v15-luks-b "$NODE_B" &&
			[[ $(kc exec verify-v15-luks-b -- cat /data/secret.txt 2>/dev/null || true) == "$V15_LUKS_MARKER" ]]; then
			pass "V15 NBD LUKS2 moved to $NODE_B with plaintext intact"
		else
			fail "V15 NBD LUKS2 cross-node move failed"
		fi
		kc delete pod verify-v15-luks-b --wait=true --ignore-not-found >/dev/null 2>&1 || true
	else
		fail "V15 NBD LUKS pod did not start on $NODE_A"
	fi
	kc delete pvc verify-v15-luks --wait=true --ignore-not-found >/dev/null 2>&1 || true
	kc delete secret verify-nbd-luks-secret --ignore-not-found >/dev/null 2>&1 || true

	# GPFS-specific checks: ioBackend=auto selects NBD, and loop+directIO=required is refused
	if [[ $mount_a == *" gpfs"* ]]; then
		pvc verify-v15-auto "$SC_NAME-nbd-auto" 1Gi
		wait_for 120 "V15 auto PVC bound" pvc_bound verify-v15-auto
		V15_AUTO_VOL=$(kc get pvc verify-v15-auto -o jsonpath='{.spec.volumeName}')
		run_pod verify-v15-auto-a "$NODE_A" verify-v15-auto
		if wait_for 180 "V15 auto pod on $NODE_A" pod_running_on verify-v15-auto-a "$NODE_A"; then
			V15_AUTO_SRC=$(on_node "$NODE_A" grep "$V15_AUTO_VOL" /proc/mounts | head -1 | awk '{print $1}' || true)
			if [[ $V15_AUTO_SRC == /dev/nbd* ]]; then
				pass "V15 ioBackend=auto on GPFS automatically selected NBD ($V15_AUTO_SRC)"
			else
				fail "V15 ioBackend=auto on GPFS expected /dev/nbd*, got '$V15_AUTO_SRC'"
			fi
		else
			fail "V15 ioBackend=auto pod did not start on $NODE_A"
		fi
		kc delete pod verify-v15-auto-a --wait=true --ignore-not-found >/dev/null 2>&1 || true
		kc delete pvc verify-v15-auto --wait=true --ignore-not-found >/dev/null 2>&1 || true

		cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-gpfs-loop-dio}
provisioner: $DRIVER
parameters: {pool: $POOL_NAME, ioBackend: loop, directIO: required}
EOF
		pvc verify-v15-gpfs-dio "$SC_NAME-gpfs-loop-dio" 1Gi
		wait_for 120 "V15 GPFS loop directIO PVC bound" pvc_bound verify-v15-gpfs-dio
		run_pod verify-v15-gpfs-dio-a "$NODE_A" verify-v15-gpfs-dio
		if refused_with verify-v15-gpfs-dio-a "gpfs|direct|O_DIRECT|nbd" 90; then
			pass "V15 GPFS loop directIO=required guard safely refused mount"
		else
			fail "V15 GPFS loop directIO=required was not refused"
		fi
		del_pod verify-v15-gpfs-dio-a
		kc delete pvc verify-v15-gpfs-dio --wait=true --ignore-not-found >/dev/null 2>&1 || true
	fi
fi

if [[ $VERIFY_V04 == 1 ]]; then
	section "V16 v0.4.0 hardening, durability, trash restore, and PVC pool-mounter"

	# V16a: PVC-backed pool-mounter anchor (when VERIFY_PVC_POOL_SC is configured)
	if [[ -n $VERIFY_PVC_POOL_SC ]]; then
		PM_DS="loop-verify-loop-csi-pool-mounter-pvcpool"
		if wait_for 180 "pool-mounter DaemonSet ready" bash -c "
			[[ \$(kubectl -n $NS get ds $PM_DS -o jsonpath='{.status.numberReady}' 2>/dev/null) == 2 ]]"; then
			pass "V16a PVC-backed pool-mounter DaemonSet $PM_DS ready on both nodes"
		else
			fail "V16a pool-mounter DaemonSet $PM_DS did not reach 2/2 Ready"
		fi
		PVC_TOPO_KEY="$DRIVER/pool-pvcpool"
		pvc_topo_ok=1
		for n in "$NODE_A" "$NODE_B"; do
			if ! kubectl get csinode "$n" -o json | python3 -c '
import json, sys
doc = json.load(sys.stdin)
drv, topo = sys.argv[1], sys.argv[2]
for d in (doc.get("spec") or {}).get("drivers") or []:
    if d.get("name") == drv and topo in (d.get("topologyKeys") or []):
        sys.exit(0)
sys.exit(1)
' "$DRIVER" "$PVC_TOPO_KEY"; then
				pvc_topo_ok=0
			fi
		done
		if [[ $pvc_topo_ok == 1 ]]; then
			pass "V16a CSINode advertises topology key $PVC_TOPO_KEY on both nodes"
		else
			fail "V16a CSINode missing topology key $PVC_TOPO_KEY"
		fi
		pvc verify-v16-pvcpool "$SC_NAME-pvcpool" 1Gi
		if wait_for 120 "V16a PVC-pool PVC bound" pvc_bound verify-v16-pvcpool; then
			V16_PVC_VOL=$(kc get pvc verify-v16-pvcpool -o jsonpath='{.spec.volumeName}')
			run_pod verify-v16-pvcpool-a "$NODE_A" verify-v16-pvcpool
			if wait_for 180 "V16a PVC-pool pod on $NODE_A" pod_running_on verify-v16-pvcpool-a "$NODE_A"; then
				kc exec verify-v16-pvcpool-a -- bash -c '
					set -e
					mkdir -p /data/anchor
					dd if=/dev/urandom of=/data/anchor/seed.bin bs=1M count=8 status=none
					echo anchor-ok > /data/anchor/marker.txt
					sync
				'
				V16_PVC_SHA=$(pod_sha verify-v16-pvcpool-a /data/anchor)
				kc exec verify-v16-pvcpool-a -- sh -c '
					(
						mkdir -p /data/io
						for i in $(seq 1 20); do
							dd if=/dev/urandom of="/data/io/w$i.bin" bs=1M count=1 status=none || { echo "FAIL:$i" > /tmp/pm_io.status; exit 1; }
							sync || { echo "FAIL:sync-$i" > /tmp/pm_io.status; exit 1; }
							sleep 0.5
						done
						echo OK > /tmp/pm_io.status
					) </dev/null >/dev/null 2>&1 &
				'
				sleep 2
				kc delete pod -l app.kubernetes.io/component=pool-mounter --field-selector "spec.nodeName=$NODE_A" --wait=true >/dev/null
				wait_for 120 "pool-mounter recovered on $NODE_A" bash -c "
					[[ \$(kubectl -n $NS get pod -l app.kubernetes.io/component=pool-mounter --field-selector spec.nodeName=$NODE_A \
						-o jsonpath='{.items[0].status.containerStatuses[0].ready}' 2>/dev/null) == true ]]" || true
				if wait_for 120 "V16a continuous I/O finished" bash -c "kubectl -n $NS exec verify-v16-pvcpool-a -- test -f /tmp/pm_io.status" &&
					[[ $(kc exec verify-v16-pvcpool-a -- cat /tmp/pm_io.status 2>/dev/null || true) == OK ]] &&
					[[ $(pod_sha verify-v16-pvcpool-a /data/anchor) == "$V16_PVC_SHA" ]]; then
					pass "V16a PVC-backed pool-mounter deletion preserved active I/O (20/20) and data intact"
				else
					fail "V16a PVC-backed pool-mounter deletion disrupted active I/O (status=$(kc exec verify-v16-pvcpool-a -- cat /tmp/pm_io.status 2>/dev/null || echo missing))"
				fi
				kc delete pod verify-v16-pvcpool-a --wait=true --ignore-not-found >/dev/null 2>&1 || true
				wait_for 120 "V16a PVC-pool volume unpublished on $NODE_A" bash -c "
					! kubectl -n $NS exec $(shell_pod "$NODE_A") -- nsenter -t 1 -m -- test -e /var/lib/kubelet/plugins/$DRIVER/state/pvcpool_${V16_PVC_VOL}.json" || true
				run_pod verify-v16-pvcpool-b "$NODE_B" verify-v16-pvcpool
				if wait_for 180 "V16a PVC-pool takeover on $NODE_B" pod_running_on verify-v16-pvcpool-b "$NODE_B" &&
					[[ $(pod_sha verify-v16-pvcpool-b /data/anchor) == "$V16_PVC_SHA" ]]; then
					pass "V16a PVC-backed pool volume cross-node takeover to $NODE_B preserved data"
				else
					fail "V16a PVC-backed pool volume cross-node takeover failed"
				fi
				kc delete pod verify-v16-pvcpool-b --wait=true --ignore-not-found >/dev/null 2>&1 || true
			else
				fail "V16a PVC-pool pod did not start on $NODE_A"
			fi
		else
			fail "V16a PVC-pool PVC did not bind"
		fi
		kc delete pvc verify-v16-pvcpool --wait=true --ignore-not-found >/dev/null 2>&1 || true
	fi

	# V16b: NBD writeCoalesce=sync + preallocate=true and writeCoalesce=off
	if [[ $VERIFY_NBD == 1 ]]; then
		cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-nbd-sync}
provisioner: $DRIVER
allowVolumeExpansion: true
parameters: {pool: $POOL_NAME, ioBackend: nbd, directIO: required, writeCoalesce: sync, preallocate: "true", fsType: ext4}
---
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-nbd-off}
provisioner: $DRIVER
allowVolumeExpansion: true
parameters: {pool: $POOL_NAME, ioBackend: nbd, directIO: required, writeCoalesce: "off", fsType: ext4}
EOF
		pvc verify-v16-sync "$SC_NAME-nbd-sync" 1Gi
		wait_for 120 "V16b sync/prealloc PVC bound" pvc_bound verify-v16-sync
		V16_SYNC_VOL=$(kc get pvc verify-v16-sync -o jsonpath='{.spec.volumeName}')
		V16_SYNC_IMG="$(vol_dir "$V16_SYNC_VOL")/disk.img"
		V16_PREALLOC_1G=$(pool_du "$NODE_A" "$V16_SYNC_IMG" || echo 0)
		if ((V16_PREALLOC_1G >= 996147200)); then
			pass "V16b preallocate=true allocated $V16_PREALLOC_1G bytes on 1Gi create"
		else
			fail "V16b preallocate=true allocated only $V16_PREALLOC_1G bytes (expected >= 950 MiB)"
		fi
		run_pod verify-v16-sync-a "$NODE_A" verify-v16-sync
		if wait_for 180 "V16b sync/prealloc pod on $NODE_A" pod_running_on verify-v16-sync-a "$NODE_A"; then
			kc exec verify-v16-sync-a -- bash -c 'set -e; mkdir -p /data/sync; dd if=/dev/urandom of=/data/sync/blob.bin bs=1M count=32 status=none; sync'
			V16_SYNC_SHA=$(pod_sha verify-v16-sync-a /data/sync)
			kc patch pvc verify-v16-sync -p '{"spec":{"resources":{"requests":{"storage":"2Gi"}}}}' --type=merge >/dev/null
			if wait_for 300 "V16b sync/prealloc expanded" df_mb_at_least verify-v16-sync-a 1800 &&
				[[ $(pod_sha verify-v16-sync-a /data/sync) == "$V16_SYNC_SHA" ]]; then
				V16_PREALLOC_2G=$(pool_du "$NODE_A" "$V16_SYNC_IMG" || echo 0)
				if ((V16_PREALLOC_2G >= 1992294400)); then
					pass "V16b writeCoalesce=sync + preallocate=true expanded 1Gi -> 2Gi ($V16_PREALLOC_2G bytes) with intact data"
				else
					fail "V16b preallocate=true expand allocated only $V16_PREALLOC_2G bytes (expected >= 1900 MiB)"
				fi
			else
				fail "V16b writeCoalesce=sync online expand or data verification failed"
			fi
		else
			fail "V16b sync/prealloc pod did not start"
		fi
		kc delete pod verify-v16-sync-a --wait=true --ignore-not-found >/dev/null 2>&1 || true
		kc delete pvc verify-v16-sync --wait=true --ignore-not-found >/dev/null 2>&1 || true

		pvc verify-v16-off "$SC_NAME-nbd-off" 1Gi
		wait_for 120 "V16b writeCoalesce=off PVC bound" pvc_bound verify-v16-off
		run_pod verify-v16-off-a "$NODE_A" verify-v16-off
		if wait_for 180 "V16b writeCoalesce=off pod on $NODE_A" pod_running_on verify-v16-off-a "$NODE_A"; then
			kc exec verify-v16-off-a -- bash -c 'set -e; mkdir -p /data/off; dd if=/dev/urandom of=/data/off/blob.bin bs=1M count=16 status=none; sync'
			V16_OFF_SHA=$(pod_sha verify-v16-off-a /data/off)
			if [[ -n $V16_OFF_SHA ]]; then
				pass "V16b NBD writeCoalesce=off mounted and verified writes ($V16_OFF_SHA)"
			else
				fail "V16b NBD writeCoalesce=off digest empty"
			fi
		else
			fail "V16b writeCoalesce=off pod did not start"
		fi
		kc delete pod verify-v16-off-a --wait=true --ignore-not-found >/dev/null 2>&1 || true
		kc delete pvc verify-v16-off --wait=true --ignore-not-found >/dev/null 2>&1 || true
	fi

	# V16c: SINGLE_NODE_MULTI_WRITER, ReadWriteOncePod, and raw-block fail-closed live snapshot
	pvc verify-v16-multi "$SC_NAME" 1Gi
	wait_for 120 "V16c multi-writer PVC bound" pvc_bound verify-v16-multi
	run_pod verify-v16-m1 "$NODE_A" verify-v16-multi
	run_pod verify-v16-m2 "$NODE_A" verify-v16-multi
	if wait_for 180 "V16c pod m1 on $NODE_A" pod_running_on verify-v16-m1 "$NODE_A" &&
		wait_for 180 "V16c pod m2 on $NODE_A" pod_running_on verify-v16-m2 "$NODE_A" &&
		kc exec verify-v16-m1 -- sh -c 'echo from-m1 > /data/m.txt && sync' &&
		[[ $(kc exec verify-v16-m2 -- cat /data/m.txt 2>/dev/null || true) == from-m1 ]]; then
		pass "V16c SINGLE_NODE_MULTI_WRITER allowed two pods on $NODE_A to share one RWO PVC"
	else
		fail "V16c SINGLE_NODE_MULTI_WRITER same-node sharing failed"
	fi
	kc delete pod verify-v16-m1 verify-v16-m2 --wait=true --ignore-not-found >/dev/null 2>&1 || true
	kc delete pvc verify-v16-multi --wait=true --ignore-not-found >/dev/null 2>&1 || true

	cat <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: verify-v16-rwop}
spec:
  storageClassName: $SC_NAME
  accessModes: [ReadWriteOncePod]
  resources: {requests: {storage: 1Gi}}
EOF
	wait_for 120 "V16c RWOP PVC bound" pvc_bound verify-v16-rwop
	run_pod verify-v16-rwop-pod "$NODE_A" verify-v16-rwop
	if wait_for 180 "V16c RWOP pod on $NODE_A" pod_running_on verify-v16-rwop-pod "$NODE_A" &&
		kc exec verify-v16-rwop-pod -- sh -c 'echo rwop-ok > /data/rwop.txt && sync' >/dev/null 2>&1; then
		pass "V16c ReadWriteOncePod PVC bound, mounted, and wrote on $NODE_A"
	else
		fail "V16c ReadWriteOncePod mount/write failed"
	fi
	kc delete pod verify-v16-rwop-pod --wait=true --ignore-not-found >/dev/null 2>&1 || true
	kc delete pvc verify-v16-rwop --wait=true --ignore-not-found >/dev/null 2>&1 || true

	cat <<EOF | kc apply -f - >/dev/null
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: verify-v16-blk-fc}
spec:
  storageClassName: $SC_NAME-block
  volumeMode: Block
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
EOF
	wait_for 120 "V16c raw block PVC bound" pvc_bound verify-v16-blk-fc
	run_block_pod verify-v16-blk-fc-pod "$NODE_A" verify-v16-blk-fc
	if wait_for 180 "V16c raw block pod on $NODE_A" pod_running_on verify-v16-blk-fc-pod "$NODE_A"; then
		cat <<EOF | kc apply -f - >/dev/null
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata: {name: verify-v16-blk-snap}
spec:
  volumeSnapshotClassName: $SC_NAME-live
  source: {persistentVolumeClaimName: verify-v16-blk-fc}
EOF
		sleep 25
		v16_blk_ready=$(kc get volumesnapshot verify-v16-blk-snap -o jsonpath='{.status.readyToUse}' 2>/dev/null || true)
		v16_blk_err=$(kc get volumesnapshot verify-v16-blk-snap -o jsonpath='{.status.error.message}' 2>/dev/null || true)
		v16_blk_vsc=$(kc get volumesnapshot verify-v16-blk-snap -o jsonpath='{.status.boundVolumeSnapshotContentName}' 2>/dev/null || true)
		[[ -n $v16_blk_vsc ]] && v16_blk_err="$v16_blk_err $(kubectl get volumesnapshotcontent "$v16_blk_vsc" -o jsonpath='{.status.error.message}' 2>/dev/null || true)"
		if [[ $v16_blk_ready != true ]] && grep -Eqi 'allowUnfrozenLiveCopy|block|freeze|FailedPrecondition' <<<"$v16_blk_err"; then
			pass "V16c live snapshot on mounted raw block volume failed closed without allowUnfrozenLiveCopy"
		else
			fail "V16c raw block live snapshot did not fail closed (ready='$v16_blk_ready' err='$v16_blk_err')"
		fi
		kc delete volumesnapshot verify-v16-blk-snap --wait=false --ignore-not-found >/dev/null 2>&1 || true
	else
		fail "V16c raw block pod did not start"
	fi
	kc delete pod verify-v16-blk-fc-pod --wait=true --ignore-not-found >/dev/null 2>&1 || true
	kc delete pvc verify-v16-blk-fc --wait=true --ignore-not-found >/dev/null 2>&1 || true

	# V16d: Soft-delete .trash retention, zombie lease stripping, and inspect --restore-trash
	pvc verify-v16-trash "$SC_NAME" 1Gi
	wait_for 120 "V16d trash PVC bound" pvc_bound verify-v16-trash
	V16_TRASH_VOL=$(kc get pvc verify-v16-trash -o jsonpath='{.spec.volumeName}')
	run_pod verify-v16-trash-pod "$NODE_A" verify-v16-trash
	if wait_for 180 "V16d trash pod on $NODE_A" pod_running_on verify-v16-trash-pod "$NODE_A"; then
		kc exec verify-v16-trash-pod -- sh -c 'echo trash-marker-v04 > /data/marker.txt && sync'
		kc delete pod verify-v16-trash-pod --wait=true --ignore-not-found >/dev/null 2>&1 || true
		wait_for 120 "V16d volume unpublished on $NODE_A" volume_unpublished "$NODE_A" "$V16_TRASH_VOL" || true
		kc delete pvc verify-v16-trash --wait=true --ignore-not-found >/dev/null 2>&1 || true
		# If cluster-level voltrash intercepted the PVC deletion by flipping
		# reclaimPolicy to Retain, clear the TrashedVolume and restore Delete
		# policy so Kubernetes actually invokes CSI DeleteVolume.
		if kubectl get crd trashedvolumes.voltrash.scclabs.dev >/dev/null 2>&1; then
			sleep 3
			kc get trashedvolume -o json 2>/dev/null | python3 -c '
import json, sys
for tv in json.load(sys.stdin).get("items") or []:
    if (tv.get("spec") or {}).get("claimName") == "verify-v16-trash":
        print(tv["metadata"]["name"])
' | xargs -r kubectl -n "$NS" delete trashedvolume --ignore-not-found >/dev/null 2>&1 || true
			kubectl patch pv "$V16_TRASH_VOL" -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}' --type=merge >/dev/null 2>&1 || true
		fi
		wait_for 120 "V16d PV deleted into .trash" bash -c "! kubectl get pv $V16_TRASH_VOL >/dev/null 2>&1" || true
		TRASH_ENTRY=$(on_node "$NODE_A" ls "$POOL_DIR/.trash" 2>/dev/null | grep -- "-${V16_TRASH_VOL}-" | head -1 || true)
		if [[ -n $TRASH_ENTRY ]] &&
			on_node "$NODE_A" test -f "$POOL_DIR/.trash/$TRASH_ENTRY/disk.img" &&
			! on_node "$NODE_A" test -e "$POOL_DIR/.trash/$TRASH_ENTRY/disk.img.lease"; then
			pass "V16d DeleteVolume moved $V16_TRASH_VOL to .trash/$TRASH_ENTRY with zombie lease stripped"
			CTRL_POD=$(kc get pod -l app.kubernetes.io/component=controller -o jsonpath='{.items[0].metadata.name}')
			if kc exec -c driver "$CTRL_POD" -- /loop-csi inspect --json --pool "$POOL_NAME=$POOL_DIR" | python3 -c '
import json, sys
reports = json.loads(sys.stdin.read())
pool, entry, vol = sys.argv[1], sys.argv[2], sys.argv[3]
p = {r["pool"]: r for r in reports}.get(pool)
assert p and any(t.get("entryName") == entry and t.get("volumeName") == vol for t in (p.get("trash") or [])), p
' "$POOL_NAME" "$TRASH_ENTRY" "$V16_TRASH_VOL"; then
				pass "V16d loop-csi inspect --json reported trash entry $TRASH_ENTRY"
			else
				fail "V16d loop-csi inspect --json missed trash entry $TRASH_ENTRY"
			fi
			if kc exec -c driver "$CTRL_POD" -- /loop-csi inspect --restore-trash "$POOL_NAME/$TRASH_ENTRY" --pool "$POOL_NAME=$POOL_DIR" >/dev/null 2>&1 &&
				on_node "$NODE_A" test -f "$(vol_dir "$V16_TRASH_VOL")/disk.img" &&
				! on_node "$NODE_A" test -e "$(vol_dir "$V16_TRASH_VOL")/disk.img.lease" &&
				! on_node "$NODE_A" test -e "$POOL_DIR/.trash/$TRASH_ENTRY" &&
				[[ $(kc exec -c driver "$CTRL_POD" -- debugfs -R "cat /marker.txt" "$(vol_dir "$V16_TRASH_VOL")/disk.img" 2>/dev/null || true) == trash-marker-v04 ]]; then
				pass "V16d loop-csi inspect --restore-trash restored $V16_TRASH_VOL with data intact and no stale lease"
				on_node "$NODE_A" rm -rf "$(vol_dir "$V16_TRASH_VOL")" >/dev/null 2>&1 || true
			else
				fail "V16d loop-csi inspect --restore-trash failed for $TRASH_ENTRY"
			fi
		else
			fail "V16d expected .trash entry for $V16_TRASH_VOL without disk.img.lease (found='$TRASH_ENTRY')"
		fi
	else
		fail "V16d trash pod did not start"
		kc delete pvc verify-v16-trash --wait=false --ignore-not-found >/dev/null 2>&1 || true
	fi

	# V16e: Observability hardening (PrometheusRule + pre-initialized fsck/abnormal metrics)
	if kubectl get crd prometheusrules.monitoring.coreos.com >/dev/null 2>&1; then
		PR_YAML=$(kc get prometheusrule loop-verify-loop-csi -o yaml 2>/dev/null || true)
		if grep -q 'LoopCSINodeSelfFenced' <<<"$PR_YAML" &&
			grep -q 'LoopCSINodeFSShutdown' <<<"$PR_YAML" &&
			grep -q 'loop_csi_pool_usable == 1' <<<"$PR_YAML"; then
			pass "V16e PrometheusRule rendered with self-fence, fs-shutdown, and usable-gated pool alerts"
		else
			fail "V16e PrometheusRule missing expected v0.4.0 alert expressions"
		fi
	fi
	NODE_A_POD=$(kc get pod -l app.kubernetes.io/component=node --field-selector "spec.nodeName=$NODE_A" -o jsonpath='{.items[0].metadata.name}')
	V16_NODE_METRICS=$(scrape_metrics_path "pods/$NODE_A_POD" "pod/$NODE_A_POD" "$NODE_METRICS_PORT_EFF")
	if grep -q '^loop_csi_fsck_runs_total{result="failed"}' <<<"$V16_NODE_METRICS" &&
		grep -q '^loop_csi_fsck_runs_total{result="repaired"}' <<<"$V16_NODE_METRICS"; then
		pass "V16e node /metrics pre-initializes loop_csi_fsck_runs_total labels on startup"
	else
		fail "V16e node /metrics missing pre-initialized loop_csi_fsck_runs_total labels"
	fi

	# V16f: Unsafe ext4 mount options (barrier=0) rejected
	cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-bad-barrier}
provisioner: $DRIVER
mountOptions: [barrier=0]
parameters: {pool: $POOL_NAME, directIO: "$DIRECT_IO"}
EOF
	pvc verify-v16-bad-barrier "$SC_NAME-bad-barrier" 1Gi
	sleep 15
	barrier_ev=$(kc get events --field-selector involvedObject.name=verify-v16-bad-barrier -o jsonpath='{range .items[*]}{.message}{"\n"}{end}')
	if ! pvc_bound verify-v16-bad-barrier && grep -Eqi 'not allowed|mount flag|InvalidArgument' <<<"$barrier_ev"; then
		pass "V16f unsafe ext4 mount option barrier=0 rejected"
	else
		fail "V16f unsafe ext4 mount option barrier=0 was not rejected: $(tail -1 <<<"$barrier_ev")"
	fi
	kc delete pvc verify-v16-bad-barrier --wait=false --ignore-not-found >/dev/null 2>&1 || true
fi

restarts_after=$(kc get pod -l app.kubernetes.io/name=loop-csi -o jsonpath='{range .items[*]}{range .status.containerStatuses[*]}{.restartCount}{" "}{end}{end}')
if [[ -n $restarts_after && -z $(tr ' ' '\n' <<<"$restarts_after" | grep -v '^0$' | grep -v '^$') ]]; then
	pass "post-suite zero driver container restarts across full verification suite"
else
	fail "post-suite driver containers restarted: $restarts_after"
fi

section "summary"
echo "passed: $PASS  failed: $FAIL"
[[ $FAIL == 0 ]]
