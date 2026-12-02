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
#   IMAGE=ghcr.io/scclabs/loop-csi:v0.1.0 \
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
DRIVER=loop.csi.scclabs.dev
# LOCAL_DIR is a pool on the node's local disk: the driver must refuse it.
LOCAL_DIR=/var/lib/loop-csi-verify-local
SHELL_IMAGE=${SHELL_IMAGE:-ubuntu:22.04}
LABEL_KEY=loop.csi.scclabs.dev/verify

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

lease_heartbeat() { # lease_heartbeat <node> <volume-dir> -> "node heartbeat"
	on_node "$1" cat "$2/disk.img.lease" 2>/dev/null |
		python3 -c 'import json,sys; l=json.load(sys.stdin); print(l["node"], l["heartbeat"])' 2>/dev/null || true
}

pod_sha() { # pod_sha <pod> <dir> -> stable digest of the tree's names and contents
	kc exec "$1" -- bash -c "cd $2 && find . -type f | sort | xargs -r sha256sum | sha256sum" | cut -d' ' -f1
}

cleanup() {
	if [[ $KEEP == 1 ]]; then
		echo
		echo "KEEP=1: leaving namespace $NS, StorageClass $SC_NAME and pool $POOL_DIR in place"
		return
	fi
	section "cleanup"
	kc delete pod -l 'app.kubernetes.io/component!=verify-shell' --force --grace-period=0 --ignore-not-found --wait=false >/dev/null 2>&1 || true
	kc delete volumesnapshot --all --ignore-not-found --wait=false >/dev/null 2>&1 || true
	kc delete pvc --all --ignore-not-found --wait=false >/dev/null 2>&1 || true
	# The driver has to outlive the snapshots and volumes: their finalizers are
	# only released once DeleteSnapshot and DeleteVolume have run.
	wait_for 120 "snapshots and PVCs to be deleted" bash -c "
		[[ -z \$(kubectl -n $NS get volumesnapshot,pvc -o name 2>/dev/null) ]]" ||
		note "snapshots or PVCs still present; deleting the driver anyway"
	# DeleteVolume is refused while a volume is still published, so this also
	# waits for kubelet to unpublish volumes of force-deleted pods.
	wait_for 300 "PVs to be deleted" bash -c "
		[[ -z \$(kubectl get pv -o jsonpath='{range .items[*]}{.spec.storageClassName}{\"\\n\"}{end}' | grep -x -e $SC_NAME -e $SC_NAME-raw) ]]" ||
		note "PVs still present; deleting the driver anyway"
	kc delete daemonset,deployment -l app.kubernetes.io/name=loop-csi --ignore-not-found --wait=false >/dev/null 2>&1 || true
	kubectl delete csidriver "$DRIVER" --ignore-not-found >/dev/null 2>&1 || true
	kubectl delete storageclass "$SC_NAME" "$SC_NAME-raw" "$SC_NAME-local" "$SC_NAME-bad" --ignore-not-found >/dev/null 2>&1 || true
	kubectl delete volumesnapshotclass "$SC_NAME-snap" "$SC_NAME-live" --ignore-not-found >/dev/null 2>&1 || true
	kubectl delete clusterrole,clusterrolebinding loop-verify-loop-csi-controller loop-verify-loop-csi-node --ignore-not-found >/dev/null 2>&1 || true
	# Leftover PVs keep their pool directory, so remove both.
	kubectl get pv -o json 2>/dev/null |
		python3 -c '
import json, sys
for pv in json.load(sys.stdin)["items"]:
    if pv.get("spec", {}).get("storageClassName") == sys.argv[1]:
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
cat >/tmp/loop-verify-values-$$.yaml <<EOF
driverName: $DRIVER
imagePullSecrets: [{name: $PULL_SECRET}]
image: {repository: ${IMAGE%:*}, tag: ${IMAGE##*:}, pullPolicy: IfNotPresent}
pools:
  - name: $POOL_NAME
    path: $POOL_DIR
  - name: local
    path: $LOCAL_DIR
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
  - name: $SC_NAME-local
    pool: local
snapshotClass:
  create: true
  name: $SC_NAME-snap
  strategy: auto
  allowLiveCopy: false
controller:
  nodeSelector: {$LABEL_KEY: "true"}
node:
  nodeSelector: {$LABEL_KEY: "true"}
EOF
helm template loop-verify ./charts/loop-csi -n "$NS" -f /tmp/loop-verify-values-$$.yaml \
	>/tmp/loop-verify-rendered-$$.yaml
kc apply -f /tmp/loop-verify-rendered-$$.yaml >/dev/null
rm -f /tmp/loop-verify-values-$$.yaml /tmp/loop-verify-rendered-$$.yaml
# A class for copies of mounted volumes (the test cannot freeze the
# filesystem, but it syncs and stops writing first), and a StorageClass with a
# typo the controller must reject.
cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshotClass
metadata: {name: $SC_NAME-live}
driver: $DRIVER
deletionPolicy: Delete
parameters: {snapshotStrategy: auto, allowLiveCopy: "true"}
---
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: $SC_NAME-bad}
provisioner: $DRIVER
parameters: {pool: $POOL_NAME, directIo: required}
EOF
wait_for 600 "controller" bash -c "
  [[ \$(kubectl -n $NS get pod -l app.kubernetes.io/component=controller -o jsonpath='{.items[0].status.containerStatuses[*].ready}' | tr ' ' '\n' | grep -c true) == 5 ]]"
wait_for 600 "node plugin on both nodes" bash -c "
  [[ \$(kubectl -n $NS get pod -l app.kubernetes.io/component=node --field-selector spec.nodeName=$NODE_A -o jsonpath='{.items[0].status.containerStatuses[*].ready}' | tr ' ' '\n' | grep -c true) == 3 &&
     \$(kubectl -n $NS get pod -l app.kubernetes.io/component=node --field-selector spec.nodeName=$NODE_B -o jsonpath='{.items[0].status.containerStatuses[*].ready}' | tr ' ' '\n' | grep -c true) == 3 ]]"
pass "driver controller and node plugins are ready"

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
IMG="$POOL_DIR/$VOL/disk.img"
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

section "S2 heartbeat lease"
VOLDIR="$POOL_DIR/$VOL"
l1=$(lease_heartbeat "$NODE_B" "$VOLDIR")
sleep 12
l2=$(lease_heartbeat "$NODE_B" "$VOLDIR")
note "S2 lease seen from $NODE_B: '$l1' -> '$l2'"
if [[ ${l1%% *} == "$NODE_A" && -n $l2 && $l1 != "$l2" ]]; then
	pass "S2 $NODE_A holds the lease and renews it"
else
	fail "S2 lease is not held or not renewed by $NODE_A"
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
l3=$(lease_heartbeat "$NODE_B" "$VOLDIR")
sleep 12
l4=$(lease_heartbeat "$NODE_B" "$VOLDIR")
if [[ ${l4%% *} == "$NODE_A" && $l3 != "$l4" ]]; then
	pass "S5 restarted plugin resumed lease renewal"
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
RAWIMG="$POOL_DIR/$RAWVOL/disk.img"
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

section "summary"
echo "passed: $PASS  failed: $FAIL"
[[ $FAIL == 0 ]]
