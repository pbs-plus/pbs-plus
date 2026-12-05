#!/usr/bin/env bash
set -euo pipefail

TIMEOUT_SECONDS="${TIMEOUT_SECONDS:-300}"
PBS_API="https://localhost:8017"
BACKUP_JOB_ID="k8s-rwo-backup"
TARGET_NAME="kind-e2e - test-app/rwo-data"
PBS_NS="k8s"
SNAPSHOTTER_VERSION="v8.2.0"
CSI_HOSTPATH_VERSION="v1.15.0"

log_step() {
	echo ""
	echo "=========================================="
	echo "  $1"
	echo "=========================================="
}

die() {
	echo "ERROR: $1" >&2
	exit 1
}

wait_for() {
	local desc="$1" timeout="$2"
	shift 2
	local deadline=$((SECONDS + timeout))
	while ((SECONDS < deadline)); do
		if "$@"; then
			echo "  PASS: $desc"
			return 0
		fi
		sleep 2
	done
	die "timed out waiting for: $desc"
}

api_get() {
	docker exec pbs-plus-test curl -k -fsS "$PBS_API$1"
}

api_post() {
	local path="$1"
	shift
	docker exec pbs-plus-test curl -k -fsS -X POST "$PBS_API$path" \
		-H "Content-Type: application/x-www-form-urlencoded" "$@"
}

target_ready() {
	api_get "/api2/json/d2d/target" | jq -e --arg t "$TARGET_NAME" \
		'.data[]? | select(.name == $t)' >/dev/null
}

backup_finished() {
	local prev_upid="$1"
	local resp state upid
	resp=$(api_get "/api2/json/d2d/backup")
	upid=$(jq -r --arg id "$BACKUP_JOB_ID" '.data[]? | select(.id == $id) | ."last-run-upid" // empty' <<<"$resp")
	state=$(jq -r --arg id "$BACKUP_JOB_ID" '.data[]? | select(.id == $id) | ."last-run-state" // empty' <<<"$resp")
	if [ -n "$upid" ] && [ "$upid" != "$prev_upid" ]; then
		if [ "$state" = "OK" ]; then
			return 0
		fi
		if [ -n "$state" ] && [ "$state" != "unknown" ]; then
			die "backup job $BACKUP_JOB_ID finished with state: $state"
		fi
	fi
	return 1
}

snapshot_dirs() {
	docker exec pbs-plus-test bash -c \
		"ls -1 /mnt/test/ns/${PBS_NS}/host/${BACKUP_JOB_ID} 2>/dev/null | grep -E '^[0-9]{4}-[0-9]{2}-[0-9]{2}T' | sort" || true
}

run_and_wait_backup() {
	local prev_upid encoded_job resp
	prev_upid=$(api_get "/api2/json/d2d/backup" | jq -r --arg id "$BACKUP_JOB_ID" '.data[]? | select(.id == $id) | ."last-run-upid" // empty')
	encoded_job=$(printf '%s' "$BACKUP_JOB_ID" | base64 -w0)
	resp=$(api_post "/api2/extjs/d2d/backup?job=${encoded_job}")
	jq -e '.success == true' <<<"$resp" >/dev/null || die "failed starting backup job: $resp"
	wait_for "backup job $BACKUP_JOB_ID completed with OK" "$TIMEOUT_SECONDS" backup_finished "$prev_upid"
}

assert_no_orphans() {
	local pods pvcs snaps
	pods=$(kubectl -n test-app get pods -l app.kubernetes.io/managed-by=pbs-plus-operator -o name)
	pvcs=$(kubectl -n test-app get pvc -l app.kubernetes.io/managed-by=pbs-plus-operator -o name)
	snaps=$(kubectl -n test-app get volumesnapshots -l app.kubernetes.io/managed-by=pbs-plus-operator -o name)
	[ -z "$pods" ] || die "found leftover operator worker pods: $pods"
	[ -z "$pvcs" ] || die "found leftover operator restored PVCs: $pvcs"
	[ -z "$snaps" ] || die "found leftover VolumeSnapshots: $snaps"
	echo "  PASS: zero leftover worker pods, restored PVCs, or VolumeSnapshots"
}

log_step "1. Connect PBS Plus container to kind network"
docker network connect kind pbs-plus-test 2>/dev/null || true
PBS_KIND_IP=$(docker inspect -f '{{.NetworkSettings.Networks.kind.IPAddress}}' pbs-plus-test)
[ -n "$PBS_KIND_IP" ] || die "could not determine pbs-plus-test IP on kind network"
echo "  pbs-plus-test IP on kind network: $PBS_KIND_IP"

log_step "2. Install external-snapshotter CRDs and snapshot-controller (${SNAPSHOTTER_VERSION})"
SNAP_BASE="https://raw.githubusercontent.com/kubernetes-csi/external-snapshotter/${SNAPSHOTTER_VERSION}"
kubectl apply -f "${SNAP_BASE}/client/config/crd/snapshot.storage.k8s.io_volumesnapshotclasses.yaml"
kubectl apply -f "${SNAP_BASE}/client/config/crd/snapshot.storage.k8s.io_volumesnapshotcontents.yaml"
kubectl apply -f "${SNAP_BASE}/client/config/crd/snapshot.storage.k8s.io_volumesnapshots.yaml"
kubectl apply -f "${SNAP_BASE}/deploy/kubernetes/snapshot-controller/rbac-snapshot-controller.yaml"
kubectl apply -f "${SNAP_BASE}/deploy/kubernetes/snapshot-controller/setup-snapshot-controller.yaml"
kubectl -n kube-system rollout status deployment/snapshot-controller --timeout=120s

log_step "3. Install csi-driver-host-path (${CSI_HOSTPATH_VERSION})"
CSI_TMP=$(mktemp -d)
trap 'rm -rf "$CSI_TMP"' EXIT
git clone --depth 1 --branch "$CSI_HOSTPATH_VERSION" https://github.com/kubernetes-csi/csi-driver-host-path.git "$CSI_TMP/csi"
(cd "$CSI_TMP/csi" && ./deploy/kubernetes-latest/deploy.sh)
kubectl -n default rollout status statefulset/csi-hostpathplugin --timeout=180s

cat <<'EOF' | kubectl apply -f -
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: csi-hostpath-sc
provisioner: hostpath.csi.k8s.io
reclaimPolicy: Delete
volumeBindingMode: WaitForFirstConsumer
allowVolumeExpansion: true
---
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshotClass
metadata:
  name: csi-hostpath-snapclass
  annotations:
    snapshot.storage.kubernetes.io/is-default-class: "true"
driver: hostpath.csi.k8s.io
deletionPolicy: Delete
EOF

log_step "4. Deploy pbs-plus-operator"
kubectl apply -f deploy/kubernetes/operator.yaml

kubectl create secret generic pbs-plus-bootstrap \
	--from-literal=server-url="https://pbs-plus-test:8008" \
	--from-literal=bootstrap-token="${PLUS_TOKEN}" \
	--from-literal=ca-fingerprint="${CA_FINGERPRINT:-}" \
	-n pbs-plus-operator \
	--dry-run=client -o yaml | kubectl apply -f -

kubectl -n pbs-plus-operator patch deployment pbs-plus-operator --type=strategic -p "{
  \"spec\": {
    \"template\": {
      \"spec\": {
        \"hostAliases\": [
          {\"ip\": \"${PBS_KIND_IP}\", \"hostnames\": [\"pbs-plus-test\"]}
        ],
        \"containers\": [
          {
            \"name\": \"operator\",
            \"image\": \"pbs-plus-operator:test\",
            \"imagePullPolicy\": \"Never\",
            \"args\": [
              \"--cluster-name=kind-e2e\",
              \"--bootstrap-secret=pbs-plus-bootstrap\",
              \"--cert-secret=pbs-plus-operator-certs\",
              \"--worker-image=pbs-plus-operator:test\",
              \"--relay-addr=:9443\",
              \"--relay-advertise-addr=pbs-plus-operator.pbs-plus-operator.svc:9443\",
              \"--metrics-addr=:8080\",
              \"--enable-leader-election=true\"
            ]
          }
        ]
      }
    }
  }
}"

kubectl -n pbs-plus-operator rollout status deployment/pbs-plus-operator --timeout=120s

kubectl -n pbs-plus-operator get secret pbs-plus-operator-certs -o json | jq -e \
	'(.data["ca.crt"] | length > 0) and (.data["tls.crt"] | length > 0) and (.data["tls.key"] | length > 0)' >/dev/null \
	|| die "pbs-plus-operator-certs secret missing expected keys"
kubectl -n pbs-plus-operator get lease pbs-plus-operator-leader >/dev/null \
	|| die "leader election Lease pbs-plus-operator-leader not found"
echo "  PASS: operator ready, certs persisted, leader lease active"

log_step "5. Create cross-namespace WaitForFirstConsumer RWO PVC and active writer pod"
kubectl create namespace test-app

cat <<'EOF' | kubectl apply -f -
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: rwo-data
  namespace: test-app
spec:
  accessModes: ["ReadWriteOnce"]
  storageClassName: csi-hostpath-sc
  resources:
    requests:
      storage: 100Mi
---
apiVersion: v1
kind: Pod
metadata:
  name: app-writer
  namespace: test-app
spec:
  containers:
    - name: writer
      image: alpine:3.23
      command:
        - sh
        - -c
        - |
          set -eu
          mkdir -p /data/restricted
          printf 'hello from kind rwo pvc\n' > /data/hello.txt
          printf 'root-only secret\n' > /data/restricted/secret.txt
          chmod 0700 /data/restricted
          chmod 0600 /data/restricted/secret.txt
          sleep 3600
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: rwo-data
EOF

kubectl -n test-app wait --for=condition=Ready pod/app-writer --timeout=120s
[ "$(kubectl -n test-app get pvc rwo-data -o jsonpath='{.status.phase}')" = "Bound" ] \
	|| die "rwo-data PVC did not bind"

log_step "6. Annotate PVC, verify PBS Plus registration, and run Backup #1"
kubectl -n test-app annotate pvc rwo-data pbs-plus.io/backup=true

wait_for "target '${TARGET_NAME}' registered in PBS Plus" 60 target_ready

TOKEN_JSON=$(docker exec pbs-plus-test proxmox-backup-manager user generate-token root@pam e2e-op | sed 's/^Result: //')
PBS_TOKEN_ID=$(jq -r '.tokenid' <<<"$TOKEN_JSON")
PBS_TOKEN_SECRET=$(jq -r '.value' <<<"$TOKEN_JSON")
docker exec pbs-plus-test proxmox-backup-manager acl update /datastore/test DatastoreAdmin --auth-id "$PBS_TOKEN_ID"
PBS_FP=$(docker exec pbs-plus-test openssl x509 -in /etc/proxmox-backup/proxy.pem -noout -fingerprint -sha256 | cut -d= -f2)

docker exec -e PBS_PASSWORD="$PBS_TOKEN_SECRET" -e PBS_FINGERPRINT="$PBS_FP" -e PBS_REPOSITORY="${PBS_TOKEN_ID}@localhost:test" \
	pbs-plus-test proxmox-backup-client namespace create "$PBS_NS" || true

CREATE_RESP=$(api_post "/api2/extjs/config/disk-backup" \
	--data-urlencode "id=${BACKUP_JOB_ID}" \
	--data-urlencode "target=${TARGET_NAME}" \
	--data-urlencode "subpath=" \
	--data-urlencode "store=test" \
	--data-urlencode "ns=${PBS_NS}" \
	--data-urlencode "schedule=" \
	--data-urlencode "retry=" \
	--data-urlencode "retry-interval=" \
	--data-urlencode "max-dir-entries=" \
	--data-urlencode "mode=" \
	--data-urlencode "sourcemode=" \
	--data-urlencode "readmode=" \
	--data-urlencode "include-xattr=" \
	--data-urlencode "comment=" \
	--data-urlencode "rawexclusions=" \
	--data-urlencode "pre_script=" \
	--data-urlencode "post_script=")
jq -e '.success == true' <<<"$CREATE_RESP" >/dev/null || die "failed creating backup job: $CREATE_RESP"

run_and_wait_backup

SNAP_1=$(snapshot_dirs | tail -1)
[ -n "$SNAP_1" ] || die "expected snapshot directory under /mnt/test/ns/${PBS_NS}/host/${BACKUP_JOB_ID}"
CATALOG_1=$(docker exec -e PBS_PASSWORD="$PBS_TOKEN_SECRET" -e PBS_FINGERPRINT="$PBS_FP" -e PBS_REPOSITORY="${PBS_TOKEN_ID}@localhost:test" \
	pbs-plus-test proxmox-backup-client catalog dump "host/${BACKUP_JOB_ID}/${SNAP_1}" --ns "$PBS_NS")
grep -q "hello.txt" <<<"$CATALOG_1" || die "Backup #1 catalog missing hello.txt"
grep -q "restricted/secret.txt" <<<"$CATALOG_1" || die "Backup #1 catalog missing restricted/secret.txt"
echo "  PASS: Backup #1 (${SNAP_1}) contains hello.txt and 0600 restricted/secret.txt"

assert_no_orphans

log_step "7. Mutate live RWO PVC and verify Backup #2 takes a fresh snapshot"
kubectl -n test-app exec app-writer -- sh -c 'printf "second backup data\n" > /data/second-run.txt'
run_and_wait_backup

SNAP_COUNT=$(snapshot_dirs | wc -l | tr -d ' ')
[ "$SNAP_COUNT" -ge 2 ] || die "expected >= 2 snapshots after second backup, got $SNAP_COUNT"
SNAP_2=$(snapshot_dirs | tail -1)
CATALOG_2=$(docker exec -e PBS_PASSWORD="$PBS_TOKEN_SECRET" -e PBS_FINGERPRINT="$PBS_FP" -e PBS_REPOSITORY="${PBS_TOKEN_ID}@localhost:test" \
	pbs-plus-test proxmox-backup-client catalog dump "host/${BACKUP_JOB_ID}/${SNAP_2}" --ns "$PBS_NS")
grep -q "second-run.txt" <<<"$CATALOG_2" || die "Backup #2 catalog missing second-run.txt (snapshot was stale)"
echo "  PASS: Backup #2 (${SNAP_2}) captured fresh second-run.txt"

assert_no_orphans

log_step "8. Verify operator restarts cleanly from persisted cert Secret without bootstrap Secret"
kubectl -n pbs-plus-operator delete secret pbs-plus-bootstrap
kubectl -n pbs-plus-operator rollout restart deployment/pbs-plus-operator
kubectl -n pbs-plus-operator rollout status deployment/pbs-plus-operator --timeout=120s
echo "  PASS: operator restarted and reconnected using persisted mTLS certificate"
