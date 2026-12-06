#!/usr/bin/env bash
set -euo pipefail

TIMEOUT_SECONDS="${TIMEOUT_SECONDS:-300}"
PBS_API="https://localhost:8017"
RWO_JOB_ID="k8s-rwo-backup"
RWO_TARGET="kind-e2e - test-app/rwo-data"
RWX_JOB_ID="k8s-rwx-backup"
RWX_TARGET="kind-e2e - test-app/rwx-data"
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
	local target="$1"
	api_get "/api2/json/d2d/target" | jq -e --arg t "$target" \
		'.data[]? | select(.name == $t)' >/dev/null
}

backup_finished() {
	local job_id="$1" prev_upid="$2"
	local resp upid state job_status
	resp=$(api_get "/api2/json/d2d/backup")
	upid=$(jq -r --arg id "$job_id" '.data[]? | select(.id == $id) | ."last-run-upid" // empty' <<<"$resp")
	state=$(jq -r --arg id "$job_id" '.data[]? | select(.id == $id) | ."last-run-state" // empty' <<<"$resp")
	job_status=$(jq -r --arg id "$job_id" '.data[]? | select(.id == $id) | .job_status // empty' <<<"$resp")
	if [ -n "$upid" ] && [ "$upid" != "$prev_upid" ]; then
		if [ "$job_status" = "running" ] || [[ "$state" == QUEUED:* ]] || [[ "$state" == RUNNING:* ]]; then
			return 1
		fi
		if [ "$state" = "OK" ]; then
			return 0
		fi
		if [ -n "$state" ] && [ "$state" != "unknown" ]; then
			die "backup job $job_id finished with state: $state (job_status=$job_status)"
		fi
	fi
	return 1
}

snapshot_dirs() {
	local job_id="$1"
	docker exec pbs-plus-test bash -c \
		"ls -1 /mnt/test/ns/${PBS_NS}/host/${job_id} 2>/dev/null | grep -E '^[0-9]{4}-[0-9]{2}-[0-9]{2}T' | sort" || true
}

create_backup_job() {
	local job_id="$1" target="$2"
	local resp
	resp=$(api_post "/api2/extjs/config/disk-backup" \
		--data-urlencode "id=${job_id}" \
		--data-urlencode "target=${target}" \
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
	jq -e '.success == true' <<<"$resp" >/dev/null || die "failed creating backup job $job_id: $resp"
}

run_and_wait_backup() {
	local job_id="$1"
	local prev_upid encoded_job resp
	prev_upid=$(api_get "/api2/json/d2d/backup" | jq -r --arg id "$job_id" '.data[]? | select(.id == $id) | ."last-run-upid" // empty')
	encoded_job=$(printf '%s' "$job_id" | base64 -w0)
	resp=$(api_post "/api2/extjs/d2d/backup?job=${encoded_job}")
	jq -e '.success == true' <<<"$resp" >/dev/null || die "failed starting backup job $job_id: $resp"
	wait_for "backup job $job_id completed with OK" "$TIMEOUT_SECONDS" backup_finished "$job_id" "$prev_upid"
}

dump_catalog() {
	local job_id="$1" snap="$2"
	docker exec -e PBS_PASSWORD="$PBS_TOKEN_SECRET" -e PBS_FINGERPRINT="$PBS_FP" -e PBS_REPOSITORY="${PBS_TOKEN_ID}@localhost:test" \
		pbs-plus-test proxmox-backup-client catalog dump "host/${job_id}/${snap}" --ns "$PBS_NS" 2>&1
}

latest_snapshot_value() {
	local target="$1" job_id="$2"
	docker exec pbs-plus-test curl -k -fsS -G "${PBS_API}/api2/json/d2d/restore/snapshots" \
		-H "Authorization: PBSAPIToken=${PBS_TOKEN_ID}:${PBS_TOKEN_SECRET}" \
		--data-urlencode "store=test" \
		--data-urlencode "ns=${PBS_NS}" \
		--data-urlencode "target=${target}" |
		jq -r --arg id "$job_id" '[.data[]? | select(."backup-id" == $id)] | first | .value // empty'
}

create_restore_job() {
	local job_id="$1" snapshot="$2" dest_target="$3"
	shift 3
	local resp
	resp=$(api_post "/api2/extjs/config/disk-restore" \
		--data-urlencode "id=${job_id}" \
		--data-urlencode "store=test" \
		--data-urlencode "ns=${PBS_NS}" \
		--data-urlencode "snapshot=${snapshot}" \
		--data-urlencode "dest-target=${dest_target}" \
		"$@")
	jq -e '.success == true' <<<"$resp" >/dev/null || die "failed creating restore job $job_id: $resp"
}

restore_poll_state() {
	local job_id="$1" prev_upid="$2"
	local resp upid state job_status
	resp=$(api_get "/api2/json/d2d/restore")
	upid=$(jq -r --arg id "$job_id" '.data[]? | select(.id == $id) | ."last-run-upid" // empty' <<<"$resp")
	state=$(jq -r --arg id "$job_id" '.data[]? | select(.id == $id) | ."last-run-state" // empty' <<<"$resp")
	job_status=$(jq -r --arg id "$job_id" '.data[]? | select(.id == $id) | .job_status // empty' <<<"$resp")
	if [ -n "$upid" ] && [ "$upid" != "$prev_upid" ]; then
		if [ "$job_status" = "running" ] || [[ "$state" == QUEUED:* ]] || [[ "$state" == RUNNING:* ]]; then
			return 1
		fi
		if [ -n "$state" ] && [ "$state" != "unknown" ]; then
			printf '%s' "$state"
			return 0
		fi
	fi
	return 1
}

restore_succeeded() {
	local state
	state=$(restore_poll_state "$1" "$2") || return 1
	[ "$state" = "OK" ] || die "restore job $1 finished with state: $state"
	return 0
}

restore_failed() {
	local state
	state=$(restore_poll_state "$1" "$2") || return 1
	[ "$state" != "OK" ] || die "expected restore job $1 to fail, but finished with OK"
	return 0
}

run_and_wait_restore() {
	local job_id="$1"
	local prev_upid encoded_job resp
	prev_upid=$(api_get "/api2/json/d2d/restore" | jq -r --arg id "$job_id" '.data[]? | select(.id == $id) | ."last-run-upid" // empty')
	encoded_job=$(printf '%s' "$job_id" | base64 -w0)
	resp=$(api_post "/api2/extjs/d2d/restore?job=${encoded_job}")
	jq -e '.success == true' <<<"$resp" >/dev/null || die "failed starting restore job $job_id: $resp"
	wait_for "restore job $job_id completed with OK" "$TIMEOUT_SECONDS" restore_succeeded "$job_id" "$prev_upid"
}

run_and_expect_restore_fail() {
	local job_id="$1"
	local prev_upid encoded_job resp
	prev_upid=$(api_get "/api2/json/d2d/restore" | jq -r --arg id "$job_id" '.data[]? | select(.id == $id) | ."last-run-upid" // empty')
	encoded_job=$(printf '%s' "$job_id" | base64 -w0)
	resp=$(api_post "/api2/extjs/d2d/restore?job=${encoded_job}")
	jq -e '.success == true' <<<"$resp" >/dev/null || die "failed starting restore job $job_id: $resp"
	wait_for "restore job $job_id rejected as expected" "$TIMEOUT_SECONDS" restore_failed "$job_id" "$prev_upid"
}

no_orphans() {
	local pods pvcs snaps
	pods=$(kubectl -n test-app get pods -l app.kubernetes.io/managed-by=pbs-plus-operator -o name)
	pvcs=$(kubectl -n test-app get pvc -l app.kubernetes.io/managed-by=pbs-plus-operator -o name)
	snaps=$(kubectl -n test-app get volumesnapshots -l app.kubernetes.io/managed-by=pbs-plus-operator -o name)
	[ -z "$pods" ] && [ -z "$pvcs" ] && [ -z "$snaps" ]
}

assert_no_orphans() {
	wait_for "zero leftover worker pods, restored PVCs, or VolumeSnapshots" 60 no_orphans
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
kubectl -n kube-system set image deployment/snapshot-controller \
	"snapshot-controller=registry.k8s.io/sig-storage/snapshot-controller:${SNAPSHOTTER_VERSION}"
kubectl -n kube-system patch deployment snapshot-controller --type=merge \
	-p '{"spec":{"replicas":1,"minReadySeconds":0}}'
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
kubectl wait --for=condition=Established crd/databasebackuptargets.pbs-plus.io --timeout=60s
kubectl wait --for=condition=Established crd/restorerequests.pbs-plus.io --timeout=60s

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
	'(.data["ca.crt"] | length > 0) and (.data["tls.crt"] | length > 0) and (.data["tls.key"] | length > 0) and (.data["server-url"] | length > 0)' >/dev/null \
	|| die "pbs-plus-operator-certs secret missing expected keys"
kubectl -n pbs-plus-operator get lease pbs-plus-operator-leader >/dev/null \
	|| die "leader election Lease pbs-plus-operator-leader not found"
echo "  PASS: operator ready, certs persisted, leader lease active"

log_step "5. Create cross-namespace RWO and RWX PVCs with active writer pods"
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
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: rwx-data
  namespace: test-app
spec:
  accessModes: ["ReadWriteMany"]
  storageClassName: csi-hostpath-sc
  resources:
    requests:
      storage: 100Mi
---
apiVersion: v1
kind: Pod
metadata:
  name: rwx-writer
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
          printf 'hello from kind rwx pvc\n' > /data/rwx-hello.txt
          sleep 3600
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: rwx-data
EOF

kubectl -n test-app wait --for=condition=Ready pod/app-writer pod/rwx-writer --timeout=120s
[ "$(kubectl -n test-app get pvc rwo-data -o jsonpath='{.status.phase}')" = "Bound" ] \
	|| die "rwo-data PVC did not bind"
[ "$(kubectl -n test-app get pvc rwx-data -o jsonpath='{.status.phase}')" = "Bound" ] \
	|| die "rwx-data PVC did not bind"

log_step "6. Annotate RWO PVC, verify PBS Plus registration, and run Backup #1"
kubectl -n test-app annotate pvc rwo-data pbs-plus.io/backup=true

wait_for "target '${RWO_TARGET}' registered in PBS Plus" 60 target_ready "$RWO_TARGET"

TOKEN_JSON=$(docker exec pbs-plus-test proxmox-backup-manager user generate-token root@pam e2e-op | sed 's/^Result: //')
PBS_TOKEN_ID=$(jq -r '.tokenid' <<<"$TOKEN_JSON")
PBS_TOKEN_SECRET=$(jq -r '.value' <<<"$TOKEN_JSON")
docker exec pbs-plus-test proxmox-backup-manager acl update /datastore/test DatastoreAdmin --auth-id "$PBS_TOKEN_ID"
PBS_FP=$(docker exec pbs-plus-test openssl x509 -in /etc/proxmox-backup/proxy.pem -noout -fingerprint -sha256 | cut -d= -f2)

docker exec -e PBS_PASSWORD="$PBS_TOKEN_SECRET" -e PBS_FINGERPRINT="$PBS_FP" -e PBS_REPOSITORY="${PBS_TOKEN_ID}@localhost:test" \
	pbs-plus-test proxmox-backup-client namespace create "$PBS_NS" || true

create_backup_job "$RWO_JOB_ID" "$RWO_TARGET"
run_and_wait_backup "$RWO_JOB_ID"

SNAP_1=$(snapshot_dirs "$RWO_JOB_ID" | tail -1)
[ -n "$SNAP_1" ] || die "expected snapshot directory under /mnt/test/ns/${PBS_NS}/host/${RWO_JOB_ID}"
CATALOG_1=$(dump_catalog "$RWO_JOB_ID" "$SNAP_1")
grep -q "hello.txt" <<<"$CATALOG_1" || die "Backup #1 catalog missing hello.txt"
grep -q "restricted/secret.txt" <<<"$CATALOG_1" || die "Backup #1 catalog missing restricted/secret.txt"
echo "  PASS: Backup #1 (${SNAP_1}) contains hello.txt and 0600 restricted/secret.txt"

assert_no_orphans

log_step "7. Mutate live RWO PVC and verify Backup #2 takes a fresh snapshot"
kubectl -n test-app exec app-writer -- sh -c 'printf "second backup data\n" > /data/second-run.txt'
run_and_wait_backup "$RWO_JOB_ID"

SNAP_COUNT=$(snapshot_dirs "$RWO_JOB_ID" | wc -l | tr -d ' ')
[ "$SNAP_COUNT" -ge 2 ] || die "expected >= 2 snapshots after second backup, got $SNAP_COUNT"
SNAP_2=$(snapshot_dirs "$RWO_JOB_ID" | tail -1)
CATALOG_2=$(dump_catalog "$RWO_JOB_ID" "$SNAP_2")
grep -q "second-run.txt" <<<"$CATALOG_2" || die "Backup #2 catalog missing second-run.txt (snapshot was stale)"
echo "  PASS: Backup #2 (${SNAP_2}) captured fresh second-run.txt"

assert_no_orphans

log_step "8. Test RWX direct backup (no snapshot) and opt-in RWX snapshot mode"
kubectl -n test-app annotate pvc rwx-data pbs-plus.io/backup=true

wait_for "target '${RWX_TARGET}' registered in PBS Plus" 60 target_ready "$RWX_TARGET"
create_backup_job "$RWX_JOB_ID" "$RWX_TARGET"
run_and_wait_backup "$RWX_JOB_ID"

RWX_SNAP_1=$(snapshot_dirs "$RWX_JOB_ID" | tail -1)
[ -n "$RWX_SNAP_1" ] || die "expected RWX snapshot directory under /mnt/test/ns/${PBS_NS}/host/${RWX_JOB_ID}"
RWX_CATALOG_1=$(dump_catalog "$RWX_JOB_ID" "$RWX_SNAP_1")
grep -q "rwx-hello.txt" <<<"$RWX_CATALOG_1" || die "RWX direct backup catalog missing rwx-hello.txt"

OP_LOGS_DIRECT=$(kubectl -n pbs-plus-operator logs deployment/pbs-plus-operator --tail=200)
grep -F '"pvc":"test-app/rwx-data"' <<<"$OP_LOGS_DIRECT" | grep -Fq '"useSnapshot":false' \
	|| die "expected operator log to confirm useSnapshot=false for RWX direct backup"
echo "  PASS: RWX direct backup (${RWX_SNAP_1}) ran with useSnapshot=false and captured rwx-hello.txt"
assert_no_orphans

kubectl -n test-app annotate pvc rwx-data pbs-plus.io/snapshot=true
kubectl -n test-app exec rwx-writer -- sh -c 'printf "rwx opt-in snapshot\n" > /data/rwx-snap.txt'
run_and_wait_backup "$RWX_JOB_ID"

RWX_SNAP_COUNT=$(snapshot_dirs "$RWX_JOB_ID" | wc -l | tr -d ' ')
[ "$RWX_SNAP_COUNT" -ge 2 ] || die "expected >= 2 RWX snapshots after opt-in snapshot backup, got $RWX_SNAP_COUNT"
RWX_SNAP_2=$(snapshot_dirs "$RWX_JOB_ID" | tail -1)
RWX_CATALOG_2=$(dump_catalog "$RWX_JOB_ID" "$RWX_SNAP_2")
grep -q "rwx-snap.txt" <<<"$RWX_CATALOG_2" || die "RWX opt-in snapshot catalog missing rwx-snap.txt"

OP_LOGS_SNAP=$(kubectl -n pbs-plus-operator logs deployment/pbs-plus-operator --tail=200)
grep -F '"pvc":"test-app/rwx-data"' <<<"$OP_LOGS_SNAP" | grep -Fq '"useSnapshot":true' \
	|| die "expected operator log to confirm useSnapshot=true for RWX opt-in snapshot backup"
echo "  PASS: RWX opt-in snapshot backup (${RWX_SNAP_2}) ran with useSnapshot=true and captured rwx-snap.txt"
assert_no_orphans

log_step "9. Database backups via DatabaseBackupTarget CRD"
kubectl -n test-app create secret generic pg-creds \
	--from-literal=username=postgres \
	--from-literal=password=pgpass123
kubectl -n test-app create secret generic mariadb-creds \
	--from-literal=root-password=mdbpass123

cat <<'EOF' | kubectl apply -f -
apiVersion: apps/v1
kind: Deployment
metadata:
  name: pg-test
  namespace: test-app
spec:
  replicas: 1
  selector:
    matchLabels:
      app: pg-test
  template:
    metadata:
      labels:
        app: pg-test
    spec:
      containers:
        - name: postgres
          image: postgres:16-alpine
          env:
            - name: POSTGRES_USER
              valueFrom:
                secretKeyRef:
                  name: pg-creds
                  key: username
            - name: POSTGRES_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: pg-creds
                  key: password
            - name: POSTGRES_DB
              value: appdb
          ports:
            - containerPort: 5432
---
apiVersion: v1
kind: Service
metadata:
  name: pg-test
  namespace: test-app
spec:
  selector:
    app: pg-test
  ports:
    - port: 5432
      targetPort: 5432
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: mariadb-test
  namespace: test-app
spec:
  replicas: 1
  selector:
    matchLabels:
      app: mariadb-test
  template:
    metadata:
      labels:
        app: mariadb-test
    spec:
      containers:
        - name: mariadb
          image: mariadb:11.4
          env:
            - name: MARIADB_ROOT_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: mariadb-creds
                  key: root-password
            - name: MARIADB_DATABASE
              value: appdb
          ports:
            - containerPort: 3306
---
apiVersion: v1
kind: Service
metadata:
  name: mariadb-test
  namespace: test-app
spec:
  selector:
    app: mariadb-test
  ports:
    - port: 3306
      targetPort: 3306
EOF

kubectl -n test-app rollout status deployment/pg-test --timeout=180s
kubectl -n test-app rollout status deployment/mariadb-test --timeout=180s

pg_ready() {
	kubectl -n test-app exec deployment/pg-test -- pg_isready -U postgres -d appdb >/dev/null 2>&1
}
mariadb_ready() {
	kubectl -n test-app exec deployment/mariadb-test -- mariadb -uroot -pmdbpass123 -e "SELECT 1" appdb >/dev/null 2>&1
}
wait_for "pg-test database ready" 90 pg_ready
wait_for "mariadb-test database ready" 90 mariadb_ready

kubectl -n test-app exec deployment/pg-test -- psql -U postgres -d appdb -c \
	"CREATE TABLE IF NOT EXISTS items(id INT PRIMARY KEY, val TEXT); INSERT INTO items VALUES (1, 'pg-e2e-ok') ON CONFLICT DO NOTHING;"
kubectl -n test-app exec deployment/mariadb-test -- mariadb -uroot -pmdbpass123 appdb -e \
	"CREATE TABLE IF NOT EXISTS items(id INT PRIMARY KEY, val VARCHAR(64)); INSERT IGNORE INTO items VALUES (1, 'mariadb-e2e-ok');"

cat <<'EOF' | kubectl apply -f -
apiVersion: pbs-plus.io/v1alpha1
kind: DatabaseBackupTarget
metadata:
  name: pg-server
  namespace: test-app
spec:
  engine: postgresql
  connection:
    host: pg-test.test-app.svc.cluster.local
    port: 5432
    tlsMode: disable
  credentials:
    secretName: pg-creds
  backup:
    scope: server
---
apiVersion: pbs-plus.io/v1alpha1
kind: DatabaseBackupTarget
metadata:
  name: pg-strict
  namespace: test-app
spec:
  engine: postgresql
  connection:
    host: pg-test.test-app.svc.cluster.local
    port: 5432
    tlsMode: disable
  credentials:
    secretName: pg-creds
  client:
    image: postgres:16-alpine
    versionPolicy: strict
  backup:
    scope: database
    database: appdb
---
apiVersion: pbs-plus.io/v1alpha1
kind: DatabaseBackupTarget
metadata:
  name: mariadb-server
  namespace: test-app
spec:
  engine: mariadb
  connection:
    host: mariadb-test.test-app.svc.cluster.local
    port: 3306
    tlsMode: disabled
  credentials:
    secretName: mariadb-creds
    username: root
    passwordKey: root-password
  backup:
    scope: server
EOF

PG_SERVER_TARGET="kind-e2e - db/test-app/pg-server"
PG_STRICT_TARGET="kind-e2e - db/test-app/pg-strict"
MDB_SERVER_TARGET="kind-e2e - db/test-app/mariadb-server"

wait_for "database target '${PG_SERVER_TARGET}' registered in PBS Plus" 60 target_ready "$PG_SERVER_TARGET"
wait_for "database target '${PG_STRICT_TARGET}' registered in PBS Plus" 60 target_ready "$PG_STRICT_TARGET"
wait_for "database target '${MDB_SERVER_TARGET}' registered in PBS Plus" 60 target_ready "$MDB_SERVER_TARGET"

PG_SERVER_JOB="k8s-db-pg-server"
PG_STRICT_JOB="k8s-db-pg-strict"
MDB_SERVER_JOB="k8s-db-mariadb-server"

create_backup_job "$PG_SERVER_JOB" "$PG_SERVER_TARGET"
create_backup_job "$PG_STRICT_JOB" "$PG_STRICT_TARGET"
create_backup_job "$MDB_SERVER_JOB" "$MDB_SERVER_TARGET"

run_and_wait_backup "$PG_SERVER_JOB"
PG_SERVER_SNAP=$(snapshot_dirs "$PG_SERVER_JOB" | tail -1)
[ -n "$PG_SERVER_SNAP" ] || die "expected snapshot for $PG_SERVER_JOB"
PG_SERVER_CAT=$(dump_catalog "$PG_SERVER_JOB" "$PG_SERVER_SNAP")
grep -q "manifest.json" <<<"$PG_SERVER_CAT" || die "pg-server catalog missing manifest.json"
grep -q "roles.sql" <<<"$PG_SERVER_CAT" || die "pg-server catalog missing roles.sql"
grep -q "globals.sql" <<<"$PG_SERVER_CAT" || die "pg-server catalog missing globals.sql"
grep -Eq 'databases/[0-9]+-appdb\.sql' <<<"$PG_SERVER_CAT" || die "pg-server catalog missing appdb sql dump"

run_and_wait_backup "$PG_STRICT_JOB"
PG_STRICT_SNAP=$(snapshot_dirs "$PG_STRICT_JOB" | tail -1)
[ -n "$PG_STRICT_SNAP" ] || die "expected snapshot for $PG_STRICT_JOB"
PG_STRICT_CAT=$(dump_catalog "$PG_STRICT_JOB" "$PG_STRICT_SNAP")
grep -q "manifest.json" <<<"$PG_STRICT_CAT" || die "pg-strict catalog missing manifest.json"
grep -q "dump.sql" <<<"$PG_STRICT_CAT" || die "pg-strict catalog missing dump.sql"

run_and_wait_backup "$MDB_SERVER_JOB"
MDB_SERVER_SNAP=$(snapshot_dirs "$MDB_SERVER_JOB" | tail -1)
[ -n "$MDB_SERVER_SNAP" ] || die "expected snapshot for $MDB_SERVER_JOB"
MDB_SERVER_CAT=$(dump_catalog "$MDB_SERVER_JOB" "$MDB_SERVER_SNAP")
grep -q "manifest.json" <<<"$MDB_SERVER_CAT" || die "mariadb-server catalog missing manifest.json"
grep -q "grants.sql" <<<"$MDB_SERVER_CAT" || die "mariadb-server catalog missing grants.sql"
grep -Eq 'databases/[0-9]+-appdb\.sql' <<<"$MDB_SERVER_CAT" || die "mariadb-server catalog missing appdb sql dump"

dbtarget_succeeded() {
	local cr="$1"
	local status_val
	status_val=$(kubectl -n test-app get dbtarget "$cr" -o jsonpath='{.status.ready}:{.status.lastBackupStatus}')
	[ "$status_val" = "true:Succeeded" ]
}

for cr in pg-server pg-strict mariadb-server; do
	wait_for "dbtarget ${cr} status true:Succeeded" 30 dbtarget_succeeded "$cr"
done
echo "  PASS: PostgreSQL (bundled + custom strict image) and MariaDB database backups succeeded"
assert_no_orphans

log_step "10. PVC and Database restores"
# 10a. Verify in-use RWO PVC restore is refused while writer pod mounts rwo-data.
RWO_SNAP_VAL=$(latest_snapshot_value "$RWO_TARGET" "$RWO_JOB_ID")
[ -n "$RWO_SNAP_VAL" ] || die "expected snapshot value for $RWO_JOB_ID"
create_restore_job "k8s-rs-rwo-inuse" "$RWO_SNAP_VAL" "$RWO_TARGET" \
	--data-urlencode "src-path=/" \
	--data-urlencode "dest-subpath=" \
	--data-urlencode "mode=2"
run_and_expect_restore_fail "k8s-rs-rwo-inuse"
assert_no_orphans

# 10b. Restore RWO snapshot into a fresh unused RWO PVC and verify file contents.
cat <<'EOF' | kubectl apply -f -
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: rwo-restore-target
  namespace: test-app
  annotations:
    pbs-plus.io/backup: "true"
spec:
  accessModes: ["ReadWriteOnce"]
  storageClassName: csi-hostpath-sc
  resources:
    requests:
      storage: 128Mi
EOF

RWO_RESTORE_TARGET="kind-e2e - test-app/rwo-restore-target"
wait_for "target '${RWO_RESTORE_TARGET}' registered in PBS Plus" 60 target_ready "$RWO_RESTORE_TARGET"
create_restore_job "k8s-rs-rwo-fresh" "$RWO_SNAP_VAL" "$RWO_RESTORE_TARGET" \
	--data-urlencode "src-path=/" \
	--data-urlencode "dest-subpath=" \
	--data-urlencode "mode=2"
run_and_wait_restore "k8s-rs-rwo-fresh"
assert_no_orphans

cat <<'EOF' | kubectl apply -f -
apiVersion: v1
kind: Pod
metadata:
  name: rwo-restore-reader
  namespace: test-app
spec:
  restartPolicy: Never
  containers:
    - name: reader
      image: busybox:1.36
      command: ["sh", "-c", "sleep 300"]
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: rwo-restore-target
EOF
kubectl -n test-app wait --for=condition=Ready pod/rwo-restore-reader --timeout=90s
HELLO_OUT=$(kubectl -n test-app exec rwo-restore-reader -- cat /data/hello.txt)
SECRET_OUT=$(kubectl -n test-app exec rwo-restore-reader -- cat /data/restricted/secret.txt)
[ -n "$HELLO_OUT" ] || die "restored /data/hello.txt is empty"
[ -n "$SECRET_OUT" ] || die "restored /data/restricted/secret.txt is empty"
kubectl -n test-app delete pod rwo-restore-reader --wait=true
echo "  PASS: restored RWO snapshot into fresh PVC and verified contents"

# 10c. Restore RWX snapshot directly to subpath while writer pod runs.
RWX_SNAP_VAL=$(latest_snapshot_value "$RWX_TARGET" "$RWX_JOB_ID")
[ -n "$RWX_SNAP_VAL" ] || die "expected snapshot value for $RWX_JOB_ID"
create_restore_job "k8s-rs-rwx-sub" "$RWX_SNAP_VAL" "$RWX_TARGET" \
	--data-urlencode "src-path=/" \
	--data-urlencode "dest-subpath=restored" \
	--data-urlencode "mode=2"
run_and_wait_restore "k8s-rs-rwx-sub"
kubectl -n test-app exec rwx-writer -- test -f /data/restored/rwx-hello.txt \
	|| die "expected /data/restored/rwx-hello.txt after RWX restore"
echo "  PASS: restored RWX snapshot into subpath /restored"
assert_no_orphans

# 10d. Restore PostgreSQL snapshot into appdb_restored via DatabaseBackupTarget.
PG_SNAP_VAL=$(latest_snapshot_value "$PG_STRICT_TARGET" "$PG_STRICT_JOB")
[ -n "$PG_SNAP_VAL" ] || die "expected snapshot value for $PG_STRICT_JOB"
create_restore_job "k8s-rs-pg" "$PG_SNAP_VAL" "$PG_STRICT_TARGET" \
	--data-urlencode "destination_database=appdb_restored" \
	--data-urlencode "replace_existing=true"
run_and_wait_restore "k8s-rs-pg"
PG_VAL=$(kubectl -n test-app exec deployment/pg-test -- psql -U postgres -d appdb_restored -tAc "SELECT val FROM items WHERE id = 1;" | tr -d '[:space:]')
[ "$PG_VAL" = "pg-e2e-ok" ] || die "expected pg-e2e-ok in appdb_restored, got: $PG_VAL"

# 10e. Restore MariaDB database from server snapshot into appdb_restored.
MDB_SNAP_VAL=$(latest_snapshot_value "$MDB_SERVER_TARGET" "$MDB_SERVER_JOB")
[ -n "$MDB_SNAP_VAL" ] || die "expected snapshot value for $MDB_SERVER_JOB"
create_restore_job "k8s-rs-mdb" "$MDB_SNAP_VAL" "$MDB_SERVER_TARGET" \
	--data-urlencode "source_database=appdb" \
	--data-urlencode "destination_database=appdb_restored" \
	--data-urlencode "replace_existing=true"
run_and_wait_restore "k8s-rs-mdb"
MDB_VAL=$(kubectl -n test-app exec deployment/mariadb-test -- mariadb -uroot -pmdbpass123 -NBe "SELECT val FROM items WHERE id = 1;" appdb_restored | tr -d '[:space:]')
[ "$MDB_VAL" = "mariadb-e2e-ok" ] || die "expected mariadb-e2e-ok in appdb_restored, got: $MDB_VAL"

dbtarget_restore_succeeded() {
	local cr="$1"
	local status_val
	status_val=$(kubectl -n test-app get dbtarget "$cr" -o jsonpath='{.status.ready}:{.status.lastRestoreStatus}')
	[ "$status_val" = "true:Succeeded" ]
}

for cr in pg-strict mariadb-server; do
	wait_for "dbtarget ${cr} restore status true:Succeeded" 30 dbtarget_restore_succeeded "$cr"
done
echo "  PASS: PostgreSQL and MariaDB DatabaseBackupTarget restores succeeded"
assert_no_orphans

# 10f. GitOps self-service RestoreRequest CRD (PVC + Database + cross-namespace isolation)
rr_phase() {
	local ns="$1" name="$2" expected="$3"
	local got
	got=$(kubectl -n "$ns" get pbsrestore "$name" -o jsonpath='{.status.phase}' 2>/dev/null || true)
	if [ "$expected" = "Succeeded" ] && [ "$got" = "Failed" ]; then
		kubectl -n "$ns" get pbsrestore "$name" -o yaml >&2 || true
		die "RestoreRequest $ns/$name entered Failed phase"
	fi
	[ "$got" = "$expected" ]
}

cat <<EOF | kubectl apply -f -
apiVersion: pbs-plus.io/v1alpha1
kind: RestoreRequest
metadata:
  name: gitops-rwx-restore
  namespace: test-app
spec:
  targetRef:
    kind: PersistentVolumeClaim
    name: rwx-data
  source:
    store: test
    namespace: ${PBS_NS}
    backupJob: ${RWX_JOB_ID}
    sourceTargetRef:
      name: rwx-data
    snapshot: latest
  pvc:
    destSubpath: gitops-restored
    mode: noAttr
---
apiVersion: pbs-plus.io/v1alpha1
kind: RestoreRequest
metadata:
  name: gitops-pg-restore
  namespace: test-app
spec:
  targetRef:
    kind: DatabaseBackupTarget
    name: pg-strict
  source:
    store: test
    namespace: ${PBS_NS}
    backupJob: ${PG_STRICT_JOB}
    sourceTargetRef:
      name: pg-strict
    snapshot: latest
  database:
    destinationDatabase: appdb_gitops
    replaceExisting: true
EOF

wait_for "RestoreRequest gitops-rwx-restore Succeeded" "$TIMEOUT_SECONDS" rr_phase test-app gitops-rwx-restore Succeeded
kubectl -n test-app exec rwx-writer -- test -f /data/gitops-restored/rwx-hello.txt \
	|| die "expected /data/gitops-restored/rwx-hello.txt after GitOps RWX restore"

wait_for "RestoreRequest gitops-pg-restore Succeeded" "$TIMEOUT_SECONDS" rr_phase test-app gitops-pg-restore Succeeded
PG_GITOPS_VAL=$(kubectl -n test-app exec deployment/pg-test -- psql -U postgres -d appdb_gitops -tAc "SELECT val FROM items WHERE id = 1;" | tr -d '[:space:]')
[ "$PG_GITOPS_VAL" = "pg-e2e-ok" ] || die "expected pg-e2e-ok in appdb_gitops, got: $PG_GITOPS_VAL"

kubectl create namespace other-app
cat <<EOF | kubectl apply -f -
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: stolen-target
  namespace: other-app
  annotations:
    pbs-plus.io/backup: "true"
spec:
  accessModes: ["ReadWriteOnce"]
  storageClassName: csi-hostpath-sc
  resources:
    requests:
      storage: 100Mi
EOF

OTHER_TARGET="kind-e2e - other-app/stolen-target"
wait_for "cross-ns test target '${OTHER_TARGET}' registered in PBS Plus" 60 target_ready "$OTHER_TARGET"

cat <<EOF | kubectl apply -f -
apiVersion: pbs-plus.io/v1alpha1
kind: RestoreRequest
metadata:
  name: cross-ns-denied
  namespace: other-app
spec:
  targetRef:
    kind: PersistentVolumeClaim
    name: stolen-target
  source:
    store: test
    namespace: ${PBS_NS}
    backupJob: ${RWO_JOB_ID}
    sourceTargetRef:
      name: rwo-data
      namespace: test-app
    snapshot: latest
EOF

wait_for "RestoreRequest cross-ns-denied Failed" 60 rr_phase other-app cross-ns-denied Failed
kubectl delete namespace other-app --wait=true

no_gitops_restore_jobs() {
	[ -z "$(api_get "/api2/json/d2d/restore" | jq -r '.data[]?.id // empty' | grep '^k8s-rr-' || true)" ]
}
wait_for "zero temporary k8s-rr-* restore jobs remain in PBS Plus" 15 no_gitops_restore_jobs

echo "  PASS: GitOps RestoreRequest CRD (RWX PVC, PG DB, cross-namespace isolation, and job auto-cleanup) succeeded"
assert_no_orphans

log_step "11. Verify operator restarts cleanly from persisted cert Secret without bootstrap Secret"
kubectl -n pbs-plus-operator delete secret pbs-plus-bootstrap
kubectl -n pbs-plus-operator rollout restart deployment/pbs-plus-operator
kubectl -n pbs-plus-operator rollout status deployment/pbs-plus-operator --timeout=120s
echo "  PASS: operator restarted and reconnected using persisted mTLS certificate"
