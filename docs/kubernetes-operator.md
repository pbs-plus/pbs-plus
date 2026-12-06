# Kubernetes Operator

The PBS Plus Kubernetes Operator registers your Kubernetes cluster as a single PBS Plus agent and performs on-demand backups and restores for annotated PersistentVolumeClaims (PVCs) and `DatabaseBackupTarget` CRs using ephemeral worker pods and fresh CSI `VolumeSnapshot`s.

## How It Works

1. The operator runs in the `pbs-plus-operator` namespace, bootstraps once with PBS Plus using `pbs-plus-bootstrap`, and persists its mTLS certificate in `Secret/pbs-plus-operator-certs` (auto-renewed before expiry).
2. As you annotate PVCs with `pbs-plus.io/backup=true`, the operator registers each PVC as a target on your PBS Plus server named `<cluster-name> - <namespace>/<pvc-name>`.
3. You configure backup schedules and retention in the PBS Plus UI like any other target. **No idle backup pods run between jobs.**
4. When PBS Plus triggers a backup:
   - For **ReadWriteOnce (RWO)**, **ReadWriteOncePod (RWOP)**, or PVCs with `pbs-plus.io/snapshot=true`, the operator creates a fresh CSI `VolumeSnapshot`, restores it to a temporary PVC, and schedules an ephemeral worker pod mounting it read-only at `/backup`.
   - For **ReadWriteMany (RWX)** PVCs (without `pbs-plus.io/snapshot=true`), the worker pod mounts the PVC directly read-only at `/backup`.
   - The worker pod authenticates to the operator's internal TLS relay (`:9443`) using a bound Kubernetes Projected ServiceAccount Token (verified via `TokenReview`). The operator bridges the stream to PBS Plus `:8008` using its own mTLS certificate, so credentials never leave `pbs-plus-operator` and worker pods do not need direct egress to PBS Plus.
5. When the backup finishes (or fails), the operator deletes the worker pod, restored PVC, and `VolumeSnapshot`. An orphan sweeper also cleans up leftover resources after crashes.
6. Restores are also executed on demand via ephemeral worker pods using the same mTLS relay and bound ServiceAccount token flow.

## Prerequisites

- Kubernetes 1.24+
- [CSI VolumeSnapshot CRDs and snapshot controller](https://kubernetes.io/docs/concepts/storage/volume-snapshots/) installed (for RWO/RWOP or snapshot-mode RWX backups)
- PBS Plus server reachable from the `pbs-plus-operator` pod on ports `8008` (aRPC) and `8018` (agent API)

## Installation

### 1. Deploy the operator

Update `--cluster-name` in `deploy/kubernetes/operator.yaml` to identify your cluster in PBS Plus, then apply:

```bash
kubectl apply -f deploy/kubernetes/operator.yaml
```

### 2. Configure the bootstrap secret

Obtain the CA fingerprint from the **Show Fingerprint** button in the PBS Plus Agent Bootstrap panel, or run on the PBS host:

```bash
openssl x509 -in /etc/proxmox-backup/pbs-plus/certs/ca.crt -noout -fingerprint -sha256 | cut -d= -f2
```

Replace the placeholder `pbs-plus-bootstrap` secret in `pbs-plus-operator` and restart the deployment:

```bash
kubectl create secret generic pbs-plus-bootstrap \
  --from-literal=server-url='https://<pbs-server>:8008' \
  --from-literal=bootstrap-token='<your-bootstrap-token>' \
  --from-literal=ca-fingerprint='<sha256-hex-fingerprint>' \
  -n pbs-plus-operator \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n pbs-plus-operator rollout restart deployment/pbs-plus-operator
```

Once bootstrapped, the operator stores its certificate in `Secret/pbs-plus-operator-certs` and renews it automatically via `/plus/agent/renew`.

## Usage

### Annotate PVCs

Enable backups for any `Filesystem`-mode PVC:

```bash
kubectl annotate pvc my-pvc -n my-namespace pbs-plus.io/backup=true
```

Within a few seconds, `<cluster-name> - my-namespace/my-pvc` appears in PBS Plus under **Targets**. Create a backup job targeting it in PBS Plus (leave **Subpath** empty — the worker serves `/backup` directly as the archive root).

### Snapshot Mode

- **ReadWriteOnce (RWO)** and **ReadWriteOncePod (RWOP)** PVCs always use snapshot mode automatically.
- **ReadWriteMany (RWX)** PVCs mount directly read-only by default. To force snapshot mode on an RWX PVC:

```bash
kubectl annotate pvc my-rwx-pvc -n my-namespace \
  pbs-plus.io/backup=true \
  pbs-plus.io/snapshot=true
```

To override the `VolumeSnapshotClass` for a specific PVC:

```bash
kubectl annotate pvc my-pvc -n my-namespace \
  pbs-plus.io/volumesnapshotclass=csi-rbd-snapclass
```

### Disabling Backups

Removing `pbs-plus.io/backup` stops future backups (PBS Plus status checks will report the target as disabled/unreachable, and no ephemeral pods will be scheduled for it):

```bash
kubectl annotate pvc my-pvc -n my-namespace pbs-plus.io/backup-
```

## Database Backups (`DatabaseBackupTarget` CRD)

The operator supports logical backups and restores for **PostgreSQL**, **MySQL**, and **MariaDB** via the namespaced `DatabaseBackupTarget` (`dbtarget` / `dbtargets`) CRD in `pbs-plus.io/v1alpha1`.

### Installation & Security Model

- The CRD is embedded at the top of `deploy/kubernetes/operator.yaml` (and provided standalone at `deploy/kubernetes/crds/pbs-plus.io_databasebackuptargets.yaml`).
- Database credentials (`spec.credentials.secretName`) and optional TLS CAs (`spec.connection.caSecretRef`) are mounted read-only **only inside the ephemeral worker pod in the target namespace** — the operator controller never reads database Secrets across namespaces.
- Targets register in PBS Plus under `<cluster-name> - db/<namespace>/<name>`.

### Engine & Version Compatibility

Different database server versions require compatible client tools (`pg_dump` / `pg_dumpall`, `mysqldump`, `mariadb-dump`):

- **Bundled clients (default worker image):** `Dockerfile.operator` ships `postgresql17-client`, `postgresql18-client`, and `mariadb-client`. When multiple PostgreSQL client versions are bundled, the worker inspects the server version first and selects the closest matching major client version.
- **Custom or version-pinned worker images (`spec.client.image`):** Specify any database image containing the exact client binaries you need (for example `postgres:16-alpine`, `mysql:8.4`, or your operator's image). The operator automatically injects an `initContainer` (`copy-binary`) that copies the static `pbs-plus-operator` binary into `/pbs-bin/pbs-plus-operator` inside the custom image. Cluster-wide defaults can also be set via `--pg-worker-image`, `--mysql-worker-image`, and `--mariadb-worker-image`.
- **Version policy (`spec.client.versionPolicy`):**
  - `bestEffort` *(default)*: logs warnings on major-version or MySQL/MariaDB family mismatches and proceeds.
  - `strict`: fails the backup cleanly if the PostgreSQL client major version does not match the server major version, or if a MySQL server is backed up with a MariaDB client (or vice versa).

### Staging Storage (`spec.staging`)

Logical dumps are staged before streaming to PBS Plus. By default, the worker mounts an `emptyDir` volume at `/tmp` (configurable via `spec.staging.sizeLimit`). For large databases that exceed node ephemeral storage, set `spec.staging.storageClassName` and `spec.staging.size` to provision a temporary PVC for the duration of the backup job and automatically delete it upon completion or failure.

### Examples

#### CloudNativePG (PostgreSQL, server scope)

```yaml
apiVersion: pbs-plus.io/v1alpha1
kind: DatabaseBackupTarget
metadata:
  name: prod-pg
  namespace: databases
spec:
  engine: postgresql
  connection:
    host: prod-pg-rw.databases.svc.cluster.local
    port: 5432
    tlsMode: verify-ca
    caSecretRef:
      name: prod-pg-ca
      key: ca.crt
  credentials:
    secretName: prod-pg-app
    usernameKey: username
    passwordKey: password
  backup:
    scope: server
```

#### MariaDB Operator (password-only Secret with literal username)

```yaml
apiVersion: pbs-plus.io/v1alpha1
kind: DatabaseBackupTarget
metadata:
  name: app-mariadb
  namespace: databases
spec:
  engine: mariadb
  connection:
    host: app-mariadb.databases.svc.cluster.local
    port: 3306
    tlsMode: required
  credentials:
    secretName: app-mariadb-root
    username: root
    passwordKey: password
  backup:
    scope: server
```

#### MySQL 8.4 (pinned client image + strict version check)

```yaml
apiVersion: pbs-plus.io/v1alpha1
kind: DatabaseBackupTarget
metadata:
  name: analytics-mysql
  namespace: analytics
spec:
  engine: mysql
  connection:
    host: analytics-mysql.analytics.svc.cluster.local
    port: 3306
    tlsMode: required
  credentials:
    secretName: analytics-mysql-creds
  client:
    image: mysql:8.4
    versionPolicy: strict
  backup:
    scope: database
    database: warehouse
```

#### Large PostgreSQL Server with Temporary Staging PVC

```yaml
apiVersion: pbs-plus.io/v1alpha1
kind: DatabaseBackupTarget
metadata:
  name: warehouse-pg
  namespace: warehouse
spec:
  engine: postgresql
  connection:
    host: warehouse-pg-rw.warehouse.svc.cluster.local
  credentials:
    secretName: warehouse-pg-creds
  backup:
    scope: server
    timeoutSeconds: 28800
  staging:
    storageClassName: fast-csi
    size: 200Gi
```

## Restoring PVCs & Databases

Both PVC targets and `DatabaseBackupTarget` CRs support on-demand restores triggered from PBS Plus (or `/api2/extjs/config/disk-restore` + `/api2/extjs/d2d/restore`). Restores are enabled by default on tracked targets.

### Restoring PVCs

- **ReadWriteOnce (RWO) / ReadWriteOncePod (RWOP) safety:** Before scheduling a restore worker for an RWO/RWOP PVC, the operator checks active (non-`Succeeded`, non-`Failed`) pods in that namespace. If any active pod mounts the PVC, the restore is refused with an error naming those pods so workloads are never corrupted. Either scale down the workload temporarily or create a new annotated target PVC (`pbs-plus.io/backup=true`) and restore into it.
- **ReadWriteMany (RWX):** Mounted read-write directly by the ephemeral restore worker pod.
- **Subpaths & restore modes:** Set **Path to restore** (`src-path`), **Path to destination** (`dest-subpath`), and **Restore Mode** (`Normal`, `Zipped`, or `No Attributes`) just as on standard PBS Plus filesystem targets.
- **Opt-out:** Annotate a PVC with `pbs-plus.io/restore=false` to block all restores to that PVC while keeping backups active.

### Restoring Databases

- In PBS Plus **Restore Jobs** (and `POST /api2/extjs/config/disk-restore`), Kubernetes `db/<namespace>/<name>` targets expose:
  - **Source Database:** single database to extract from a `scope: server` snapshot (leave blank for full-server restore).
  - **Destination Database:** target database name (defaults to source database, or `spec.backup.database` for single-database targets).
  - **Replace Existing:** required confirmation for whole-server restores or overwriting existing databases.
- Snapshot filtering in PBS Plus automatically matches Kubernetes database targets with compatible engine snapshots (`postgresql` with `postgresql`; `mysql`/`mariadb` with `mysql`/`mariadb`).
- **Separate restore credentials (`spec.restore.credentials`):** Backup credentials can use a least-privilege read-only database role (`spec.credentials`), while restores use a separate Secret specified under `spec.restore.credentials` (falls back to `spec.credentials` if omitted).
- **Version compatibility:** Restores honor the target's `spec.client.image` and `spec.client.versionPolicy` (`bestEffort` or `strict`).
- **Opt-out & timeouts:** Set `spec.restore.enabled: false` on a `DatabaseBackupTarget` to disallow restores, or `spec.restore.timeoutSeconds` to override `spec.backup.timeoutSeconds`. Restore outcomes are recorded in `status.lastRestoreStatus` and `status.lastRestoreTime`.

## GitOps Self-Service Restores (`RestoreRequest` CRD)

Developers with GitOps-only access to an application namespace can trigger restores declaratively by committing a namespaced `RestoreRequest` (`pbsrestore` / `pbsrestores`) object—without needing access to the PBS Plus web UI or API tokens.

- **One-shot lifecycle:** The operator watches `RestoreRequest` resources (`Running` -> `Succeeded` or `Failed`), assigns a deterministic restore job ID (`k8s-rr-<sha256>`), persists `status.phase: Running` before triggering PBS Plus, automatically deletes the temporary `k8s-rr-*` job entry on PBS Plus once terminal status is recorded, and never re-runs a `RestoreRequest` that has already reached `Succeeded` or `Failed` (even across ArgoCD/Flux re-syncs or operator restarts). To trigger another restore later, commit a new `RestoreRequest` with a new metadata name.
- **Snapshot selection:** Set `spec.source.snapshot` to `"latest"` (default) to automatically resolve the newest snapshot matching the source target (or `spec.source.backupJob`), or specify an explicit snapshot path (`host/<job>/<epoch>`).
- **Namespace isolation & opt-in cross-namespace restores:** By default, a `RestoreRequest` in namespace `A` can only restore snapshots whose source PVC or `DatabaseBackupTarget` is also in namespace `A` (enforced by both the operator and the PBS Plus server). To allow restoring snapshots into another namespace (for example, seeding `staging` from `prod`), explicitly opt in on the source object:
  - **Source PVC:** annotate with `pbs-plus.io/allow-restore-to-namespaces: "staging,dev"` (or `"*"` for any namespace).
  - **Source `DatabaseBackupTarget`:** set `spec.backup.allowRestoreToNamespaces: ["staging"]`.

### Example: Same-Namespace PVC Restore

```yaml
apiVersion: pbs-plus.io/v1alpha1
kind: RestoreRequest
metadata:
  name: restore-uploads-20260410
  namespace: my-app
spec:
  targetRef:
    kind: PersistentVolumeClaim
    name: uploads-restore-target
  source:
    store: main-datastore
    namespace: k8s
    sourceTargetRef:
      name: uploads
    snapshot: latest
  pvc:
    destSubpath: recovered
    mode: noAttr # normal | zip | noAttr
```

### Example: Cross-Namespace Database Restore (`prod` -> `staging`)

On `DatabaseBackupTarget/pg-prod` in namespace `prod`:

```yaml
spec:
  backup:
    scope: database
    database: appdb
    allowRestoreToNamespaces:
      - staging
```

In GitOps repo for namespace `staging`:

```yaml
apiVersion: pbs-plus.io/v1alpha1
kind: RestoreRequest
metadata:
  name: seed-staging-db
  namespace: staging
spec:
  targetRef:
    kind: DatabaseBackupTarget
    name: pg-staging
  source:
    store: main-datastore
    namespace: k8s
    sourceTargetRef:
      name: pg-prod
      namespace: prod
    snapshot: latest
  database:
    destinationDatabase: appdb
    replaceExisting: true
```

## Configuration

### PVC Annotations

| Annotation                               | Description                                                                        |
| ---------------------------------------- | ---------------------------------------------------------------------------------- |
| `pbs-plus.io/backup=true`                | Required: registers this PVC as a PBS Plus target                                  |
| `pbs-plus.io/restore=false`              | Optional: reject restore jobs targeting this PVC while allowing backups            |
| `pbs-plus.io/allow-restore-to-namespaces`| Optional: comma-separated destination namespaces (or `*`) allowed via `RestoreRequest` |
| `pbs-plus.io/snapshot=true`              | Optional: force snapshot mode (always enabled for RWO/RWOP, opt-in RWX)            |
| `pbs-plus.io/volumesnapshotclass`        | Optional: override the `VolumeSnapshotClass` for this PVC                          |

### Bootstrap Secret Keys (`pbs-plus-operator/pbs-plus-bootstrap`)

| Key               | Description                                                                                                                   |
| ----------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| `server-url`      | PBS Plus server URL (e.g. `https://pbs.example.com:8008`)                                                                     |
| `bootstrap-token` | Bootstrap token generated in PBS Plus                                                                                         |
| `ca-fingerprint`  | Optional SHA-256 hex fingerprint of the PBS Plus CA certificate to pin TLS during bootstrap (if empty, TLS verify is skipped) |

### Operator Flags

| Flag                               | Default                                             | Description                                                                 |
| ---------------------------------- | --------------------------------------------------- | --------------------------------------------------------------------------- |
| `--cluster-name`                   | _(required, or `PBS_PLUS_CLUSTER_NAME`)_            | Cluster hostname registered in PBS Plus                                     |
| `--server-url`                     | `""` (from secret)                                  | Optional override for PBS Plus server URL                                   |
| `--operator-namespace`             | auto-detected (`POD_NAMESPACE` / SA)                | Namespace where the operator and its secrets reside                         |
| `--watch-namespace`                | `""` (all namespaces)                               | Restrict PVC watching to a single namespace                                 |
| `--bootstrap-secret`               | `pbs-plus-bootstrap`                                | Bootstrap credential secret name in operator namespace                      |
| `--cert-secret`                    | `pbs-plus-operator-certs`                           | Secret name in operator namespace where mTLS certs are persisted            |
| `--worker-image`                   | `ghcr.io/pbs-plus/pbs-plus-operator:latest`         | Image used for ephemeral backup worker pods                                 |
| `--pg-worker-image`                | `""` (falls back to `--worker-image`)               | Optional default worker image for PostgreSQL `DatabaseBackupTarget`s        |
| `--mysql-worker-image`             | `""` (falls back to `--worker-image`)               | Optional default worker image for MySQL `DatabaseBackupTarget`s             |
| `--mariadb-worker-image`           | `""` (falls back to `--worker-image`)               | Optional default worker image for MariaDB `DatabaseBackupTarget`s           |
| `--worker-run-as-user`             | `""` (UID 0 with `CAP_DAC_READ_SEARCH` only)        | Set a non-zero UID for `restricted` Pod Security Standard namespaces        |
| `--worker-fs-group`                | `""`                                                | Optional `fsGroup` for worker pods                                          |
| `--worker-active-deadline-seconds` | `43200` (12h)                                       | Safety cap on ephemeral worker pod runtime                                  |
| `--relay-addr`                     | `:9443`                                             | Listen address for internal worker TLS relay                                |
| `--relay-advertise-addr`           | `pbs-plus-operator.<operator-namespace>.svc:9443`   | Service address passed to worker pods                                       |
| `--snapshot-class`                 | `""` (cluster default)                              | Default `VolumeSnapshotClass` when not set on the PVC                       |
| `--metrics-addr`                   | `:8080`                                             | Listen address for `/healthz`, `/readyz`, and Prometheus `/metrics`         |
| `--enable-leader-election`         | `false` (`true` in manifest)                        | Enable Lease-based leader election for HA                                   |
| `--leader-election-namespace`      | operator namespace                                  | Namespace for leader election Lease                                         |
