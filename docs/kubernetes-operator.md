# Kubernetes Operator

The PBS Plus Kubernetes Operator registers your Kubernetes cluster as a single PBS Plus agent and backs up annotated PersistentVolumeClaims (PVCs) on demand using ephemeral worker pods and fresh CSI `VolumeSnapshot`s.

## How It Works

1. The operator runs in the `pbs-plus-operator` namespace, bootstraps once with PBS Plus using `pbs-plus-bootstrap`, and persists its mTLS certificate in `Secret/pbs-plus-operator-certs` (auto-renewed before expiry).
2. As you annotate PVCs with `pbs-plus.io/backup=true`, the operator registers each PVC as a target on your PBS Plus server named `<cluster-name> - <namespace>/<pvc-name>`.
3. You configure backup schedules and retention in the PBS Plus UI like any other target. **No idle backup pods run between jobs.**
4. When PBS Plus triggers a backup:
   - For **ReadWriteOnce (RWO)**, **ReadWriteOncePod (RWOP)**, or PVCs with `pbs-plus.io/snapshot=true`, the operator creates a fresh CSI `VolumeSnapshot`, restores it to a temporary PVC, and schedules an ephemeral worker pod mounting it read-only at `/backup`.
   - For **ReadWriteMany (RWX)** PVCs (without `pbs-plus.io/snapshot=true`), the worker pod mounts the PVC directly read-only at `/backup`.
   - The worker pod authenticates to the operator's internal TLS relay (`:9443`) using a bound Kubernetes Projected ServiceAccount Token (verified via `TokenReview`). The operator bridges the stream to PBS Plus `:8008` using its own mTLS certificate, so credentials never leave `pbs-plus-operator` and worker pods do not need direct egress to PBS Plus.
5. When the backup finishes (or fails), the operator deletes the worker pod, restored PVC, and `VolumeSnapshot`. An orphan sweeper also cleans up leftover resources after crashes.

> **Note:** The current redesign focuses on backup-only workflows. On-demand restore support is planned as a follow-up.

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

## Configuration

### PVC Annotations

| Annotation                        | Description                                                               |
| --------------------------------- | ------------------------------------------------------------------------- |
| `pbs-plus.io/backup=true`         | Required: registers this PVC as a PBS Plus target                         |
| `pbs-plus.io/snapshot=true`       | Optional: force snapshot mode (always enabled for RWO/RWOP, opt-in RWX)   |
| `pbs-plus.io/volumesnapshotclass` | Optional: override the `VolumeSnapshotClass` for this PVC                 |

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
| `--worker-run-as-user`             | `""` (UID 0 with `CAP_DAC_READ_SEARCH` only)        | Set a non-zero UID for `restricted` Pod Security Standard namespaces        |
| `--worker-fs-group`                | `""`                                                | Optional `fsGroup` for worker pods                                          |
| `--worker-active-deadline-seconds` | `43200` (12h)                                       | Safety cap on ephemeral worker pod runtime                                  |
| `--relay-addr`                     | `:9443`                                             | Listen address for internal worker TLS relay                                |
| `--relay-advertise-addr`           | `pbs-plus-operator.<operator-namespace>.svc:9443`   | Service address passed to worker pods                                       |
| `--snapshot-class`                 | `""` (cluster default)                              | Default `VolumeSnapshotClass` when not set on the PVC                       |
| `--metrics-addr`                   | `:8080`                                             | Listen address for `/healthz`, `/readyz`, and Prometheus `/metrics`         |
| `--enable-leader-election`         | `false` (`true` in manifest)                        | Enable Lease-based leader election for HA                                   |
| `--leader-election-namespace`      | operator namespace                                  | Namespace for leader election Lease                                         |
