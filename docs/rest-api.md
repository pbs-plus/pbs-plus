# External REST API (`/api/v1`)

PBS Plus exposes a versioned JSON REST API on port `:8017` (`https://<pbs-host>:8017/api/v1/...`) for external job orchestration, CI/CD pipelines, monitoring, and ad-hoc restores.

An OpenAPI 3.1.0 specification describing all schemas and endpoints is served at:

```
GET /api/v1/openapi.json
```

## Authentication

All `/api/v1/...` routes (except `/api/v1/openapi.json`) accept:

1. **Proxmox Backup Server API tokens** (recommended for external automation):
   ```
   Authorization: PBSAPIToken=<user>@<realm>!<token-name>:<secret>
   ```
   Tokens are verified against the local PBS daemon (`/api2/json/access/permissions`) and authorized using PBS ACLs. Unreachable PBS verification fails closed with `503 Service Unavailable`.

2. **Administrator PBS ticket cookie** (`PBSAuthCookie` / `__Host-PBSAuthCookie`) holding `Permissions.Modify` on `/access`.

3. **Localhost requests** (`127.0.0.1` / `::1`) without external proxy headers.

### Least-Privilege PBS Token Permissions

| Operation | Required PBS Privilege (on `/datastore/<store>` or ancestor) |
| --------- | ------------------------------------------------------------ |
| List/inspect backups, restores, verifications, MTF jobs, snapshots, executions | Any of `Datastore.Audit`, `Datastore.Backup`, `Datastore.Read`, `Datastore.Modify`, `Datastore.Verify`, or `Sys.Audit` on `/` |
| List/inspect targets and task statuses/logs | Any datastore privilege above, `Sys.Audit` on `/`, or admin |
| Create a backup job | `Datastore.Modify` on `/datastore/<store>` (`pre_script`/`post_script` require admin) |
| Trigger or stop a backup job | `Datastore.Backup` or `Datastore.Modify` on `/datastore/<store>` |
| Trigger or stop a saved restore / ad-hoc restore | `Datastore.Read` or `Datastore.Modify` on `/datastore/<store>` |
| Trigger or stop a verification job | `Datastore.Verify` or `Datastore.Modify` on `/datastore/<store>` |
| Trigger or stop an MTF tape migration job | `Datastore.Backup` or `Datastore.Modify` on `/datastore/<store>` |
| Full access across all endpoints | `Permissions.Modify` on `/access` |

## Response Envelope

Successful responses return:

```json
{
  "success": true,
  "status": 200,
  "data": { ... },
  "meta": { "total": 10, "limit": 50, "offset": 0, "has_more": false }
}
```

Error responses return:

```json
{
  "success": false,
  "status": 409,
  "message": "...",
  "errors": { "active_execution_id": "..." }
}
```

## Idempotency and Synchronous Waiting

Every trigger endpoint (`POST /api/v1/{backups,restores,verifications,mtf-jobs}/{id}/run` and `POST /api/v1/restores/trigger`) supports:

- **Idempotency**: Pass either the `Idempotency-Key` HTTP header or `"idempotency_key"` in the JSON body (up to 128 characters, no whitespace/control chars). Replaying the same key returns `200 OK` with `"replayed": true` and the existing `execution` instead of queuing a duplicate run or failing with `409 Conflict`.
- **Conflict protection**: Triggering a job that already has a `pending` or `running` execution (without matching an idempotency key) returns `409 Conflict` with `errors.active_execution_id`.
- **Optional blocking wait**: Set `"wait": true` (and optional `"wait_timeout_seconds"`, default `300`, max `1800`) to wait until the execution reaches `succeeded`, `failed`, or `canceled`. If the wait deadline expires, the server responds with `202 Accepted` and `"timed_out": true` while the execution continues running in the background.

## Quickstart Examples

Export your server URL and PBS API token:

```bash
export PBS_PLUS_URL="https://pbs.example.com:8017"
export PBS_TOKEN="automation@pbs!ci:xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
```

### List backup jobs for a datastore

```bash
curl -sS -H "Authorization: PBSAPIToken=${PBS_TOKEN}" \
  "${PBS_PLUS_URL}/api/v1/backups?store=datastore1"
```

### Create a backup job

```bash
curl -sS -X POST \
  -H "Authorization: PBSAPIToken=${PBS_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "id": "app-files",
    "store": "datastore1",
    "target": "app-host - /data",
    "schedule": "daily",
    "exclusions": ["*.tmp"]
  }' \
  "${PBS_PLUS_URL}/api/v1/backups"
```

Returns `201 Created` with the new job and a `Location` header. Omitting `id` derives one from the target name. Unset fields use the same defaults as the web UI; see `BackupCreateRequest` in `/api/v1/openapi.json`. Duplicate IDs return `409 Conflict`.

### Trigger a backup with an idempotency key

```bash
curl -sS -X POST \
  -H "Authorization: PBSAPIToken=${PBS_TOKEN}" \
  -H "Idempotency-Key: deploy-2026-12-06-001" \
  -H "Content-Type: application/json" \
  -d '{"extra_exclusions": ["*.tmp"]}' \
  "${PBS_PLUS_URL}/api/v1/backups/app-files/run"
```

### Trigger a backup and wait for completion

```bash
curl -sS -X POST \
  -H "Authorization: PBSAPIToken=${PBS_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{"wait": true, "wait_timeout_seconds": 600}' \
  "${PBS_PLUS_URL}/api/v1/backups/app-files/run"
```

### Trigger an ad-hoc one-shot restore from the latest snapshot

```bash
curl -sS -X POST \
  -H "Authorization: PBSAPIToken=${PBS_TOKEN}" \
  -H "Idempotency-Key: restore-staging-001" \
  -H "Content-Type: application/json" \
  -d '{
    "store": "datastore1",
    "dest_target": "staging-host - /data",
    "source_target": "prod-host - /data",
    "snapshot": "latest",
    "dest_subpath": "restored/",
    "remove_on_success": true,
    "wait": false
  }' \
  "${PBS_PLUS_URL}/api/v1/restores/trigger"
```

### Poll execution status and events

```bash
curl -sS -H "Authorization: PBSAPIToken=${PBS_TOKEN}" \
  "${PBS_PLUS_URL}/api/v1/executions/<execution-id>?include_events=true"
```

### Read or tail the PBS task log

```bash
# Tail the last 100 lines
curl -sS -H "Authorization: PBSAPIToken=${PBS_TOKEN}" \
  "${PBS_PLUS_URL}/api/v1/tasks/<url-encoded-upid>/log?tail=100"

# Page forward from line 1
curl -sS -H "Authorization: PBSAPIToken=${PBS_TOKEN}" \
  "${PBS_PLUS_URL}/api/v1/tasks/<url-encoded-upid>/log?start=1&limit=500"
```

### Stop a running job or cancel an execution

```bash
curl -sS -X POST -H "Authorization: PBSAPIToken=${PBS_TOKEN}" \
  "${PBS_PLUS_URL}/api/v1/backups/app-files/stop"

curl -sS -X POST -H "Authorization: PBSAPIToken=${PBS_TOKEN}" \
  "${PBS_PLUS_URL}/api/v1/executions/<execution-id>/cancel"
```

## Endpoint Reference

| Method | Path | Description |
| ------ | ---- | ----------- |
| `GET` | `/api/v1/openapi.json` | Embedded OpenAPI 3.1.0 specification |
| `GET` | `/api/v1/backups` | List backup jobs (`store`, `target`, `ns`, `status`) |
| `POST` | `/api/v1/backups` | Create a backup job |
| `GET` | `/api/v1/backups/{id}` | Get backup job status and recent runs |
| `GET` | `/api/v1/backups/{id}/runs` | List task runs and durable executions for a backup job |
| `POST` | `/api/v1/backups/{id}/run` | Trigger a backup job |
| `POST` | `/api/v1/backups/{id}/stop` | Stop active backup execution |
| `GET` | `/api/v1/restores` | List restore jobs (`store`, `dest_target`, `ns`, `status`) |
| `POST` | `/api/v1/restores/trigger` | Create and trigger an ad-hoc one-shot restore (`latest` or explicit snapshot) |
| `GET` | `/api/v1/restores/{id}` | Get restore job details and recent runs |
| `GET` | `/api/v1/restores/{id}/runs` | List task runs and durable executions for a restore job |
| `POST` | `/api/v1/restores/{id}/run` | Trigger a saved restore job |
| `POST` | `/api/v1/restores/{id}/stop` | Stop active restore execution |
| `GET` | `/api/v1/verifications` | List verification jobs (`store`, `backup_job_id`, `status`) |
| `GET` | `/api/v1/verifications/{id}` | Get verification job details |
| `GET` | `/api/v1/verifications/{id}/results` | List verification results (`?latest=true` supported) |
| `POST` | `/api/v1/verifications/{id}/run` | Trigger a verification job |
| `POST` | `/api/v1/verifications/{id}/stop` | Stop active verification execution |
| `GET` | `/api/v1/mtf-jobs` | List MTF migration jobs (`store`, `status`) |
| `GET` | `/api/v1/mtf-jobs/{id}` | Get MTF migration job details |
| `GET` | `/api/v1/mtf-jobs/{id}/runs` | List MTF task runs and durable executions |
| `POST` | `/api/v1/mtf-jobs/{id}/run` | Trigger an MTF migration job |
| `POST` | `/api/v1/mtf-jobs/{id}/stop` | Stop active MTF migration execution |
| `GET` | `/api/v1/executions` | List durable executions (`kind`, `definition_id`, `state`, `trigger`, `limit`, `offset`) |
| `GET` | `/api/v1/executions/{id}` | Get execution state, linked UPID/task summary, and optional `?include_events=true` |
| `POST` | `/api/v1/executions/{id}/cancel` | Cancel a `pending` or `running` execution |
| `GET` | `/api/v1/tasks/{upid}` | Get PBS task status by UPID |
| `GET` | `/api/v1/tasks/{upid}/log` | Paginate (`start`, `limit`) or tail (`tail`) PBS task log lines |
| `GET` | `/api/v1/targets` | List targets (`type`, `agent_host`, `status`, `live=true`) |
| `GET` | `/api/v1/targets/{name}` | Get single target by name (`live=true` supported) |
| `GET` | `/api/v1/snapshots` | List compatible snapshots (`store` required; `ns`, `target`, `source_target`, `backup_id`, `latest=true`) |
