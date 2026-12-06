#!/usr/bin/env bash
set -uo pipefail

PASS=0
FAIL=0

ok() { echo "  PASS: $1"; PASS=$((PASS + 1)); }
fail() { echo "  FAIL: $1"; FAIL=$((FAIL + 1)); }
section() { echo ""; echo "=========================================="; echo "  $1"; echo "=========================================="; }

PBS_API="https://localhost:8017"

api_req() {
	curl -k -s -H "X-Forwarded-For: 192.0.2.10" "$@" -w "\nHTTP_CODE:%{http_code}"
}

code_of() { tail -1 <<<"$1" | sed 's/^HTTP_CODE://'; }
body_of() { sed '$d' <<<"$1"; }

uri_encode() {
	jq -rn --arg v "$1" '$v | @uri'
}

NONE_TOKEN_ID="root@pam!e2e-api-none"
BACKUP_TOKEN_ID="root@pam!e2e-api-backup"
ADMIN_TOKEN_ID="root@pam!e2e-api-admin"
RST_RESTORE_ID=""

cleanup() {
	docker exec pbs-plus-test proxmox-backup-manager acl update /datastore/test DatastoreBackup --auth-id "$BACKUP_TOKEN_ID" --delete true >/dev/null 2>&1 || true
	docker exec pbs-plus-test proxmox-backup-manager acl update / Admin --auth-id "$ADMIN_TOKEN_ID" --delete true >/dev/null 2>&1 || true
	docker exec pbs-plus-test proxmox-backup-manager user delete-token root@pam e2e-api-none >/dev/null 2>&1 || true
	docker exec pbs-plus-test proxmox-backup-manager user delete-token root@pam e2e-api-backup >/dev/null 2>&1 || true
	docker exec pbs-plus-test proxmox-backup-manager user delete-token root@pam e2e-api-admin >/dev/null 2>&1 || true
	docker exec pbs-plus-agent rm -rf /tmp/pbs-plus-v1-restore-test >/dev/null 2>&1 || true
	if [ -n "$RST_RESTORE_ID" ]; then
		local enc
		enc=$(printf '%s' "$RST_RESTORE_ID" | base64 -w0)
		docker exec pbs-plus-test curl -k -s -X DELETE "$PBS_API/api2/extjs/config/disk-restore/$enc" >/dev/null 2>&1 || true
	fi
}
trap cleanup EXIT

section "Setup PBS API tokens"

NONE_TOKEN_JSON=$(docker exec pbs-plus-test proxmox-backup-manager user generate-token root@pam e2e-api-none | sed 's/^Result: //')
NONE_TOKEN_VAL=$(jq -r '.value // empty' <<<"$NONE_TOKEN_JSON")
if [ -n "$NONE_TOKEN_VAL" ]; then
	ok "generated zero-privilege PBS token $NONE_TOKEN_ID"
else
	fail "failed to generate zero-privilege PBS token: $NONE_TOKEN_JSON"
	exit 1
fi

BACKUP_TOKEN_JSON=$(docker exec pbs-plus-test proxmox-backup-manager user generate-token root@pam e2e-api-backup | sed 's/^Result: //')
BACKUP_TOKEN_VAL=$(jq -r '.value // empty' <<<"$BACKUP_TOKEN_JSON")
if [ -n "$BACKUP_TOKEN_VAL" ]; then
	docker exec pbs-plus-test proxmox-backup-manager acl update /datastore/test DatastoreBackup --auth-id "$BACKUP_TOKEN_ID" >/dev/null
	ok "generated DatastoreBackup token $BACKUP_TOKEN_ID"
else
	fail "failed to generate backup PBS token: $BACKUP_TOKEN_JSON"
	exit 1
fi

ADMIN_TOKEN_JSON=$(docker exec pbs-plus-test proxmox-backup-manager user generate-token root@pam e2e-api-admin | sed 's/^Result: //')
ADMIN_TOKEN_VAL=$(jq -r '.value // empty' <<<"$ADMIN_TOKEN_JSON")
if [ -n "$ADMIN_TOKEN_VAL" ]; then
	docker exec pbs-plus-test proxmox-backup-manager acl update / Admin --auth-id "$ADMIN_TOKEN_ID" --propagate true >/dev/null
	ok "generated Admin token $ADMIN_TOKEN_ID"
else
	fail "failed to generate admin PBS token: $ADMIN_TOKEN_JSON"
	exit 1
fi

NONE_AUTH="PBSAPIToken=${NONE_TOKEN_ID}:${NONE_TOKEN_VAL}"
BACKUP_AUTH="PBSAPIToken=${BACKUP_TOKEN_ID}:${BACKUP_TOKEN_VAL}"
ADMIN_AUTH="PBSAPIToken=${ADMIN_TOKEN_ID}:${ADMIN_TOKEN_VAL}"

section "1. OpenAPI, Authentication & RBAC Gates"

RESP=$(api_req "$PBS_API/api/v1/openapi.json")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e '.openapi == "3.1.0" and .paths["/api/v1/backups/{id}/run"] != null and .paths["/api/v1/restores/trigger"] != null' <<<"$BODY" >/dev/null 2>&1; then
	ok "GET /api/v1/openapi.json serves OpenAPI 3.1.0 spec"
else
	fail "GET /api/v1/openapi.json unexpected ($CODE): $BODY"
fi

RESP=$(api_req "$PBS_API/api/v1/backups")
[ "$(code_of "$RESP")" = "401" ] \
	&& ok "unauthenticated GET /api/v1/backups rejected with 401" \
	|| fail "unauthenticated GET /api/v1/backups returned $(code_of "$RESP")"

RESP=$(api_req -H "Authorization: PBSAPIToken=root@pam!invalid:wrong" "$PBS_API/api/v1/backups")
[ "$(code_of "$RESP")" = "401" ] \
	&& ok "invalid PBS API token rejected with 401" \
	|| fail "invalid PBS API token returned $(code_of "$RESP")"

RESP=$(api_req -H "Authorization: $NONE_AUTH" "$PBS_API/api/v1/backups")
[ "$(code_of "$RESP")" = "403" ] \
	&& ok "zero-privilege PBS API token rejected with 403" \
	|| fail "zero-privilege PBS API token returned $(code_of "$RESP")"

LOCAL_BODY=$(docker exec pbs-plus-test curl -k -s "$PBS_API/api/v1/backups")
if jq -e '.success == true and (.data | type == "array")' <<<"$LOCAL_BODY" >/dev/null 2>&1; then
	ok "localhost GET /api/v1/backups allowed inside server container"
else
	fail "localhost GET /api/v1/backups failed: $LOCAL_BODY"
fi

RESP=$(api_req -H "Authorization: $BACKUP_AUTH" "$PBS_API/api/v1/backups")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e '.data[] | select(.id == "test-backup-job")' <<<"$BODY" >/dev/null 2>&1; then
	ok "DatastoreBackup token lists test-backup-job"
else
	fail "DatastoreBackup token list failed ($CODE): $BODY"
fi

RESP=$(api_req -X POST -H "Authorization: $BACKUP_AUTH" "$PBS_API/api/v1/restores/test-restore/run")
[ "$(code_of "$RESP")" = "403" ] \
	&& ok "DatastoreBackup token blocked from saved restore trigger (403)" \
	|| fail "DatastoreBackup token restore run returned $(code_of "$RESP")"

RESP=$(api_req -X POST -H "Authorization: $BACKUP_AUTH" -H "Content-Type: application/json" \
	-d '{"store":"test","dest_target":"test-host - Root","snapshot":"latest"}' \
	"$PBS_API/api/v1/restores/trigger")
[ "$(code_of "$RESP")" = "403" ] \
	&& ok "DatastoreBackup token blocked from ad-hoc restore trigger (403)" \
	|| fail "DatastoreBackup token ad-hoc restore returned $(code_of "$RESP")"

RESP=$(api_req -X POST -H "Authorization: $BACKUP_AUTH" "$PBS_API/api/v1/verifications/test-verify-basic/run")
[ "$(code_of "$RESP")" = "403" ] \
	&& ok "DatastoreBackup token blocked from verification trigger (403)" \
	|| fail "DatastoreBackup token verification run returned $(code_of "$RESP")"

section "2. Targets & Snapshots"

RESP=$(api_req -H "Authorization: $ADMIN_AUTH" "$PBS_API/api/v1/targets")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e '.data[] | select(.name == "test-host - Root")' <<<"$BODY" >/dev/null 2>&1; then
	ok "GET /api/v1/targets lists test-host - Root"
else
	fail "GET /api/v1/targets failed ($CODE): $BODY"
fi

RESP=$(api_req -H "Authorization: $ADMIN_AUTH" "$PBS_API/api/v1/targets/$(uri_encode "test-host - Root")")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e '.data.name == "test-host - Root" and .data.connection_status == true' <<<"$BODY" >/dev/null 2>&1; then
	ok "GET /api/v1/targets/{name} returns connected target"
else
	fail "GET /api/v1/targets/{name} failed ($CODE): $BODY"
fi

RESP=$(api_req -H "Authorization: $ADMIN_AUTH" "$PBS_API/api/v1/snapshots?store=test&ns=test&target=$(uri_encode "test-host - Root")&latest=true")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e '(.data | length == 1) and (.data[0].value | test("^host/test-backup-job/"))' <<<"$BODY" >/dev/null 2>&1; then
	ok "GET /api/v1/snapshots?latest=true returned latest compatible snapshot"
else
	fail "GET /api/v1/snapshots failed ($CODE): $BODY"
fi

section "3. Backup Trigger (wait=true), Idempotency, Executions & Task Logs"

RESP=$(api_req -X POST \
	-H "Authorization: $BACKUP_AUTH" \
	-H "Idempotency-Key: e2e-v1-backup-1" \
	-H "Content-Type: application/json" \
	-d '{"wait":true,"wait_timeout_seconds":180,"extra_exclusions":["*.e2e-skip"]}' \
	"$PBS_API/api/v1/backups/test-backup-job/run")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
BKP_EXEC_ID=$(jq -r '.data.execution.id // empty' <<<"$BODY")
BKP_UPID=$(jq -r '.data.execution.upid // empty' <<<"$BODY")
if [ "$CODE" = "200" ] && [ -n "$BKP_EXEC_ID" ] && [ -n "$BKP_UPID" ] && jq -e '.data.replayed == false and .data.execution.state == "succeeded"' <<<"$BODY" >/dev/null 2>&1; then
	ok "POST /api/v1/backups/test-backup-job/run succeeded (exec=$BKP_EXEC_ID)"
else
	fail "POST /api/v1/backups/test-backup-job/run failed ($CODE): $BODY"
fi

RESP=$(api_req -X POST \
	-H "Authorization: $BACKUP_AUTH" \
	-H "Idempotency-Key: e2e-v1-backup-1" \
	"$PBS_API/api/v1/backups/test-backup-job/run")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e --arg id "$BKP_EXEC_ID" '.data.replayed == true and .data.execution.id == $id' <<<"$BODY" >/dev/null 2>&1; then
	ok "backup idempotency replay returned existing execution"
else
	fail "backup idempotency replay failed ($CODE): $BODY"
fi

RESP=$(api_req -H "Authorization: $BACKUP_AUTH" "$PBS_API/api/v1/backups/test-backup-job")
[ "$(code_of "$RESP")" = "200" ] && jq -e '.data.id == "test-backup-job"' <<<"$(body_of "$RESP")" >/dev/null 2>&1 \
	&& ok "GET /api/v1/backups/test-backup-job returns backup details" \
	|| fail "GET /api/v1/backups/test-backup-job failed ($(code_of "$RESP")): $(body_of "$RESP")"

RESP=$(api_req -H "Authorization: $BACKUP_AUTH" "$PBS_API/api/v1/backups/test-backup-job/runs")
if [ "$(code_of "$RESP")" = "200" ] && jq -e --arg id "$BKP_EXEC_ID" '.data.executions[] | select(.id == $id)' <<<"$(body_of "$RESP")" >/dev/null 2>&1; then
	ok "GET /api/v1/backups/test-backup-job/runs lists new execution"
else
	fail "GET /api/v1/backups/test-backup-job/runs missing $BKP_EXEC_ID"
fi

RESP=$(api_req -H "Authorization: $BACKUP_AUTH" "$PBS_API/api/v1/executions/$BKP_EXEC_ID?include_events=true")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e --arg upid "$BKP_UPID" '.data.state == "succeeded" and .data.upid == $upid and (.data.events | length >= 1)' <<<"$BODY" >/dev/null 2>&1; then
	ok "GET /api/v1/executions/{id}?include_events=true returned execution & events"
else
	fail "GET /api/v1/executions/{id} failed ($CODE): $BODY"
fi

RESP=$(api_req -H "Authorization: $BACKUP_AUTH" "$PBS_API/api/v1/executions?kind=backup&definition_id=test-backup-job&trigger=api&limit=5")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e --arg id "$BKP_EXEC_ID" '.meta.limit == 5 and (.data[] | select(.id == $id))' <<<"$BODY" >/dev/null 2>&1; then
	ok "GET /api/v1/executions filtered list returned execution"
else
	fail "GET /api/v1/executions filtered list failed ($CODE): $BODY"
fi

RESP=$(api_req -X POST -H "Authorization: $BACKUP_AUTH" "$PBS_API/api/v1/executions/$BKP_EXEC_ID/cancel")
[ "$(code_of "$RESP")" = "409" ] \
	&& ok "canceling finished execution returned 409 Conflict" \
	|| fail "canceling finished execution returned $(code_of "$RESP")"

ENC_BKP_UPID=$(uri_encode "$BKP_UPID")
RESP=$(api_req -H "Authorization: $BACKUP_AUTH" "$PBS_API/api/v1/tasks/$ENC_BKP_UPID")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e '.data.status == "stopped" and (.data.exit_status == "OK" or (.data.exit_status | startswith("WARNINGS:")))' <<<"$BODY" >/dev/null 2>&1; then
	ok "GET /api/v1/tasks/{upid} reported stopped OK/WARNINGS"
else
	fail "GET /api/v1/tasks/{upid} failed ($CODE): $BODY"
fi

RESP=$(api_req -H "Authorization: $BACKUP_AUTH" "$PBS_API/api/v1/tasks/$ENC_BKP_UPID/log?start=1&limit=5")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e '.data.total > 0 and (.data.lines | length >= 1)' <<<"$BODY" >/dev/null 2>&1; then
	ok "GET /api/v1/tasks/{upid}/log paginated forward"
else
	fail "GET /api/v1/tasks/{upid}/log start/limit failed ($CODE): $BODY"
fi

RESP=$(api_req -H "Authorization: $BACKUP_AUTH" "$PBS_API/api/v1/tasks/$ENC_BKP_UPID/log?tail=5")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e '.data.lines | map(.text) | join("\n") | test("TASK (OK|WARNINGS: [0-9]+)")' <<<"$BODY" >/dev/null 2>&1; then
	ok "GET /api/v1/tasks/{upid}/log?tail=5 contains terminal TASK status"
else
	fail "GET /api/v1/tasks/{upid}/log?tail=5 failed ($CODE): $BODY"
fi

section "4. Ad-Hoc One-Shot Restore Trigger & Data Integrity"

docker exec pbs-plus-agent rm -rf /tmp/pbs-plus-v1-restore-test

RESP=$(api_req -X POST \
	-H "Authorization: $ADMIN_AUTH" \
	-H "Idempotency-Key: e2e-v1-restore-1" \
	-H "Content-Type: application/json" \
	-d '{"store":"test","namespace":"test","dest_target":"test-host - Root","backup_id":"test-backup-job","snapshot":"latest","src_path":"/","dest_subpath":"/tmp/pbs-plus-v1-restore-test","mode":0,"remove_on_success":true,"wait":true,"wait_timeout_seconds":180}' \
	"$PBS_API/api/v1/restores/trigger")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
RST_EXEC_ID=$(jq -r '.data.execution.id // empty' <<<"$BODY")
RST_UPID=$(jq -r '.data.execution.upid // empty' <<<"$BODY")
RST_RESTORE_ID=$(jq -r '.data.restore_id // empty' <<<"$BODY")
if [ "$CODE" = "200" ] && [ -n "$RST_EXEC_ID" ] && [ -n "$RST_UPID" ] && [ -n "$RST_RESTORE_ID" ] && jq -e '.data.replayed == false and .data.execution.state == "succeeded" and (.data.snapshot | test("^host/test-backup-job/"))' <<<"$BODY" >/dev/null 2>&1; then
	ok "POST /api/v1/restores/trigger succeeded (restore_id=$RST_RESTORE_ID)"
else
	fail "POST /api/v1/restores/trigger failed ($CODE): $BODY"
fi

docker exec pbs-plus-agent sh -c 'cd /test-backup && find . -type f -exec sha256sum {} \; | sort' > /tmp/v1-source-sha.txt
docker exec pbs-plus-agent sh -c 'cd /tmp/pbs-plus-v1-restore-test && find . -type f -exec sha256sum {} \; | sort' > /tmp/v1-restored-sha.txt
if [ -s /tmp/v1-restored-sha.txt ] && diff -q /tmp/v1-source-sha.txt /tmp/v1-restored-sha.txt >/dev/null 2>&1; then
	ok "ad-hoc restored files match source SHA-256 checksums ($(wc -l < /tmp/v1-restored-sha.txt) files)"
else
	fail "ad-hoc restored files checksum mismatch or empty"
	diff /tmp/v1-source-sha.txt /tmp/v1-restored-sha.txt || true
fi
rm -f /tmp/v1-source-sha.txt /tmp/v1-restored-sha.txt

RESP=$(api_req -H "Authorization: $ADMIN_AUTH" "$PBS_API/api/v1/executions/$RST_EXEC_ID")
if [ "$(code_of "$RESP")" = "200" ] && jq -e --arg upid "$RST_UPID" '.data.state == "succeeded" and .data.upid == $upid' <<<"$(body_of "$RESP")" >/dev/null 2>&1; then
	ok "GET /api/v1/executions/{restoreExecId} returned succeeded + UPID"
else
	fail "GET /api/v1/executions/{restoreExecId} failed ($(code_of "$RESP")): $(body_of "$RESP")"
fi

ENC_RST_UPID=$(uri_encode "$RST_UPID")
RESP=$(api_req -H "Authorization: $ADMIN_AUTH" "$PBS_API/api/v1/tasks/$ENC_RST_UPID/log?tail=5")
if [ "$(code_of "$RESP")" = "200" ] && jq -e '.data.lines | length >= 1' <<<"$(body_of "$RESP")" >/dev/null 2>&1; then
	ok "GET /api/v1/tasks/{restoreUpid}/log?tail=5 returned restore log lines"
else
	fail "GET /api/v1/tasks/{restoreUpid}/log failed ($(code_of "$RESP")): $(body_of "$RESP")"
fi

RESP=$(api_req -X POST \
	-H "Authorization: $ADMIN_AUTH" \
	-H "Idempotency-Key: e2e-v1-restore-1" \
	-H "Content-Type: application/json" \
	-d '{"store":"test","dest_target":"test-host - Root"}' \
	"$PBS_API/api/v1/restores/trigger")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e --arg id "$RST_EXEC_ID" '.data.replayed == true and .data.execution.id == $id' <<<"$BODY" >/dev/null 2>&1; then
	ok "ad-hoc restore idempotency replay returned existing execution"
else
	fail "ad-hoc restore idempotency replay failed ($CODE): $BODY"
fi

section "5. Verification Job Trigger & Results"

RESP=$(api_req -H "Authorization: $ADMIN_AUTH" "$PBS_API/api/v1/verifications")
if [ "$(code_of "$RESP")" = "200" ] && jq -e '.data[] | select(.id == "test-verify-basic")' <<<"$(body_of "$RESP")" >/dev/null 2>&1; then
	ok "GET /api/v1/verifications lists test-verify-basic"
else
	fail "GET /api/v1/verifications failed ($(code_of "$RESP")): $(body_of "$RESP")"
fi

RESP=$(api_req -X POST \
	-H "Authorization: $ADMIN_AUTH" \
	-H "Content-Type: application/json" \
	-d '{"wait":true,"wait_timeout_seconds":120}' \
	"$PBS_API/api/v1/verifications/test-verify-basic/run")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e '.data.execution.state == "succeeded"' <<<"$BODY" >/dev/null 2>&1; then
	ok "POST /api/v1/verifications/test-verify-basic/run succeeded"
else
	fail "POST /api/v1/verifications/test-verify-basic/run failed ($CODE): $BODY"
fi

RESP=$(api_req -H "Authorization: $ADMIN_AUTH" "$PBS_API/api/v1/verifications/test-verify-basic/results?latest=true")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e '.data.status == "completed" and .data.failed_files == 0' <<<"$BODY" >/dev/null 2>&1; then
	ok "GET /api/v1/verifications/test-verify-basic/results?latest=true completed with 0 failed files"
else
	fail "GET /api/v1/verifications/test-verify-basic/results failed ($CODE): $BODY"
fi

section "6. MTF Jobs & Idle Stop Endpoints"

RESP=$(api_req -H "Authorization: $ADMIN_AUTH" "$PBS_API/api/v1/mtf-jobs")
if [ "$(code_of "$RESP")" = "200" ] && jq -e '.data | type == "array"' <<<"$(body_of "$RESP")" >/dev/null 2>&1; then
	ok "GET /api/v1/mtf-jobs returns array"
else
	fail "GET /api/v1/mtf-jobs failed ($(code_of "$RESP")): $(body_of "$RESP")"
fi

RESP=$(api_req -X POST -H "Authorization: $ADMIN_AUTH" "$PBS_API/api/v1/backups/test-backup-job/stop")
if [ "$(code_of "$RESP")" = "200" ] && jq -e '.data.stopped == false' <<<"$(body_of "$RESP")" >/dev/null 2>&1; then
	ok "POST /api/v1/backups/test-backup-job/stop idle check returns stopped=false"
else
	fail "POST /api/v1/backups/test-backup-job/stop failed ($(code_of "$RESP")): $(body_of "$RESP")"
fi

RESP=$(api_req -X POST -H "Authorization: $ADMIN_AUTH" "$PBS_API/api/v1/restores/test-restore/stop")
if [ "$(code_of "$RESP")" = "200" ] && jq -e '.data.stopped == false' <<<"$(body_of "$RESP")" >/dev/null 2>&1; then
	ok "POST /api/v1/restores/test-restore/stop idle check returns stopped=false"
else
	fail "POST /api/v1/restores/test-restore/stop failed ($(code_of "$RESP")): $(body_of "$RESP")"
fi

section "RESULTS"

TOTAL=$((PASS + FAIL))
echo ""
echo "  Passed: $PASS"
echo "  Failed: $FAIL"
echo "  Total:  $TOTAL"
echo ""
if [ "$FAIL" -gt 0 ]; then
	echo "  SOME TESTS FAILED"
	exit 1
fi
echo "  ALL TESTS PASSED"
