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

ADMIN_TOKEN_ID="root@pam!e2e-reload-admin"
BACKUP_JOB_ID="reload-backup-job"
CANCEL_JOB_ID="reload-cancel-job"
TARGET_NAME="test-host - Root"
SRC_DIR="/tmp/pbs-plus-reload-src"
CANCEL_SRC_DIR="/tmp/pbs-plus-reload-cancel-src"
RESTORE_DIR="/tmp/pbs-plus-reload-restore"

cleanup() {
	for job in "$BACKUP_JOB_ID" "$CANCEL_JOB_ID"; do
		local enc
		enc=$(printf '%s' "$job" | base64 -w0)
		docker exec pbs-plus-test curl -k -s -X DELETE "$PBS_API/api2/extjs/config/disk-backup/$enc" >/dev/null 2>&1 || true
	done
	docker exec pbs-plus-test proxmox-backup-manager acl update / Admin --auth-id "$ADMIN_TOKEN_ID" --delete true >/dev/null 2>&1 || true
	docker exec pbs-plus-test proxmox-backup-manager user delete-token root@pam e2e-reload-admin >/dev/null 2>&1 || true
	docker exec pbs-plus-agent rm -rf "$SRC_DIR" "$CANCEL_SRC_DIR" "$RESTORE_DIR" /tmp/pbs-plus-reload-chunk /tmp/pbs-plus-reload-cancel-chunk >/dev/null 2>&1 || true
	rm -f /tmp/reload-source-sha.txt /tmp/reload-restored-sha.txt
}
trap cleanup EXIT

wait_for_readyz() {
	local deadline=$((SECONDS + 30))
	while [ $SECONDS -lt $deadline ]; do
		if curl -skf "$PBS_API/readyz" >/dev/null 2>&1; then
			return 0
		fi
		sleep 0.5
	done
	return 1
}

wait_for_agent_connected() {
	local auth="$1"
	local encoded_target
	encoded_target=$(uri_encode "$TARGET_NAME")
	local deadline=$((SECONDS + 45))
	while [ $SECONDS -lt $deadline ]; do
		local resp code body
		resp=$(api_req -H "Authorization: $auth" "$PBS_API/api/v1/targets/$encoded_target")
		code=$(code_of "$resp")
		body=$(body_of "$resp")
		if [ "$code" = "200" ] && jq -e '.data.connection_status == true' <<<"$body" >/dev/null 2>&1; then
			return 0
		fi
		sleep 0.5
	done
	return 1
}

wait_for_pid_exit() {
	local pid="$1"
	local timeout="${2:-25}"
	local deadline=$((SECONDS + timeout))
	while [ $SECONDS -lt $deadline ]; do
		if ! docker exec pbs-plus-test kill -0 "$pid" >/dev/null 2>&1; then
			return 0
		fi
		sleep 0.5
	done
	return 1
}

wait_for_exec_running() {
	local auth="$1"
	local exec_id="$2"
	local deadline=$((SECONDS + 60))
	while [ $SECONDS -lt $deadline ]; do
		local resp body state lock_count
		resp=$(api_req -H "Authorization: $auth" "$PBS_API/api/v1/executions/$exec_id")
		body=$(body_of "$resp")
		state=$(jq -r '.data.state // empty' <<<"$body")
		lock_count=$(docker exec pbs-plus-test sh -c 'ls -1 /var/run/pbs-plus-mount-locks/*.lock 2>/dev/null | wc -l' 2>/dev/null || echo 0)
		if [ "$state" = "running" ] && [ "${lock_count:-0}" -ge 1 ] && docker exec pbs-plus-test pgrep -f '[p]roxmox-backup-client' >/dev/null 2>&1; then
			return 0
		fi
		if [ "$state" = "succeeded" ] || [ "$state" = "failed" ] || [ "$state" = "canceled" ]; then
			echo "execution $exec_id reached terminal state $state before reload trigger"
			return 1
		fi
		sleep 0.1
	done
	return 1
}

wait_for_exec_state() {
	local auth="$1"
	local exec_id="$2"
	local expected="$3"
	local timeout="${4:-180}"
	local deadline=$((SECONDS + timeout))
	while [ $SECONDS -lt $deadline ]; do
		local resp body state
		resp=$(api_req -H "Authorization: $auth" "$PBS_API/api/v1/executions/$exec_id")
		body=$(body_of "$resp")
		state=$(jq -r '.data.state // empty' <<<"$body")
		if [ "$state" = "$expected" ]; then
			return 0
		fi
		if [ "$state" = "succeeded" ] || [ "$state" = "failed" ] || [ "$state" = "canceled" ]; then
			if [ "$state" != "$expected" ]; then
				echo "execution $exec_id ended in $state (expected $expected): $body"
				return 1
			fi
		fi
		sleep 1
	done
	return 1
}

section "Setup API Token, s6 Supervisor & Test Dataset"

ADMIN_TOKEN_JSON=$(docker exec pbs-plus-test proxmox-backup-manager user generate-token root@pam e2e-reload-admin | sed 's/^Result: //')
ADMIN_TOKEN_VAL=$(jq -r '.value // empty' <<<"$ADMIN_TOKEN_JSON")
if [ -n "$ADMIN_TOKEN_VAL" ]; then
	docker exec pbs-plus-test proxmox-backup-manager acl update / Admin --auth-id "$ADMIN_TOKEN_ID" --propagate true >/dev/null
	ok "generated Admin token $ADMIN_TOKEN_ID"
else
	fail "failed to generate admin PBS token: $ADMIN_TOKEN_JSON"
	exit 1
fi
ADMIN_AUTH="PBSAPIToken=${ADMIN_TOKEN_ID}:${ADMIN_TOKEN_VAL}"

P1_PID=$(docker exec pbs-plus-test pgrep -x pbs-plus | tr '\n' ' ' | awk '{print $1}')
P1_COUNT=$(docker exec pbs-plus-test pgrep -x pbs-plus | wc -l)
if [ -n "$P1_PID" ] && [ "$P1_COUNT" = "1" ]; then
	ok "single initial pbs-plus process P1 running (pid=$P1_PID)"
else
	fail "expected single pbs-plus PID, got count=$P1_COUNT pids=$(docker exec pbs-plus-test pgrep -x pbs-plus | tr '\n' ' ')"
	exit 1
fi

S6_DISABLED=false
for svc_dir in /run/service/pbs-plus /var/run/service/pbs-plus /run/s6-rc/servicedirs/pbs-plus /var/run/s6/services/pbs-plus; do
	if docker exec pbs-plus-test test -d "$svc_dir/supervise" >/dev/null 2>&1; then
		if docker exec pbs-plus-test sh -c 'PATH="/command:$PATH" s6-svc -O "$1"' _ "$svc_dir" >/dev/null 2>&1; then
			S6_DISABLED=true
			ok "configured s6 once-mode (-O) on $svc_dir"
			break
		fi
	fi
done
if [ "$S6_DISABLED" != "true" ]; then
	fail "could not locate s6 supervise directory for pbs-plus"
	exit 1
fi

docker exec pbs-plus-agent sh -c "
	rm -rf '$SRC_DIR' '$CANCEL_SRC_DIR' '$RESTORE_DIR' /tmp/pbs-plus-reload-chunk /tmp/pbs-plus-reload-cancel-chunk &&
	mkdir -p '$SRC_DIR/files' '$CANCEL_SRC_DIR/files' &&
	head -c 12582912 /dev/urandom > /tmp/pbs-plus-reload-chunk &&
	split -b 4096 -a 5 /tmp/pbs-plus-reload-chunk '$SRC_DIR/files/f_' &&
	rm -f /tmp/pbs-plus-reload-chunk &&
	head -c 67108864 /dev/urandom > '$SRC_DIR/blob.bin' &&
	printf 'graceful-reload-marker\n' > '$SRC_DIR/marker.txt' &&
	head -c 25165824 /dev/urandom > /tmp/pbs-plus-reload-cancel-chunk &&
	split -b 4096 -a 5 /tmp/pbs-plus-reload-cancel-chunk '$CANCEL_SRC_DIR/files/f_' &&
	rm -f /tmp/pbs-plus-reload-cancel-chunk &&
	head -c 134217728 /dev/urandom > '$CANCEL_SRC_DIR/blob.bin' &&
	printf 'graceful-reload-cancel-marker\n' > '$CANCEL_SRC_DIR/marker.txt'
"
if docker exec pbs-plus-agent test -f "$SRC_DIR/marker.txt" && docker exec pbs-plus-agent test -f "$CANCEL_SRC_DIR/marker.txt"; then
	ok "created high-entropy datasets in agent ($SRC_DIR and $CANCEL_SRC_DIR)"
else
	fail "failed to create test datasets in agent"
	exit 1
fi

for job_spec in "$BACKUP_JOB_ID:$SRC_DIR" "$CANCEL_JOB_ID:$CANCEL_SRC_DIR"; do
	job="${job_spec%%:*}"
	job_subpath="${job_spec#*:}"
	CREATE_CODE=$(docker exec pbs-plus-test curl -k -sS -o /dev/null -w '%{http_code}' -X POST "$PBS_API/api2/extjs/config/disk-backup" \
		-H "Content-Type: application/x-www-form-urlencoded" \
		-d "id=$job" \
		-d "target=$TARGET_NAME" \
		-d "subpath=$job_subpath" \
		-d "store=test" \
		-d "ns=test" \
		-d "schedule=" \
		-d "retry=" \
		-d "retry-interval=" \
		-d "max-dir-entries=" \
		-d "mode=" \
		-d "sourcemode=" \
		-d "readmode=" \
		-d "include-xattr=" \
		-d "comment=" \
		-d "rawexclusions=" \
		-d "pre_script=" \
		-d "post_script=")
	if [ "$CREATE_CODE" = "200" ]; then
		ok "created backup job $job"
	else
		fail "failed to create backup job $job (HTTP $CREATE_CODE)"
		exit 1
	fi
done

section "1. Mid-Backup Reload (P1 -> P2) Survival & Restore Verification"

RESP=$(api_req -X POST -H "Authorization: $ADMIN_AUTH" -H "Content-Type: application/json" -d '{"wait":false}' "$PBS_API/api/v1/backups/$BACKUP_JOB_ID/run")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
EXEC1_ID=$(jq -r '.data.execution.id // empty' <<<"$BODY")
if [ "$CODE" = "202" ] && [ -n "$EXEC1_ID" ]; then
	ok "queued backup $BACKUP_JOB_ID (exec=$EXEC1_ID)"
else
	fail "failed to queue $BACKUP_JOB_ID ($CODE): $BODY"
	exit 1
fi

if wait_for_exec_running "$ADMIN_AUTH" "$EXEC1_ID"; then
	ok "execution $EXEC1_ID is running with active FUSE mount lock"
else
	fail "execution $EXEC1_ID did not enter active mount state before reload"
	exit 1
fi

RELOAD1_OUT=$(docker exec pbs-plus-test pbs-plus reload 2>&1)
RELOAD1_RC=$?
P2_PID=$(sed -n 's/.*new pid: \([0-9]*\).*/\1/p' <<<"$RELOAD1_OUT" | tail -1)
if [ "$RELOAD1_RC" -eq 0 ] && [ -n "$P2_PID" ] && [ "$P2_PID" != "$P1_PID" ] && docker exec pbs-plus-test kill -0 "$P2_PID" >/dev/null 2>&1; then
	ok "reloaded P1 ($P1_PID) -> P2 ($P2_PID) while backup active"
else
	fail "pbs-plus reload failed (rc=$RELOAD1_RC, out=$RELOAD1_OUT)"
	exit 1
fi

if wait_for_readyz; then
	ok "replacement P2 ($P2_PID) serving /readyz immediately"
else
	fail "replacement P2 did not become ready"
fi

if docker exec pbs-plus-test kill -0 "$P1_PID" >/dev/null 2>&1; then
	ok "P1 ($P1_PID) remained alive in drain mode after handoff"
else
	ok "P1 ($P1_PID) already finished draining fast backup"
fi

if wait_for_exec_state "$ADMIN_AUTH" "$EXEC1_ID" "succeeded" 180; then
	ok "in-flight backup $EXEC1_ID completed cleanly across reload"
else
	fail "in-flight backup $EXEC1_ID did not succeed after reload"
fi

if wait_for_pid_exit "$P1_PID" 25; then
	ok "draining daemon P1 ($P1_PID) exited cleanly after job completion"
else
	fail "draining daemon P1 ($P1_PID) did not exit within timeout"
fi

if ! docker exec pbs-plus-test test -e "/var/run/pbs_agent_mount_${P1_PID}.sock"; then
	ok "P1 mount socket cleaned up on exit"
else
	fail "P1 mount socket /var/run/pbs_agent_mount_${P1_PID}.sock lingered"
fi

if wait_for_agent_connected "$ADMIN_AUTH"; then
	ok "agent reconnected cleanly to P2 ($P2_PID)"
else
	fail "agent did not reconnect to P2 ($P2_PID)"
fi

RESP=$(api_req -X POST \
	-H "Authorization: $ADMIN_AUTH" \
	-H "Content-Type: application/json" \
	-d "{\"store\":\"test\",\"namespace\":\"test\",\"dest_target\":\"$TARGET_NAME\",\"backup_id\":\"$BACKUP_JOB_ID\",\"snapshot\":\"latest\",\"src_path\":\"/\",\"dest_subpath\":\"$RESTORE_DIR\",\"mode\":0,\"remove_on_success\":true,\"wait\":true,\"wait_timeout_seconds\":180}" \
	"$PBS_API/api/v1/restores/trigger")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e '.data.execution.state == "succeeded"' <<<"$BODY" >/dev/null 2>&1; then
	ok "post-reload restore of $BACKUP_JOB_ID succeeded"
else
	fail "post-reload restore failed ($CODE): $BODY"
fi

docker exec pbs-plus-agent sh -c "cd '$SRC_DIR' && find . -type f -exec sha256sum {} + | sort" > /tmp/reload-source-sha.txt
docker exec pbs-plus-agent sh -c "cd '$RESTORE_DIR' && find . -type f -exec sha256sum {} + | sort" > /tmp/reload-restored-sha.txt
if [ -s /tmp/reload-restored-sha.txt ] && diff -q /tmp/reload-source-sha.txt /tmp/reload-restored-sha.txt >/dev/null 2>&1; then
	ok "restored files match source SHA-256 checksums ($(wc -l < /tmp/reload-restored-sha.txt) files)"
else
	fail "restored file checksum mismatch after mid-backup reload"
	diff /tmp/reload-source-sha.txt /tmp/reload-restored-sha.txt | head -20 || true
fi

section "2. Second Reload (P2 -> P3) & Cross-Process Execution Cancellation"

RESP=$(api_req -X POST -H "Authorization: $ADMIN_AUTH" -H "Content-Type: application/json" -d '{"wait":false}' "$PBS_API/api/v1/backups/$CANCEL_JOB_ID/run")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
EXEC2_ID=$(jq -r '.data.execution.id // empty' <<<"$BODY")
if [ "$CODE" = "202" ] && [ -n "$EXEC2_ID" ]; then
	ok "queued backup $CANCEL_JOB_ID (exec=$EXEC2_ID)"
else
	fail "failed to queue $CANCEL_JOB_ID ($CODE): $BODY"
	exit 1
fi

if wait_for_exec_running "$ADMIN_AUTH" "$EXEC2_ID"; then
	ok "execution $EXEC2_ID is running with active FUSE mount lock"
else
	fail "execution $EXEC2_ID did not enter active mount state before second reload"
	exit 1
fi

RELOAD2_OUT=$(docker exec pbs-plus-test pbs-plus reload 2>&1)
RELOAD2_RC=$?
P3_PID=$(sed -n 's/.*new pid: \([0-9]*\).*/\1/p' <<<"$RELOAD2_OUT" | tail -1)
if [ "$RELOAD2_RC" -eq 0 ] && [ -n "$P3_PID" ] && [ "$P3_PID" != "$P2_PID" ] && docker exec pbs-plus-test kill -0 "$P3_PID" >/dev/null 2>&1; then
	ok "reloaded P2 ($P2_PID) -> P3 ($P3_PID) while cancel-test backup active"
else
	fail "second pbs-plus reload failed (rc=$RELOAD2_RC, out=$RELOAD2_OUT)"
	exit 1
fi

if wait_for_readyz; then
	ok "replacement P3 ($P3_PID) healthy"
else
	fail "replacement P3 ($P3_PID) did not become ready"
fi

RESP=$(api_req -X POST -H "Authorization: $ADMIN_AUTH" "$PBS_API/api/v1/executions/$EXEC2_ID/cancel")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e '.data.cancel_requested == true or .data.state == "canceled"' <<<"$BODY" >/dev/null 2>&1; then
	ok "requested cross-process cancel on P3 for draining job $EXEC2_ID"
else
	fail "cross-process cancel returned ($CODE): $BODY"
fi

if wait_for_exec_state "$ADMIN_AUTH" "$EXEC2_ID" "canceled" 60; then
	ok "draining execution $EXEC2_ID transitioned to canceled"
else
	fail "draining execution $EXEC2_ID did not transition to canceled"
fi

if wait_for_pid_exit "$P2_PID" 25; then
	ok "draining daemon P2 ($P2_PID) exited cleanly after cross-process cancel"
else
	fail "draining daemon P2 ($P2_PID) did not exit within timeout"
fi

if ! docker exec pbs-plus-test test -e "/var/run/pbs_agent_mount_${P2_PID}.sock"; then
	ok "P2 mount socket cleaned up on exit"
else
	fail "P2 mount socket /var/run/pbs_agent_mount_${P2_PID}.sock lingered"
fi

section "3. Post-Reload Sanity & Resource Leak Checks"

if wait_for_agent_connected "$ADMIN_AUTH"; then
	ok "agent connected cleanly to P3 ($P3_PID)"
else
	fail "agent did not connect to P3 ($P3_PID)"
fi

RESP=$(api_req -X POST -H "Authorization: $ADMIN_AUTH" -H "Content-Type: application/json" -d '{"wait":true,"wait_timeout_seconds":180}' "$PBS_API/api/v1/backups/test-backup-job/run")
CODE=$(code_of "$RESP")
BODY=$(body_of "$RESP")
if [ "$CODE" = "200" ] && jq -e '.data.execution.state == "succeeded"' <<<"$BODY" >/dev/null 2>&1; then
	ok "post-reload backup of test-backup-job succeeded on P3 ($P3_PID)"
else
	fail "post-reload backup of test-backup-job failed ($CODE): $BODY"
fi

LIVE_PIDS=$(docker exec pbs-plus-test pgrep -x pbs-plus | tr '\n' ' ' | sed 's/ *$//')
if [ "$LIVE_PIDS" = "$P3_PID" ]; then
	ok "only replacement daemon P3 ($P3_PID) remains running"
else
	fail "unexpected pbs-plus PIDs running: '$LIVE_PIDS' (expected '$P3_PID')"
fi

LOCK_LEAKS=$(docker exec pbs-plus-test sh -c 'ls -1 /var/run/pbs-plus-mount-locks/*.lock 2>/dev/null | wc -l')
MOUNT_LEAKS=$(docker exec pbs-plus-test sh -c 'ls -1A /mnt/pbs-plus-mounts 2>/dev/null | wc -l')
SOCK_LIST=$(docker exec pbs-plus-test sh -c 'ls -1 /var/run/pbs_agent_mount_*.sock 2>/dev/null || true')
AGENT_CHILD_COUNT=$(docker exec pbs-plus-agent pgrep -f '[c]mdMode=backup' 2>/dev/null | wc -l)

if [ "${LOCK_LEAKS:-0}" -eq 0 ] && [ "${MOUNT_LEAKS:-0}" -eq 0 ]; then
	ok "no leaked mount locks or mount directories"
else
	fail "resource leak detected (locks=$LOCK_LEAKS, mounts=$MOUNT_LEAKS)"
fi

if [ "$SOCK_LIST" = "/var/run/pbs_agent_mount_${P3_PID}.sock" ]; then
	ok "only P3 mount socket exists ($SOCK_LIST)"
else
	fail "unexpected mount sockets: '$SOCK_LIST' (expected /var/run/pbs_agent_mount_${P3_PID}.sock)"
fi

if [ "${AGENT_CHILD_COUNT:-0}" -eq 0 ]; then
	ok "no lingering backup child processes on agent"
else
	fail "found $AGENT_CHILD_COUNT lingering agent backup child process(es)"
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
