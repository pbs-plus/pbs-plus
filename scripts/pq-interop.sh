#!/usr/bin/env bash
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

HYBRID_GODEBUG=${PBS_PLUS_PQ_GODEBUG:-tlsmlkem=0,tlssecpmlkem=0}
HANDSHAKE_TIMEOUT=${PBS_PLUS_PQ_TIMEOUT:-20s}
MANDATORY_TAGS=(v1.9.4 v0.95.1)

TMP=$(mktemp -d)
CERTS="$TMP/certs"
NEW="$TMP/new"
WORKTREES=()
ROWS=()
declare -A OLDBIN=()
PRE124_TAG=""
FAILS=0

cleanup() {
  local wt
  for wt in ${WORKTREES[@]+"${WORKTREES[@]}"}; do
    git worktree remove --force "$wt" >/dev/null 2>&1 || true
  done
  git worktree prune >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT

say() {
  printf '%s\n' "$*"
}

gomod_of() {
  git show "$1:go.mod" 2>/dev/null || true
}

go_directive_of() {
  printf '%s\n' "$(gomod_of "$1")" | awk '$1=="go" && !found {print $2; found=1}'
}

detect_pre124() {
  local tag gov major minor mm count=0 min_mm=-1 min_tag="" min_gov=""
  while IFS= read -r tag; do
    [ -n "$tag" ] || continue
    gov=$(go_directive_of "$tag")
    if [ -z "$gov" ]; then
      say "SKIP $tag: no go directive in go.mod"
      continue
    fi
    major=${gov%%.*}
    minor=${gov#*.}
    minor=$(printf '%s' "${minor%%.*}" | tr -dc '0-9')
    minor=${minor:-0}
    case "$major$minor" in
      ""|*[!0-9]*)
        say "SKIP $tag: unparsable go directive $gov"
        continue
        ;;
    esac
    count=$((count + 1))
    mm=$((major * 1000 + minor))
    if [ "$min_mm" -lt 0 ] || [ "$mm" -lt "$min_mm" ]; then
      min_mm=$mm
      min_tag=$tag
      min_gov=$gov
    fi
    if [ "$major" = "1" ] && [ "$minor" -ge 21 ] && [ "$minor" -lt 24 ]; then
      PRE124_TAG=$tag
      return
    fi
  done < <(git tag --sort=-v:refname)
  say "SKIP pre-1.24: none found (lowest go directive across $count tags: ${min_gov:-?} in ${min_tag:-none})"
}

toolchain_for() {
  local gomod tc gov
  gomod=$(gomod_of "$1")
  tc=$(printf '%s\n' "$gomod" | awk '$1=="toolchain" && !found {print $2; found=1}')
  if [ -n "$tc" ]; then
    printf '%s\n' "$tc"
    return
  fi
  gov=$(printf '%s\n' "$gomod" | awk '$1=="go" && !found {print $2; found=1}')
  case "$gov" in
    *.*.*) ;;
    *.*) gov="$gov.0" ;;
    *) gov="$gov.0.0" ;;
  esac
  printf 'go%s\n' "$gov"
}

variant_for() {
  local tag=$1
  if git cat-file -e "$tag:internal/crypto/tls.go" 2>/dev/null; then
    printf 'fips\n'
  elif git show "$tag:internal/mtls/mtls.go" 2>/dev/null | grep -q 'func BuildServerTLS('; then
    printf 'pqlegacycfg\n'
  else
    printf 'unsupported\n'
  fi
}

build_old() {
  local tag=$1 variant=$2 tc=$3 wt out tags
  wt="$TMP/wt-$tag"
  out="$TMP/old-$tag"
  git worktree add --detach "$wt" "$tag" >/dev/null 2>&1
  WORKTREES+=("$wt")
  cp -r scripts/pqinterop/probe "$wt/cmd/pqprobe"
  tags=pqinterop
  if [ "$variant" = pqlegacycfg ]; then
    tags="$tags,pqlegacycfg"
  fi
  if ! (cd "$wt" && GOTOOLCHAIN="$tc" GOWORK=off GOFLAGS=-mod=mod go build -tags "$tags" -o "$out" ./cmd/pqprobe) >"$TMP/build-$tag.log" 2>&1; then
    return 1
  fi
}

free_port() {
  python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])' 2>/dev/null || echo $((20000 + RANDOM % 20000))
}

json_get() {
  local json=$1 key=$2
  if command -v jq >/dev/null 2>&1; then
    printf '%s\n' "$json" | jq -r ".$key"
  elif command -v python3 >/dev/null 2>&1; then
    printf '%s\n' "$json" | python3 -c 'import json,sys
for line in sys.stdin:
    line = line.strip()
    if line.startswith("{"):
        try:
            v = json.loads(line).get(sys.argv[1], "")
        except ValueError:
            v = ""
        print(v if v is not None else "")
        break' "$key"
  else
    printf '%s\n' "$json" | sed -n "s/.*\"$key\":\"\([^\"]*\)\".*/\1/p" | head -n 1
  fi
}

wait_ready() {
  local logfile=$1 pid=$2 i
  for i in $(seq 1 100); do
    if grep -q '^READY$' "$logfile" 2>/dev/null; then
      return 0
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      return 1
    fi
    sleep 0.1
  done
  return 1
}

run_pair() {
  local srv=$1 cli=$2 proto=$3 tag=$4 pair=$5 expect=$6 gd=${7:-}
  local port addr srv_out srv_err cli_json srv_json s_err c_err s_ver c_ver s_curve c_curve
  local verdict=PASS note="" kx=none i
  port=$(free_port)
  addr="127.0.0.1:$port"
  srv_out="$TMP/srv-$port.json"
  srv_err="$TMP/srv-$port.err"
  if [ -n "$gd" ]; then
    GODEBUG=$gd "$srv" -mode server -proto "$proto" -addr "$addr" -dir "$CERTS" -timeout "$HANDSHAKE_TIMEOUT" >"$srv_out" 2>"$srv_err" &
  else
    "$srv" -mode server -proto "$proto" -addr "$addr" -dir "$CERTS" -timeout "$HANDSHAKE_TIMEOUT" >"$srv_out" 2>"$srv_err" &
  fi
  local srv_pid=$!
  if ! wait_ready "$srv_err" "$srv_pid"; then
    kill "$srv_pid" 2>/dev/null || true
    wait "$srv_pid" 2>/dev/null || true
    ROWS+=("$(printf '%-10s %-5s %-20s %-16s %-9s %-5s %s' "$tag" "$proto" "$pair" "-" "-" "FAIL" "server not ready: $(tail -c 200 "$srv_err" | tr '\n' ' ')")")
    FAILS=$((FAILS + 1))
    return 0
  fi
  if [ -n "$gd" ]; then
    cli_json=$(GODEBUG=$gd "$cli" -mode client -proto "$proto" -addr "$addr" -dir "$CERTS" -timeout "$HANDSHAKE_TIMEOUT" 2>/dev/null || true)
  else
    cli_json=$("$cli" -mode client -proto "$proto" -addr "$addr" -dir "$CERTS" -timeout "$HANDSHAKE_TIMEOUT" 2>/dev/null || true)
  fi
  for i in $(seq 1 50); do
    kill -0 "$srv_pid" 2>/dev/null || break
    sleep 0.1
  done
  kill "$srv_pid" 2>/dev/null || true
  wait "$srv_pid" 2>/dev/null || true
  srv_json=$(cat "$srv_out" 2>/dev/null || true)

  s_err=$(json_get "$srv_json" err)
  c_err=$(json_get "$cli_json" err)
  s_ver=$(json_get "$srv_json" version)
  c_ver=$(json_get "$cli_json" version)
  s_curve=$(json_get "$srv_json" curve)
  c_curve=$(json_get "$cli_json" curve)

  if [ -z "$srv_json" ] || [ -z "$cli_json" ]; then
    verdict=FAIL
    note="missing result"
  fi
  if [ -n "$s_err" ] || [ -n "$c_err" ]; then
    verdict=FAIL
    note="server: ${s_err:-ok}; client: ${c_err:-ok}"
  fi
  if [ "$s_curve" != "$c_curve" ] || [ "$s_ver" != "$c_ver" ]; then
    verdict=FAIL
    note="server $s_ver/$s_curve vs client $c_ver/$c_curve"
  fi
  case "$c_curve" in
    *MLKEM*) kx=hybrid ;;
    ?*) kx=classical ;;
  esac
  if [ "$expect" = hybrid ] && [ "$kx" != hybrid ]; then
    verdict=FAIL
    note="want hybrid, got $c_curve"
  fi
  if [ "$expect" = classical ] && [ "$kx" != classical ]; then
    verdict=FAIL
    note="want classical, got $c_curve"
  fi
  if [ "$verdict" = PASS ] && [ "$expect" = info ]; then
    note="INFO: $kx key exchange"
  fi
  ROWS+=("$(printf '%-10s %-5s %-20s %-16s %-9s %-5s %s' "$tag" "$proto" "$pair" "$c_curve" "$c_ver" "$verdict" "$note")")
  if [ "$verdict" != PASS ]; then
    FAILS=$((FAILS + 1))
  fi
}

TAGS=()
if [ $# -gt 0 ]; then
  TAGS=("$@")
else
  TAGS=("${MANDATORY_TAGS[@]}")
  detect_pre124
  if [ -n "$PRE124_TAG" ]; then
    TAGS+=("$PRE124_TAG")
    say "pre-1.24 tag: $PRE124_TAG (go $(go_directive_of "$PRE124_TAG"))"
  fi
fi

go build -tags pqinterop -o "$NEW" ./scripts/pqinterop/probe
"$NEW" -mode gencert -dir "$CERTS"
say "new probe: $(go version "$NEW")"
say ""

for tag in "${TAGS[@]}"; do
  if ! git rev-parse -q --verify "refs/tags/$tag" >/dev/null 2>&1; then
    say "FAIL $tag: no such tag"
    FAILS=$((FAILS + 1))
    continue
  fi
  variant=$(variant_for "$tag")
  if [ "$variant" = unsupported ]; then
    say "SKIP $tag: no TLS config constructor (need internal/crypto FIPSServerTLSConfig or internal/mtls BuildServerTLS)"
    continue
  fi
  tc=$(toolchain_for "$tag")
  say "build $tag: variant=$variant toolchain=$tc go directive=$(go_directive_of "$tag")"
  if build_old "$tag" "$variant" "$tc"; then
    OLDBIN[$tag]="$TMP/old-$tag"
    say "old probe $tag: $(go version "$TMP/old-$tag")"
  else
    say "build log tail for $tag:"
    tail -n 20 "$TMP/build-$tag.log" | sed 's/^/    /'
    if [ -n "$PRE124_TAG" ] && [ "$tag" = "$PRE124_TAG" ]; then
      say "SKIP $tag: build failed with $tc"
      continue
    fi
    say "FAIL $tag: build failed with $tc"
    FAILS=$((FAILS + 1))
  fi
done
say ""

for tag in "${TAGS[@]}"; do
  [ -n "${OLDBIN[$tag]+x}" ] || continue
  for proto in tcp quic; do
    run_pair "${OLDBIN[$tag]}" "$NEW" "$proto" "$tag" "old srv/new cli" info ""
    run_pair "$NEW" "${OLDBIN[$tag]}" "$proto" "$tag" "new srv/old cli" info ""
  done
done
for proto in tcp quic; do
  run_pair "$NEW" "$NEW" "$proto" "new" "new/new" hybrid ""
  run_pair "$NEW" "$NEW" "$proto" "new" "new/new godebug" classical "$HYBRID_GODEBUG"
done

say ""
say "SUMMARY (new probe built with $(go version "$NEW" | awk '{print $2}'); godebug pair uses GODEBUG=$HYBRID_GODEBUG on both sides)"
printf '%-10s %-5s %-20s %-16s %-9s %-5s %s\n' tag proto pair curve version result note
for row in ${ROWS[@]+"${ROWS[@]}"}; do
  printf '%s\n' "$row"
done
say ""
if [ "$FAILS" -gt 0 ]; then
  say "RESULT: FAIL ($FAILS failures)"
  exit 1
fi
say "RESULT: PASS"
