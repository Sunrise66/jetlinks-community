#!/usr/bin/env bash
set -euo pipefail
umask 077

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
env_file="$script_dir/.env"
skip_failover=0

while (( $# )); do
    case "$1" in
        --skip-failover) skip_failover=1; shift ;;
        --env-file)
            (( $# >= 2 )) || { echo "--env-file needs a path" >&2; exit 2; }
            env_file=$2
            shift 2 ;;
        -h|--help)
            echo "Usage: $0 [--env-file FILE] [--skip-failover]"
            exit 0 ;;
        *) echo "Unknown option: $1" >&2; exit 2 ;;
    esac
done

fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
for tool in docker curl jq; do
    command -v "$tool" >/dev/null || fail "Missing command: $tool"
done
if ! command -v sha256sum >/dev/null && ! command -v shasum >/dev/null; then
    fail "Missing SHA-256 tool: install sha256sum or shasum"
fi
[[ -f "$env_file" ]] || fail "Create $env_file from .env.example or pass --env-file"
env_file="$(cd -- "$(dirname -- "$env_file")" && pwd)/$(basename -- "$env_file")"
wait_seconds=${JETLINKS_VERIFY_WAIT_SECONDS:-180}
[[ "$wait_seconds" =~ ^[1-9][0-9]{0,4}$ ]] || fail "JETLINKS_VERIFY_WAIT_SECONDS must be a positive integer"

sha256_file() {
    local output digest
    if command -v sha256sum >/dev/null; then
        output=$(sha256sum "$1") || return 1
    else
        output=$(shasum -a 256 "$1") || return 1
    fi
    read -r digest _ <<< "$output"
    [[ "$digest" =~ ^[[:xdigit:]]{64}$ ]] || return 1
    printf '%s\n' "$digest"
}

compose() {
    # Git Bash must keep container paths in Linux form for docker compose exec.
    MSYS2_ARG_CONV_EXCL=/application/data/ docker compose --project-directory "$script_dir" \
        --env-file "$env_file" -f "$script_dir/docker-compose.yml" --profile 3nodes "$@"
}

scratch=$(mktemp -d)
cd -- "$scratch"
restore_node_1=0
file_id=
curl_opts=(--silent --show-error --connect-timeout 3 --max-time 15)

cleanup() {
    local result=$?
    trap - EXIT
    if (( restore_node_1 )); then
        compose start jetlinks-node-1 >&2 || result=1
    fi
    if [[ -n "$file_id" && -s token.header ]]; then
        curl "${curl_opts[@]}" -o /dev/null -H @token.header -X DELETE "$node_2/file/$file_id" 2>/dev/null || true
    fi
    rm -f -- compose.json login.json token.header ready.json probe.bin download.bin missing.json
    cd -- "$script_dir"
    rmdir -- "$scratch"
    exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

compose config --format json > compose.json
published_http_port() {
    jq -er --arg service "$1" \
        '.services[$service].ports[] | select(.target == 8848 and .protocol == "tcp") | .published' compose.json
}

base=${JETLINKS_BASE_URL:-"http://127.0.0.1:$(published_http_port nginx)"}
node_1=${JETLINKS_NODE_1_URL:-"http://127.0.0.1:$(published_http_port jetlinks-node-1)"}
node_2=${JETLINKS_NODE_2_URL:-"http://127.0.0.1:$(published_http_port jetlinks-node-2)"}
base=${base%/}
node_1=${node_1%/}
node_2=${node_2%/}
node_urls=("$node_1" "$node_2")
expected_ids='["node-1","node-2"]'
survivor_ids='["node-2"]'
running_services=$(compose ps --status running --services)
if grep -qx jetlinks-node-3 <<< "$running_services" || [[ -n "${JETLINKS_NODE_3_URL:-}" ]]; then
    node_3=${JETLINKS_NODE_3_URL:-"http://127.0.0.1:$(published_http_port jetlinks-node-3)"}
    node_urls+=("${node_3%/}")
    expected_ids='["node-1","node-2","node-3"]'
    survivor_ids='["node-2","node-3"]'
fi

ready() {
    local code
    code=$(curl "${curl_opts[@]}" -o ready.json -w '%{http_code}' \
        "$1/actuator/health/readiness" 2>/dev/null) &&
        [[ "$code" == 200 ]] && jq -e '.status == "UP" and (has("result") | not)' ready.json >/dev/null
}

wait_for() {
    local description=$1 deadline=$((SECONDS + wait_seconds))
    shift
    until "$@"; do
        (( SECONDS < deadline )) || fail "Timed out waiting for $description"
        sleep 2
    done
    printf 'PASS: %s\n' "$description"
}

for url in "${node_urls[@]}" "$base"; do
    wait_for "native readiness on $url" ready "$url"
done

login_password=${JETLINKS_ADMIN_PASSWORD:-$(jq -er '.services["jetlinks-node-1"].environment.ADMIN_USER_PASSWORD' compose.json)}
JETLINKS_VERIFY_USER="${JETLINKS_ADMIN_USERNAME:-admin}" JETLINKS_VERIFY_PASSWORD="$login_password" \
    jq -nc '{username: $ENV.JETLINKS_VERIFY_USER, password: $ENV.JETLINKS_VERIFY_PASSWORD}' > login.json
unset login_password
rm -f -- compose.json
token=$(curl "${curl_opts[@]}" --fail -H 'Content-Type: application/json' --data-binary @login.json \
    "$base/authorize/login" | jq -er '.result.token | strings | select(test("^[^[:cntrl:]]+$"))') ||
    fail "Authorization failed. Check the current admin password and login configuration."
printf 'X-Access-Token: %s\n' "$token" > token.header
unset token
rm -f -- login.json
echo "PASS: administrator login"

api() {
    curl "${curl_opts[@]}" --fail -H @token.header "$@"
}

membership() {
    api "$1/cluster/nodes" 2>/dev/null | jq -e --argjson ids "$2" '
        .status == 200 and ((.result | map(.id) | sort) == ($ids | sort))
    ' >/dev/null
}

wait_for "distinct members via Nginx" membership "$base" "$expected_ids"
for url in "${node_urls[@]}"; do
    wait_for "consistent membership on $url" membership "$url" "$expected_ids"
done

ports_aggregated() {
    api "$1/network/resources/alive/_all" 2>/dev/null | jq -e --argjson ids "$expected_ids" '
        .status == 200 and
        (.result | all((.clusterNodeId | type) == "string" and (.ports | type) == "object")) and
        ((.result | map(.clusterNodeId) | unique | sort) == ($ids | sort))
    ' >/dev/null
}
wait_for "port aggregation for every member via node-2" ports_aggregated "$node_2"

printf 'JetLinks cluster smoke test %s-%s\n' "${scratch##*/}" "$(date +%s)" > probe.bin
upload=$(api -F 'file=@probe.bin;type=application/octet-stream' "$node_1/file/upload") ||
    fail "Upload on node-1"
file_id=$(jq -er 'select(.status == 200) | .result.id | strings | select(test("^[A-Za-z0-9_-]+$"))' <<< "$upload") ||
    fail "Upload did not return a valid file ID"
file_path=$(jq -er '.result.path | strings' <<< "$upload") || fail "Upload did not return a storage path"
[[ "$file_path" =~ ^[0-9]{8}/[A-Za-z0-9_-]+\.bin$ ]] &&
    [[ "${file_path##*/}" == "$file_id.bin" ]] || fail "Unexpected test file storage path"
container_path="/application/data/files/$file_path"
compose exec -T jetlinks-node-1 test -f "$container_path" || fail "Uploaded file is missing on node-1"
compose exec -T jetlinks-node-2 test ! -e "$container_path" || fail "Test file already exists locally on node-2"

api -o download.bin "$node_2/file/$file_id" || fail "Read on node-2"
source_digest=$(sha256_file probe.bin) || fail "Could not hash the uploaded file"
received_digest=$(sha256_file download.bin) || fail "Could not hash the downloaded file"
[[ "$source_digest" == "$received_digest" ]] || fail "Cross-node SHA256 mismatch"
echo "PASS: node-1 upload, node-2 RPC download and SHA256"

delete_code=$(api -o /dev/null -w '%{http_code}' -X DELETE "$node_2/file/$file_id") ||
    fail "Delete on node-2"
[[ "$delete_code" == 204 ]] || fail "Expected HTTP 204 from DELETE, got $delete_code"
compose exec -T jetlinks-node-1 test ! -e "$container_path" || fail "File still present on node-1"
compose exec -T jetlinks-node-2 test ! -e "$container_path" || fail "File still present on node-2"
for url in "$node_1" "$node_2"; do
    code=$(curl "${curl_opts[@]}" -H @token.header -o missing.json -w '%{http_code}' "$url/file/$file_id") ||
        fail "Could not check deleted file at $url"
    # The existing GET endpoint uses a business error for missing metadata.
    if [[ "$code" != 404 ]]; then
        [[ "$code" =~ ^(400|500)$ ]] &&
            jq -e '[.message, .code, .detail] | any(. == "error.file_not_found" or . == "error.file_does_not_exist")' \
                missing.json >/dev/null || fail "Unexpected deleted-file response from $url (HTTP $code)"
    fi
done
file_id=
echo "PASS: node-2 deletion removed the file from both nodes"

if (( skip_failover )); then
    echo "SKIP: node-1 shutdown (--skip-failover)"
else
    restore_node_1=1
    container_id=$(compose ps -q jetlinks-node-1)
    [[ -n "$container_id" ]] || fail "node-1 container is not running"
    compose stop --timeout 45 jetlinks-node-1
    exit_code=$(docker inspect --format '{{.State.ExitCode}}' "$container_id")
    [[ "$exit_code" == 0 || "$exit_code" == 143 ]] || fail "node-1 did not exit cleanly (exit $exit_code)"
    wait_for "node-2 readiness after node-1 stopped" ready "$node_2"
    wait_for "Nginx readiness after node-1 stopped" ready "$base"
    wait_for "membership converged after node-1 stopped" membership "$node_2" "$survivor_ids"
    wait_for "Nginx serves surviving membership" membership "$base" "$survivor_ids"
    compose start jetlinks-node-1
    restore_node_1=0
    wait_for "node-1 rejoined and became ready" ready "$node_1"
    wait_for "membership restored" membership "$node_2" "$expected_ids"
fi

echo "PASS: cluster verification complete"
