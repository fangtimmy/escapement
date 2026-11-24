#!/usr/bin/env bash
# Live-model harness for escapementd.
#
#   scripts/live.sh up            build + start the daemon on $ESCAPEMENT_LISTEN
#   scripts/live.sh down          stop it
#   scripts/live.sh reset         stop, delete the data dir, start fresh
#   scripts/live.sh smoke [text|tool] [model]
#   scripts/live.sh matrix        text + tool smoke on both configured models
#   scripts/live.sh steer [model] steer an active run
#   scripts/live.sh preempt [model] interrupt and continue the same run
#   scripts/live.sh control       steer + preempt on both configured models
#   scripts/live.sh rewind [model] truncate a journal and continue after it
#   scripts/live.sh formats       assert only format 2 exists
#   scripts/live.sh idempotency   create the same agent id twice
#   scripts/live.sh race [n]      fire two creates with the same id at once
#   scripts/live.sh events <sid>  print a compact journal tail
#   scripts/live.sh logs          tail the daemon log
#
# Settings live in .env (see .env.example). Nothing here is used by escapementd.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ ! -f "$ROOT/.env" ]]; then
    echo "missing $ROOT/.env; cp .env.example .env and edit" >&2
    exit 1
fi
set -a
# shellcheck disable=SC1091
source "$ROOT/.env"
set +a

: "${ESCAPEMENT_BASE_URL:?set in .env}"
: "${ESCAPEMENT_API_KEY:?set in .env}"
: "${ESCAPEMENT_MODEL:?set in .env}"
: "${ESCAPEMENT_MODEL_ALT:?set in .env}"
: "${ESCAPEMENT_DATA_DIR:?set in .env}"
: "${ESCAPEMENT_LISTEN:?set in .env}"

BASE="http://$ESCAPEMENT_LISTEN"
BIN="$ROOT/target/debug/escapementd"
PID_FILE="$ESCAPEMENT_DATA_DIR/daemon.pid"
LOG_FILE="$ESCAPEMENT_DATA_DIR/daemon.log"
TOKEN_FILE="$ESCAPEMENT_DATA_DIR/token"

die() { echo "error: $*" >&2; exit 1; }
need() { command -v "$1" >/dev/null 2>&1 || die "$1 is required"; }
need curl
need jq

token() {
    [[ -f "$TOKEN_FILE" ]] || die "no token at $TOKEN_FILE; run: $0 up"
    tr -d '\n' <"$TOKEN_FILE"
}

api() { # method path [json]
    local method=$1 path=$2 body=${3:-}
    if [[ -n "$body" ]]; then
        curl -sS -X "$method" "$BASE$path" \
            -H "authorization: Bearer $(token)" \
            -H 'content-type: application/json' -d "$body"
    else
        curl -sS -X "$method" "$BASE$path" -H "authorization: Bearer $(token)"
    fi
}

daemon_up() {
    [[ -f "$PID_FILE" ]] || return 1
    kill -0 "$(cat "$PID_FILE")" 2>/dev/null
}

wait_health() {
    for _ in $(seq 1 150); do
        curl -sf "$BASE/health" >/dev/null 2>&1 && return 0
        sleep 0.1
    done
    return 1
}

cmd_up() {
    mkdir -p "$ESCAPEMENT_DATA_DIR"
    if daemon_up; then
        echo "already up: $BASE (pid $(cat "$PID_FILE"))"
        return
    fi
    if wait_health; then
        echo "already up: $BASE (not started by this script)"
        return
    fi
    echo "building escapementd ..."
    (cd "$ROOT" && cargo build -p escapementd >/dev/null)
    echo "starting $BASE ..."
    if command -v setsid >/dev/null 2>&1; then
        setsid "$BIN" --data-dir "$ESCAPEMENT_DATA_DIR" --listen "$ESCAPEMENT_LISTEN" \
            >"$LOG_FILE" 2>&1 </dev/null &
    else
        nohup "$BIN" --data-dir "$ESCAPEMENT_DATA_DIR" --listen "$ESCAPEMENT_LISTEN" \
            >"$LOG_FILE" 2>&1 </dev/null &
    fi
    echo $! >"$PID_FILE"
    wait_health || { tail -40 "$LOG_FILE" >&2; die "daemon did not become healthy"; }
    echo "up: $BASE (data: $ESCAPEMENT_DATA_DIR)"
}

cmd_down() {
    if daemon_up; then
        kill "$(cat "$PID_FILE")" 2>/dev/null || true
        for _ in $(seq 1 50); do
            kill -0 "$(cat "$PID_FILE")" 2>/dev/null || break
            sleep 0.1
        done
        kill -9 "$(cat "$PID_FILE")" 2>/dev/null || true
    fi
    rm -f "$PID_FILE"
    echo "down: $BASE"
}

cmd_reset() {
    cmd_down
    rm -rf "$ESCAPEMENT_DATA_DIR"
    cmd_up
}

# --------------------------------------------------------------------- models

ensure_model() { # model -> provider_models.id
    local model=$1 body out
    body=$(jq -nc --arg u "$ESCAPEMENT_BASE_URL" --arg k "$ESCAPEMENT_API_KEY" --arg m "$model" \
        '{base_url:$u, api_key:$k, model:$m}')
    out=$(api POST /provider-models "$body")
    jq -e '.id' >/dev/null 2>&1 <<<"$out" || die "provider model $model failed: $out"
    jq -r '.id' <<<"$out"
}

create_agent() { # model_row name -> agent json
    local row=$1 name=$2 body out
    body=$(jq -nc --arg n "$name" --argjson pm "$row" '{
        name: $n,
        instructions: "You are a smoke-test agent. Follow the user instruction exactly and keep replies short.",
        provider_model: $pm,
        code_mode: true
    }')
    out=$(api POST /agents "$body")
    jq -e '.id and .session.id' >/dev/null 2>&1 <<<"$out" || die "create agent failed: $out"
    jq -c . <<<"$out"
}

deliver_turn() { # agent_id text
    local aid=$1 text=$2 body out
    body=$(jq -nc --arg t "$text" '{inject:"turn", content:[{type:"text", text:$t}]}')
    out=$(api POST "/agents/$aid/deliver" "$body")
    jq -e '.delivery_id' >/dev/null 2>&1 <<<"$out" || die "deliver failed: $out"
    jq -r '.delivery_id' <<<"$out"
}

# Poll the durable journal until the first run.end lands. Writes one JSON entry per line.
wait_run() { # session_id out_file timeout_seconds [from_seq]
    local sid=$1 out=$2 timeout=${3:-240} cursor=${4:-0} deadline page next
    deadline=$((SECONDS + timeout))
    : >"$out"
    while ((SECONDS < deadline)); do
        page=$(api GET "/sessions/$sid/events?from_seq=$cursor&limit=200")
        if ! jq -e '.items' >/dev/null 2>&1 <<<"$page"; then
            die "events request failed: $page"
        fi
        jq -c '.items[]?' <<<"$page" >>"$out"
        if jq -e 'select(.kind == "run.end")' >/dev/null 2>&1 <"$out"; then
            return 0
        fi
        next=$(jq -r '.next_seq // empty' <<<"$page")
        [[ -n "$next" ]] && ((next > cursor)) && cursor=$next
        sleep 0.3
    done
    return 1
}

tool_summary() { # journal file
    jq -rs '
        [ .[] | select(.kind == "toolcall.end")
          | { call: (.event.call.assistant|tostring) + ":" + (.event.call.index|tostring),
              status: .event.status,
              effect: .event.effect,
              bytes: ([.event.content[]? | .text? // "" | length] | add // 0) } ]' "$1"
}

assistant_text() { # journal file
    # Format 2 writes one assistant_finished; format 1 accumulates deltas.
    jq -rs '
        ([ .[] | select(.event.type == "assistant_finished") | .event.text ] | join("")) as $finished
        | if $finished != "" then $finished
          else ([ .[] | select(.kind == "assistant.delta") | .event.text ] | join(""))
          end' "$1" 2>/dev/null || true
}

run_status() { jq -rs '[.[] | select(.kind == "run.end") | .event.status] | last // "missing"' "$1"; }

usage_summary() {
    jq -rs '[.[] | select(.kind == "usage.report") | .event.report] |
        { input: (map(.input_tokens) | add // 0),
          output: (map(.output_tokens) | add // 0),
          cache_read: (map(.cache_read_tokens) | add // 0) }' "$1"
}

cmd_smoke() {
    local kind=${1:-text} model=${2:-$ESCAPEMENT_MODEL}
    local prompt
    case "$kind" in
        text) prompt="Reply with exactly: live-ok" ;;
        tool) prompt='Use the codemode tool. Inside the script call tools.bash with command "printf live-tool-ok", then reply with exactly the command output.' ;;
        *) die "unknown smoke kind: $kind (text|tool)" ;;
    esac

    local row agent aid sid ack out tmp status text
    row=$(ensure_model "$model")
    agent=$(create_agent "$row" "smoke-$kind-$(date +%s)-$RANDOM")
    aid=$(jq -r '.id' <<<"$agent")
    sid=$(jq -r '.session.id' <<<"$agent")
    echo "==> $kind / $model  agent=$aid session=$sid"
    ack=$(deliver_turn "$aid" "$prompt")
    echo "    delivery=$ack"

    tmp=$(mktemp)
    if ! wait_run "$sid" "$tmp" 300; then
        echo "    TIMEOUT after 300s; journal tail:" >&2
        cmd_events "$sid" >&2 || true
        rm -f "$tmp"
        return 1
    fi
    status=$(run_status "$tmp")
    text=$(assistant_text "$tmp")
    echo "    run.end: $status"
    echo "    text: ${text:0:300}"
    echo "    tools: $(tool_summary "$tmp" | jq -c .)"
    echo "    usage: $(usage_summary "$tmp" | jq -c .)"
    if [[ "$kind" == tool ]]; then
        if ! tool_summary "$tmp" | jq -e 'any(.[]; .status == "completed")' >/dev/null 2>&1; then
            echo "    FAIL: no completed tool call" >&2
            rm -f "$tmp"
            return 1
        fi
    fi
    rm -f "$tmp"
    [[ "$status" == "completed" ]] || { echo "    FAIL: run.end=$status" >&2; return 1; }
}

open_run() { # session_id -> run.start seq of the last run
    api GET "/sessions/$1/events?from_seq=0&limit=1000" \
        | jq -r '[.items[] | select(.kind == "run.start")] | last | .seq // empty'
}

wait_agent_idle() { # agent_id timeout
    local aid=$1 timeout=${2:-30} deadline status
    deadline=$((SECONDS + timeout))
    while ((SECONDS < deadline)); do
        status=$(api GET "/agents/$aid" | jq -r '.status // empty')
        [[ "$status" == idle ]] && return 0
        sleep 0.1
    done
    return 1
}

wait_open_run() { # session_id timeout -> run.start seq
    local sid=$1 timeout=${2:-15} deadline run
    deadline=$((SECONDS + timeout))
    while ((SECONDS < deadline)); do
        run=$(open_run "$sid")
        [[ -n "$run" ]] && { echo "$run"; return 0; }
        sleep 0.1
    done
    return 1
}

long_prompt='Write a 2000-word detailed technical essay about database write-ahead logging, with headings and paragraphs. Do not summarize and do not stop early.'

# Steering must land at the next step boundary of the run that is open now.
cmd_steer() {
    local model=${1:-$ESCAPEMENT_MODEL} attempt row agent aid sid run out tmp status text
    for attempt in 1 2; do
        row=$(ensure_model "$model")
        agent=$(create_agent "$row" "steer-$(date +%s)-$RANDOM")
        aid=$(jq -r '.id' <<<"$agent")
        sid=$(jq -r '.session.id' <<<"$agent")
        echo "==> steer / $model  agent=$aid session=$sid (attempt $attempt)"
        deliver_turn "$aid" "$long_prompt" >/dev/null
        run=$(wait_open_run "$sid" 15) || { echo "    no open run"; continue; }
        sleep 0.5
        out=$(api POST "/agents/$aid/steer" "$(jq -nc --argjson run "$run" --arg t "Ignore the essay. Reply with exactly: STEERED-OK" '{run:$run, content:[{type:"text",text:$t}]}')")
        if ! jq -e '.delivery_id' >/dev/null 2>&1 <<<"$out"; then
            echo "    steer refused (run ended first): $out"
            continue
        fi
        echo "    steer accepted on run $run"
        tmp=$(mktemp)
        if ! wait_run "$sid" "$tmp" 300; then
            echo "    TIMEOUT" >&2
            rm -f "$tmp"
            continue
        fi
        status=$(run_status "$tmp")
        text=$(assistant_text "$tmp")
        echo "    run.end: $status"
        echo "    text: ${text:0:200}"
        rm -f "$tmp"
        if [[ "$status" == completed ]] && jq -en --arg t "$text" '$t | contains("STEERED-OK")' >/dev/null; then
            echo "    OK"
            return 0
        fi
        echo "    marker missing; retrying"
    done
    return 1
}

# Preemption must interrupt the stream, settle it, then inject in the same run.
cmd_preempt() {
    local model=${1:-$ESCAPEMENT_MODEL} attempt row agent aid sid run out tmp status text
    for attempt in 1 2; do
        row=$(ensure_model "$model")
        agent=$(create_agent "$row" "preempt-$(date +%s)-$RANDOM")
        aid=$(jq -r '.id' <<<"$agent")
        sid=$(jq -r '.session.id' <<<"$agent")
        echo "==> preempt / $model  agent=$aid session=$sid (attempt $attempt)"
        deliver_turn "$aid" "$long_prompt" >/dev/null
        run=$(wait_open_run "$sid" 15) || { echo "    no open run"; continue; }
        sleep 0.4
        out=$(api POST "/agents/$aid/deliver" "$(jq -nc --arg t "Stop. Reply with exactly: PREEMPT-OK" '{inject:"preempt", content:[{type:"text",text:$t}]}')")
        if ! jq -e '.delivery_id' >/dev/null 2>&1 <<<"$out"; then
            echo "    preempt refused (run ended first): $out"
            continue
        fi
        echo "    preempt accepted on run $run"
        tmp=$(mktemp)
        if ! wait_run "$sid" "$tmp" 300; then
            echo "    TIMEOUT" >&2
            rm -f "$tmp"
            continue
        fi
        status=$(run_status "$tmp")
        text=$(assistant_text "$tmp")
        interrupted=$(jq -rs '[.[] | select(.event.type == "assistant_finished" and .event.status == "interrupted")] | length' "$tmp")
        echo "    run.end: $status  interrupted_attempts: $interrupted"
        echo "    text: ${text:0:200}"
        rm -f "$tmp"
        if [[ "$status" == completed ]] && ((interrupted > 0)) \
            && jq -en --arg t "$text" '$t | contains("PREEMPT-OK")' >/dev/null; then
            echo "    OK"
            return 0
        fi
        echo "    preemption not observed; retrying"
    done
    return 1
}

# Rewind must truncate the journal and leave the session usable, without touching the model.
cmd_rewind() {
    local model=${1:-$ESCAPEMENT_MODEL} row agent aid sid tmp cut last events
    row=$(ensure_model "$model")
    agent=$(create_agent "$row" "rewind-$(date +%s)-$RANDOM")
    aid=$(jq -r '.id' <<<"$agent")
    sid=$(jq -r '.session.id' <<<"$agent")
    echo "==> rewind / $model  agent=$aid session=$sid"
    deliver_turn "$aid" "Reply with exactly: FIRST-OK" >/dev/null
    tmp=$(mktemp)
    wait_run "$sid" "$tmp" 120 || die "first turn timed out"
    rm -f "$tmp"
    wait_agent_idle "$aid" || die "agent never went idle"
    cut=$(api GET "/sessions/$sid/checkpoints" | jq -r '[.items[] | select(.kind == "turn")] | first | .seq // empty')
    [[ -n "$cut" ]] || die "no turn checkpoint"
    deliver_turn "$aid" "Reply with exactly: SECOND-OK" >/dev/null
    tmp=$(mktemp)
    wait_run "$sid" "$tmp" 120 || die "second turn timed out"
    rm -f "$tmp"
    wait_agent_idle "$aid" || die "agent never went idle"
    out=$(api POST "/sessions/$sid/rewind" "$(jq -nc --argjson s "$cut" '{to_seq:$s}')")
    jq -e --argjson s "$cut" '.last_seq == $s' >/dev/null <<<"$out" || die "rewind failed: $out"
    last=$(api GET "/sessions/$sid" | jq -r '.last_seq')
    [[ "$last" == "$cut" ]] || die "last_seq $last != $cut"
    events=$(api GET "/sessions/$sid/events?from_seq=0&limit=1000")
    jq -e '[.items[] | select(.kind == "run.start")] | length == 1' >/dev/null <<<"$events" \
        || die "rewind left more than one run"
    jq -e '[.items[] | select(.kind == "assistant.end") | (.event.text // "") | contains("SECOND-OK")] | any | not' >/dev/null <<<"$events" \
        || die "rewind kept the truncated turn"
    deliver_turn "$aid" "Reply with exactly: THIRD-OK" >/dev/null
    tmp=$(mktemp)
    wait_run "$sid" "$tmp" 120 $((cut + 1)) || die "post-rewind turn timed out"
    status=$(run_status "$tmp")
    text=$(assistant_text "$tmp")
    rm -f "$tmp"
    [[ "$status" == completed ]] || die "post-rewind run ended $status"
    jq -en --arg t "$text" '$t | contains("THIRD-OK")' >/dev/null || die "post-rewind reply missing"
    echo "    truncated to $cut and continued with THIRD-OK"
    echo "    OK"
}

# Only format 2 exists; a create request asking for 1 must be refused.
cmd_formats() {
    local health code
    health=$(api GET /health)
    jq -e '.supported_format_versions == [2]' >/dev/null <<<"$health" \
        || die "health advertises $health"
    code=$(curl -s -o /tmp/escapement-format.out -w '%{http_code}' \
        -X POST "$BASE/agents" \
        -H "authorization: Bearer $(token)" \
        -H 'content-type: application/json' \
        -d '{"name":"old","instructions":"x","provider_model":1,"format_version":1}')
    [[ "$code" == 400 ]] || die "format 1 create returned $code"
    rm -f /tmp/escapement-format.out
    echo "==> formats: supported [2], format 1 rejected with 400  OK"
}

# A client id makes POST /agents retry-safe: 201 once, then 200 with the same session.
cmd_idempotency() {
    local model=${1:-$ESCAPEMENT_MODEL} row body code sid1 sid2
    row=$(ensure_model "$model")
    body=$(jq -nc --argjson pm "$row" '{
        id: "ag_live_idem",
        name: "idem",
        instructions: "You are a smoke-test agent.",
        provider_model: $pm,
        code_mode: true
    }')
    rm -f /tmp/escapement-idem-1.json /tmp/escapement-idem-2.json
    if [[ -e /tmp/escapement-idem-1.json ]]; then
        die "stale /tmp/escapement-idem-1.json; remove it first"
    fi
    echo "==> idempotency / $model"
    code=$(curl -s -o /tmp/escapement-idem-1.json -w '%{http_code}' -X POST "$BASE/agents" \
        -H "authorization: Bearer $(token)" -H 'content-type: application/json' -d "$body")
    [[ "$code" == 201 ]] || die "first create returned $code"
    jq -e '.created == true' >/dev/null < /tmp/escapement-idem-1.json || die "created flag missing"
    sid1=$(jq -r '.session.id' < /tmp/escapement-idem-1.json)
    code=$(curl -s -o /tmp/escapement-idem-2.json -w '%{http_code}' -X POST "$BASE/agents" \
        -H "authorization: Bearer $(token)" -H 'content-type: application/json' -d "$body")
    [[ "$code" == 200 ]] || die "second create returned $code"
    jq -e '.created == false' >/dev/null < /tmp/escapement-idem-2.json || die "created flag not false"
    sid2=$(jq -r '.session.id' < /tmp/escapement-idem-2.json)
    [[ "$sid1" == "$sid2" ]] || die "session ids differ: $sid1 / $sid2"
    rm -f /tmp/escapement-idem-1.json /tmp/escapement-idem-2.json
    echo "    201 then 200, session $sid1  OK"
}

# Two creates with the same id race at the database: exactly one must be 201 and the
# other 200 with the same session. A 500 means the idempotency key is not race-safe.
cmd_race() {
    local attempts=${1:-3} model=${2:-$ESCAPEMENT_MODEL} row i id body codes sid1 sid2 p1 p2
    row=$(ensure_model "$model")
    echo "==> concurrent create / $model"
    for i in $(seq 1 "$attempts"); do
        id="ag_live_race_$$_$i"
        body=$(jq -nc --arg id "$id" --argjson pm "$row" \
            '{id:$id,name:"race",instructions:"You are a smoke-test agent.",provider_model:$pm,code_mode:true}')
        curl -s -o "/tmp/escapement-race-$i-1.json" -w '%{http_code}\n' -X POST "$BASE/agents" \
            -H "authorization: Bearer $(token)" -H 'content-type: application/json' -d "$body" \
            > "/tmp/escapement-race-$i-1.code" &
        p1=$!
        curl -s -o "/tmp/escapement-race-$i-2.json" -w '%{http_code}\n' -X POST "$BASE/agents" \
            -H "authorization: Bearer $(token)" -H 'content-type: application/json' -d "$body" \
            > "/tmp/escapement-race-$i-2.code" &
        p2=$!
        wait "$p1" "$p2"
        codes=$(cat "/tmp/escapement-race-$i-1.code" "/tmp/escapement-race-$i-2.code" | sort | tr '\n' ' ')
        [[ "$codes" == "200 201 " ]] || die "race $i codes: $codes"
        sid1=$(jq -r '.session.id' "/tmp/escapement-race-$i-1.json")
        sid2=$(jq -r '.session.id' "/tmp/escapement-race-$i-2.json")
        [[ "$sid1" == "$sid2" ]] || die "race $i sessions differ: $sid1 / $sid2"
        rm -f "/tmp/escapement-race-$i-1.json" "/tmp/escapement-race-$i-2.json" \
            "/tmp/escapement-race-$i-1.code" "/tmp/escapement-race-$i-2.code"
    done
    echo "    $attempts races: one 201 + one 200, same session  OK"
}

cmd_control() {
    local model failed=0
    for model in "$ESCAPEMENT_MODEL" "$ESCAPEMENT_MODEL_ALT"; do
        cmd_steer "$model" || failed=1
        cmd_preempt "$model" || failed=1
    done
    return "$failed"
}

cmd_matrix() {
    local model failed=0
    for model in "$ESCAPEMENT_MODEL" "$ESCAPEMENT_MODEL_ALT"; do
        cmd_smoke text "$model" || failed=1
        cmd_smoke tool "$model" || failed=1
    done
    return "$failed"
}

cmd_events() {
    local sid=$1 cursor=0 page
    while :; do
        page=$(api GET "/sessions/$sid/events?from_seq=$cursor&limit=200")
        jq -r '.items[]? | "\(.seq)\t\(.kind)\t\(.event.type // "")\t\(.event.status // .event.finish // "")"' <<<"$page"
        local next
        next=$(jq -r '.next_seq // empty' <<<"$page")
        [[ -z "$next" || "$next" == "$cursor" ]] && break
        cursor=$next
    done
}

cmd_logs() { tail -n 100 -f "$LOG_FILE"; }

case "${1:-}" in
    up) cmd_up ;;
    down) cmd_down ;;
    reset) cmd_reset ;;
    smoke) shift; cmd_smoke "$@" ;;
    matrix) cmd_matrix ;;
    steer) shift; cmd_steer "$@" ;;
    preempt) shift; cmd_preempt "$@" ;;
    control) cmd_control ;;
    rewind) shift; cmd_rewind "$@" ;;
    formats) cmd_formats ;;
    idempotency) shift; cmd_idempotency "$@" ;;
    race) shift; cmd_race "$@" ;;
    events) shift; [[ $# -eq 1 ]] || die "usage: $0 events <session_id>"; cmd_events "$1" ;;
    logs) cmd_logs ;;
    *)
        sed -n '2,17p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
        exit 1
        ;;
esac
