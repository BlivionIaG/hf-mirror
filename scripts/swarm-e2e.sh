#!/usr/bin/env bash
#
# Reproducible multi-instance (multi-process) end-to-end test for the P2P swarm.
#
# Spins up, on localhost, a master mirror plus two peer daemons as SEPARATE
# processes (closer to a real deployment than the in-process integration tests),
# then verifies:
#   1. multi-peer download  - a downloader pulls shards from BOTH peers and the
#                             master seed is fully offloaded (0 chunks),
#   2. integrity            - the reassembled file matches the original byte-for-byte,
#   3. resume               - re-running fetches nothing (all chunks already present),
#   4. partial-have API     - each peer reports the chunks it holds,
#   5. catalog + search     - the mirror lists what it has and local-first search works.
#
# It is fully offline and deterministic: the master cache is seeded with a
# generated file (regen_from_upstream = false), so no network is required.
#
# Usage:
#   scripts/swarm-e2e.sh
#
# Environment overrides:
#   BIN=/path/to/hf-mirror   use a prebuilt binary (default: cargo build --> debug)
#   FILE_SIZE=1048576        seeded file size in bytes (default 1 MiB)
#   CHUNK_SIZE=65536         swarm chunk size in bytes (default 64 KiB -> 16 chunks)
#   KEEP=1                   keep the temp workdir and leave processes running
#
set -euo pipefail

REPO="org/model"
FILE="weights.bin"
FILE_SIZE="${FILE_SIZE:-1048576}"
CHUNK_SIZE="${CHUNK_SIZE:-65536}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

log()  { printf '\n=== %s ===\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
check() { # check <description> <actual> <expected>
  if [[ "$2" == "$3" ]]; then
    printf 'PASS: %s (%s)\n' "$1" "$2"
  else
    fail "$1: expected [$3], got [$2]"
  fi
}

free_port() {
  python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'
}

wait_http() { # wait_http <url> <what>
  for _ in $(seq 1 50); do
    if curl -fsS -o /dev/null "$1" 2>/dev/null; then return 0; fi
    sleep 0.2
  done
  fail "timed out waiting for $2 ($1)"
}

# ---------------------------------------------------------------------------
# Build (unless a binary was provided)
# ---------------------------------------------------------------------------
if [[ -z "${BIN:-}" ]]; then
  log "Building hf-mirror (debug)"
  ( cd "$ROOT" && cargo build ) >/dev/null
  BIN="$ROOT/target/debug/hf-mirror"
fi
[[ -x "$BIN" ]] || fail "binary not found/executable: $BIN"

WORKDIR="$(mktemp -d)"
declare -a PIDS=()
cleanup() {
  [[ "${KEEP:-0}" == "1" ]] && { echo "KEEP=1: leaving $WORKDIR and processes running"; return; }
  for pid in "${PIDS[@]:-}"; do [[ -n "$pid" ]] && kill "$pid" 2>/dev/null || true; done
  rm -rf "$WORKDIR"
}
trap cleanup EXIT

expected_chunks=$(( (FILE_SIZE + CHUNK_SIZE - 1) / CHUNK_SIZE ))

MASTER_PORT="$(free_port)"
PEERA_PORT="$(free_port)"
PEERC_PORT="$(free_port)"
MASTER="http://127.0.0.1:${MASTER_PORT}"
PEERA="http://127.0.0.1:${PEERA_PORT}"
PEERC="http://127.0.0.1:${PEERC_PORT}"

log "Config: file=${FILE_SIZE}B chunk=${CHUNK_SIZE}B chunks=${expected_chunks} master=${MASTER_PORT} peerA=${PEERA_PORT} peerC=${PEERC_PORT}"

# ---------------------------------------------------------------------------
# Seed the master cache with a deterministic file (hf-hub layout), offline.
# ---------------------------------------------------------------------------
CACHE="$WORKDIR/master-cache"
REPO_DIR="$CACHE/models--org--model"
mkdir -p "$REPO_DIR/snapshots/main" "$REPO_DIR/refs"
python3 -c "import sys; sys.stdout.buffer.write(bytes(i % 256 for i in range(${FILE_SIZE})))" \
  > "$REPO_DIR/snapshots/main/$FILE"
printf 'main' > "$REPO_DIR/refs/main"
cp "$REPO_DIR/snapshots/main/$FILE" "$WORKDIR/original.bin"

cat > "$WORKDIR/master.toml" <<EOF
listen = "127.0.0.1:${MASTER_PORT}"
cache_dir = "${CACHE}"
upstream = "https://huggingface.co"
passthrough = false

[access]
whitelist = []
blacklist = []

[swarm]
enabled = true
chunk_size = ${CHUNK_SIZE}
regen_from_upstream = false
EOF

# ---------------------------------------------------------------------------
# Start the master, then seed two peers and run their daemons.
# ---------------------------------------------------------------------------
log "Starting master"
RUST_LOG=warn "$BIN" serve --config "$WORKDIR/master.toml" >"$WORKDIR/master.log" 2>&1 &
PIDS+=($!)
wait_http "$MASTER/health" "master"

log "Peer A downloads the full file from the master, then serves it"
"$BIN" client get --master "$MASTER" --repo "$REPO" --file "$FILE" --store "$WORKDIR/store_a" >/dev/null
RUST_LOG=warn "$BIN" client daemon --listen "127.0.0.1:${PEERA_PORT}" --advertise "$PEERA" \
  --master "$MASTER" --store "$WORKDIR/store_a" >"$WORKDIR/peer_a.log" 2>&1 &
PIDS+=($!)
wait_http "$PEERA/health" "peer A"

log "Peer C downloads (prefers peer A), then serves it"
"$BIN" client get --master "$MASTER" --repo "$REPO" --file "$FILE" --store "$WORKDIR/store_c" >/dev/null
RUST_LOG=warn "$BIN" client daemon --listen "127.0.0.1:${PEERC_PORT}" --advertise "$PEERC" \
  --master "$MASTER" --store "$WORKDIR/store_c" >"$WORKDIR/peer_c.log" 2>&1 &
PIDS+=($!)
wait_http "$PEERC/health" "peer C"

# Wait until the tracker knows about both peers (daemons announce on startup).
peers_url="$MASTER/_swarm/peers?repo=${REPO}&file=${FILE}"
for _ in $(seq 1 50); do
  npeers="$(curl -fsS "$peers_url" | jq 'length')"
  [[ "$npeers" == "2" ]] && break
  sleep 0.2
done
check "tracker sees both peers" "${npeers:-0}" "2"

# ---------------------------------------------------------------------------
# 1. Multi-peer download with the master offloaded.
# ---------------------------------------------------------------------------
log "Downloader B fetches from the swarm"
STATS="$("$BIN" client get --json --master "$MASTER" --repo "$REPO" --file "$FILE" \
  --store "$WORKDIR/store_b" --out "$WORKDIR/out_b.bin" 2>/dev/null)"
echo "stats: $STATS"

total="$(echo "$STATS"       | jq '.total_chunks')"
from_master="$(echo "$STATS" | jq '.per_source.master // 0')"
peer_srcs="$(echo "$STATS"   | jq '[.per_source | to_entries[] | select(.key != "master")] | length')"
peer_sum="$(echo "$STATS"    | jq '[.per_source | to_entries[] | select(.key != "master") | .value] | add // 0')"

check "total chunks" "$total" "$expected_chunks"
check "master offloaded (0 chunks)" "$from_master" "0"
check "both peers contributed" "$peer_srcs" "2"
check "peers served every chunk" "$peer_sum" "$expected_chunks"

# ---------------------------------------------------------------------------
# 2. Integrity.
# ---------------------------------------------------------------------------
log "Integrity check"
if cmp -s "$WORKDIR/out_b.bin" "$WORKDIR/original.bin"; then
  echo "PASS: reassembled file is byte-for-byte identical"
else
  fail "reassembled file differs from original"
fi

# ---------------------------------------------------------------------------
# 3. Resume: nothing should be re-fetched.
# ---------------------------------------------------------------------------
log "Resume check (re-run the same download)"
STATS2="$("$BIN" client get --json --master "$MASTER" --repo "$REPO" --file "$FILE" \
  --store "$WORKDIR/store_b" 2>/dev/null)"
echo "stats: $STATS2"
already="$(echo "$STATS2" | jq '.already_present')"
refetched="$(echo "$STATS2" | jq '[.per_source | to_entries[] | .value] | add // 0')"
check "all chunks already present" "$already" "$expected_chunks"
check "nothing re-fetched" "$refetched" "0"

# ---------------------------------------------------------------------------
# 4. Partial-have API.
# ---------------------------------------------------------------------------
log "Partial-have API"
have_a="$(curl -fsS "$PEERA/_swarm/have?repo=${REPO}&file=${FILE}" | jq 'length')"
check "peer A reports its held chunks" "$have_a" "$expected_chunks"

# ---------------------------------------------------------------------------
# 5. Catalog + local-first search.
# ---------------------------------------------------------------------------
log "Catalog + search"
catalog_hit="$("$BIN" client catalog --master "$MASTER" 2>/dev/null | grep -c "$REPO" || true)"
check "catalog lists the repo" "$catalog_hit" "1"

search_hit="$("$BIN" client search --master "$MASTER" --query model --local-only 2>/dev/null | grep -c "^${REPO}$" || true)"
check "local-first search finds the repo" "$search_hit" "1"

printf '\n=========================================\n'
printf 'ALL CHECKS PASSED\n'
printf '=========================================\n'
