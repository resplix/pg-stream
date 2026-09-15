#!/usr/bin/env bash
# test-migration.sh — end-to-end migration validation test.
#
# Prerequisites:
#   1. docker compose up -d  (from repo root or docker/ directory)
#   2. bash test/setup-dvdrental.sh
#   3. go build ./cmd/pg-stream (from go/ directory)
#
# The test performs:
#   1. Full migration (source → target) with 10 shards
#   2. Row count and checksum verification
#   3. Checkpoint resumption test (kill mid-migration, restart)
#
# Exit code: 0 if all checks pass, 1 if any fails.

set -euo pipefail

SRC_DSN="postgres://postgres:test@localhost:5432/dvdrental"
DST_DSN="postgres://postgres:test@localhost:5433/dvdrental"
CHECKPOINT_DIR="./checkpoints_test"
BINARY="${1:-./pg-stream}"
PASS=0
FAIL=0

info()  { echo "  [INFO]  $*"; }
ok()    { echo "  ✓ $*"; PASS=$((PASS+1)); }
fail()  { echo "  ✗ $*"; FAIL=$((FAIL+1)); }
header(){ echo ""; echo "── $* ──────────────────────────────────"; }

cleanup() {
  rm -rf "$CHECKPOINT_DIR"
}
trap cleanup EXIT

# ─── 1. Full migration ────────────────────────────────────────────────────────
header "Test 1: Full migration (10 shards)"
rm -rf "$CHECKPOINT_DIR"

"$BINARY" migrate \
  --source "$SRC_DSN" \
  --target "$DST_DSN" \
  --shards 10 \
  --workers 4 \
  --checkpoint-dir "$CHECKPOINT_DIR" 2>&1 | tail -5

# ─── 2. Verify row counts and checksums ──────────────────────────────────────
header "Test 2: Verify row counts and checksums"
VERIFY_OUTPUT=$("$BINARY" verify --source "$SRC_DSN" --target "$DST_DSN" 2>&1)
echo "$VERIFY_OUTPUT"

if echo "$VERIFY_OUTPUT" | grep -q "✗"; then
  fail "Verification failed — mismatched rows or checksums"
else
  ok "All tables: row counts and checksums match"
fi

# ─── 3. Checkpoint resumption ─────────────────────────────────────────────────
header "Test 3: Checkpoint resumption (crash recovery)"

# Clear target data to simulate a fresh run.
PGPASSWORD=test psql -h localhost -p 5433 -U postgres -d dvdrental \
  -c "DO \$\$ DECLARE tbl text; BEGIN FOR tbl IN SELECT tablename FROM pg_tables WHERE schemaname='public' LOOP EXECUTE 'TRUNCATE ' || tbl || ' CASCADE'; END LOOP; END \$\$;" -q

rm -rf "$CHECKPOINT_DIR"

# Run migration in background and kill it after 3 seconds.
"$BINARY" migrate \
  --source "$SRC_DSN" \
  --target "$DST_DSN" \
  --shards 10 \
  --checkpoint-dir "$CHECKPOINT_DIR" &
MIGRATE_PID=$!
sleep 3
kill "$MIGRATE_PID" 2>/dev/null || true
wait "$MIGRATE_PID" 2>/dev/null || true

CHECKPOINT_COUNT=$(find "$CHECKPOINT_DIR" -name "*.json" 2>/dev/null | wc -l)
info "Checkpoint files saved before kill: $CHECKPOINT_COUNT"

if [[ "$CHECKPOINT_COUNT" -gt 0 ]]; then
  ok "Checkpoint files were saved before crash"
else
  fail "No checkpoint files found after kill — checkpoint persistence broken"
fi

# Resume migration.
info "Resuming migration from checkpoints..."
"$BINARY" migrate \
  --source "$SRC_DSN" \
  --target "$DST_DSN" \
  --shards 10 \
  --checkpoint-dir "$CHECKPOINT_DIR" 2>&1 | tail -3

# Verify post-resume.
VERIFY2=$("$BINARY" verify --source "$SRC_DSN" --target "$DST_DSN" 2>&1)
if echo "$VERIFY2" | grep -q "✗"; then
  fail "Verification after resumption failed"
else
  ok "Resumption complete — all tables verified (no duplicates, no missing rows)"
fi

# ─── Summary ─────────────────────────────────────────────────────────────────
echo ""
echo "════════════════════════════════════════"
echo "  PASS: $PASS   FAIL: $FAIL"
echo "════════════════════════════════════════"

[[ "$FAIL" -eq 0 ]] && exit 0 || exit 1
