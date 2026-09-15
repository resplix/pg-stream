#!/usr/bin/env bash
# setup-dvdrental.sh — download and load the dvdrental sample dataset into pg-source.
#
# Run this once after 'docker compose up -d' and before running migration tests.
#
# Requirements:
#   - curl
#   - unzip
#   - pg_restore (part of postgresql-client)
#   - Docker container "pg-source" running and healthy

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DATASETS_DIR="$SCRIPT_DIR/datasets"
ZIP_URL="https://www.postgresqltutorial.com/wp-content/uploads/2019/05/dvdrental.zip"
ZIP_FILE="$DATASETS_DIR/dvdrental.zip"
TAR_FILE="$DATASETS_DIR/dvdrental.tar"

SOURCE_HOST="${PGHOST:-localhost}"
SOURCE_PORT="${PGPORT:-5432}"
SOURCE_USER="${PGUSER:-postgres}"
SOURCE_PASS="${PGPASSWORD:-test}"
SOURCE_DB="dvdrental"

info()  { echo "[INFO]  $*"; }
error() { echo "[ERROR] $*" >&2; exit 1; }

# ─── Download ────────────────────────────────────────────────────────────────
mkdir -p "$DATASETS_DIR"

if [[ -f "$TAR_FILE" ]]; then
  info "dvdrental.tar already exists, skipping download."
else
  info "Downloading dvdrental dataset..."
  curl -fsSL "$ZIP_URL" -o "$ZIP_FILE" || error "Download failed. Check your internet connection."
  unzip -o "$ZIP_FILE" -d "$DATASETS_DIR"
  rm -f "$ZIP_FILE"
  [[ -f "$TAR_FILE" ]] || error "Expected $TAR_FILE after extraction."
  info "Dataset downloaded and extracted."
fi

# ─── Wait for pg-source to be ready ─────────────────────────────────────────
info "Waiting for pg-source to be ready..."
for i in $(seq 1 30); do
  if PGPASSWORD="$SOURCE_PASS" pg_isready -h "$SOURCE_HOST" -p "$SOURCE_PORT" -U "$SOURCE_USER" -d "$SOURCE_DB" -q; then
    break
  fi
  sleep 2
  if [[ $i -eq 30 ]]; then
    error "pg-source did not become ready after 60 seconds."
  fi
done
info "pg-source is ready."

# ─── Load dvdrental into pg-source ──────────────────────────────────────────
info "Restoring dvdrental into $SOURCE_DB..."
PGPASSWORD="$SOURCE_PASS" pg_restore \
  -h "$SOURCE_HOST" \
  -p "$SOURCE_PORT" \
  -U "$SOURCE_USER" \
  -d "$SOURCE_DB" \
  --no-owner \
  --no-acl \
  -v \
  "$TAR_FILE" 2>&1 | grep -v "^pg_restore:" | tail -20

info "dvdrental loaded into pg-source."

# ─── Create publication for WAL streaming tests ──────────────────────────────
info "Creating publication dvdrental_pub on pg-source..."
PGPASSWORD="$SOURCE_PASS" psql \
  -h "$SOURCE_HOST" \
  -p "$SOURCE_PORT" \
  -U "$SOURCE_USER" \
  -d "$SOURCE_DB" \
  -c "CREATE PUBLICATION dvdrental_pub FOR ALL TABLES;" 2>/dev/null || \
  info "(publication already exists, skipping)"

# ─── Mirror schema on pg-target ──────────────────────────────────────────────
TARGET_HOST="${SOURCE_HOST}"
TARGET_PORT="5433"

info "Mirroring schema to pg-target..."
PGPASSWORD="$SOURCE_PASS" pg_dump \
  -h "$SOURCE_HOST" \
  -p "$SOURCE_PORT" \
  -U "$SOURCE_USER" \
  -d "$SOURCE_DB" \
  --schema-only \
  --no-owner \
  --no-acl | \
PGPASSWORD="$SOURCE_PASS" psql \
  -h "$TARGET_HOST" \
  -p "$TARGET_PORT" \
  -U "$SOURCE_USER" \
  -d "$SOURCE_DB" \
  -q

info "Schema mirrored to pg-target."
info ""
info "Setup complete. Run the migration with:"
info "  go run ./cmd/pg-stream migrate \\"
info "    --source 'postgres://postgres:test@localhost:5432/dvdrental' \\"
info "    --target 'postgres://postgres:test@localhost:5433/dvdrental' \\"
info "    --shards 10"
