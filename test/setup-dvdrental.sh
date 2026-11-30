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
TAR_URL="https://raw.githubusercontent.com/robconery/dvdrental/master/dvdrental.tar"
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
  curl -fsSL "$TAR_URL" -o "$TAR_FILE" || error "Download failed. Check your internet connection."
  [[ -f "$TAR_FILE" ]] || error "Expected $TAR_FILE after download."
  info "Dataset downloaded."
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
docker exec -e PGPASSWORD="$SOURCE_PASS" pg-source psql \
  -h localhost \
  -p 5432 \
  -U "$SOURCE_USER" \
  -d "$SOURCE_DB" \
  -X -v ON_ERROR_STOP=1 \
  -c "DROP SCHEMA IF EXISTS public CASCADE;"

DVDRental_RESTORE_FILE="/tmp/pg-stream-dvdrental-$$.tar"
docker cp "$TAR_FILE" "pg-source:$DVDRental_RESTORE_FILE"
cleanup_restore_archive() {
  docker exec pg-source rm -f "$DVDRental_RESTORE_FILE" >/dev/null 2>&1 || true
}
trap cleanup_restore_archive EXIT
docker exec -e PGPASSWORD="$SOURCE_PASS" pg-source pg_restore \
  -h localhost \
  -p 5432 \
  -U "$SOURCE_USER" \
  -d "$SOURCE_DB" \
  --single-transaction \
  --exit-on-error \
  --no-owner \
  --no-acl \
  "$DVDRental_RESTORE_FILE"
cleanup_restore_archive
trap - EXIT

info "dvdrental loaded into pg-source."

# ─── Create publication for WAL streaming tests ──────────────────────────────
info "Creating publication dvdrental_pub on pg-source..."
PUBLICATION_EXISTS=$(PGPASSWORD="$SOURCE_PASS" psql \
  -h "$SOURCE_HOST" \
  -p "$SOURCE_PORT" \
  -U "$SOURCE_USER" \
  -d "$SOURCE_DB" \
  -X -v ON_ERROR_STOP=1 -tAq \
  -c "SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname='dvdrental_pub');")
if [[ "$PUBLICATION_EXISTS" == "t" ]]; then
  info "Publication already exists, reusing it."
else
  PGPASSWORD="$SOURCE_PASS" psql \
    -h "$SOURCE_HOST" \
    -p "$SOURCE_PORT" \
    -U "$SOURCE_USER" \
    -d "$SOURCE_DB" \
    -X -v ON_ERROR_STOP=1 \
    -c "CREATE PUBLICATION dvdrental_pub FOR ALL TABLES;"
fi

# ─── Mirror schema on pg-target ──────────────────────────────────────────────
TARGET_HOST="${SOURCE_HOST}"
TARGET_PORT="5433"

info "Mirroring schema to pg-target..."
PGPASSWORD="$SOURCE_PASS" psql \
  -h "$TARGET_HOST" \
  -p "$TARGET_PORT" \
  -U "$SOURCE_USER" \
  -d "$SOURCE_DB" \
  -X -v ON_ERROR_STOP=1 \
  -c "DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public; GRANT ALL ON SCHEMA public TO postgres; GRANT ALL ON SCHEMA public TO public;"

docker exec -e PGPASSWORD="$SOURCE_PASS" pg-source pg_dump \
  -h localhost \
  -p 5432 \
  -U "$SOURCE_USER" \
  -d "$SOURCE_DB" \
  --schema-only \
  --no-publications \
  --no-owner \
  --no-acl | \
PGPASSWORD="$SOURCE_PASS" psql \
  -h "$TARGET_HOST" \
  -p "$TARGET_PORT" \
  -U "$SOURCE_USER" \
  -d "$SOURCE_DB" \
  -X -v ON_ERROR_STOP=1 -q

info "Schema mirrored to pg-target."
info ""
info "Setup complete. Run the migration with:"
info "  go run ./cmd/pg-stream migrate \\"
info "    --source 'postgres://postgres:test@localhost:5432/dvdrental' \\"
info "    --target 'postgres://postgres:test@localhost:5433/dvdrental' \\"
info "    --shards 10"
