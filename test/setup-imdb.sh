#!/bin/bash
set -euo pipefail

# Script to download and load IMDB non-commercial datasets into PostgreSQL

SOURCE_USER=${SOURCE_USER:-postgres}
SOURCE_PASS=${SOURCE_PASS:-test}
SOURCE_HOST=${SOURCE_HOST:-localhost}
SOURCE_PORT=${SOURCE_PORT:-5432}
SOURCE_DB=${SOURCE_DB:-dvdrental}

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DATA_DIR="${DIR}/datasets/imdb"

mkdir -p "$DATA_DIR"
cd "$DATA_DIR"

# Helper function to download with retries and resume
download_file() {
    local url=$1
    local file=$2
    local retries=5
    local count=0
    while [ $count -lt $retries ]; do
        if curl -C - -O "$url"; then
            return 0
        fi
        count=$((count + 1))
        echo "[WARN]  Download failed, retrying ($count/$retries) in 5s..."
        sleep 5
    done
    return 1
}

echo "[INFO]  Downloading IMDB datasets (this might take a minute)..."

if [ ! -f "title.basics.tsv.gz" ]; then
    download_file "https://datasets.imdbws.com/title.basics.tsv.gz" "title.basics.tsv.gz"
fi
if [ ! -f "name.basics.tsv.gz" ]; then
    download_file "https://datasets.imdbws.com/name.basics.tsv.gz" "name.basics.tsv.gz"
fi

echo "[INFO]  Unzipping datasets..."
gunzip -fk title.basics.tsv.gz || true
gunzip -fk name.basics.tsv.gz || true

echo "[INFO]  Creating IMDB tables in pg-source..."

export PGPASSWORD="$SOURCE_PASS"

psql -h "$SOURCE_HOST" -p "$SOURCE_PORT" -U "$SOURCE_USER" -d "$SOURCE_DB" <<'EOF'
DROP TABLE IF EXISTS title_basics CASCADE;
DROP TABLE IF EXISTS name_basics CASCADE;

CREATE TABLE title_basics (
    tconst TEXT PRIMARY KEY,
    titleType TEXT,
    primaryTitle TEXT,
    originalTitle TEXT,
    isAdult BOOLEAN,
    startYear TEXT,
    endYear TEXT,
    runtimeMinutes TEXT,
    genres TEXT
);

CREATE TABLE name_basics (
    nconst TEXT PRIMARY KEY,
    primaryName TEXT,
    birthYear TEXT,
    deathYear TEXT,
    primaryProfession TEXT,
    knownForTitles TEXT
);
EOF

echo "[INFO]  Loading IMDB datasets via COPY..."

psql -h "$SOURCE_HOST" -p "$SOURCE_PORT" -U "$SOURCE_USER" -d "$SOURCE_DB" -c "\copy title_basics FROM 'title.basics.tsv' WITH (FORMAT csv, HEADER true, DELIMITER E'\t', QUOTE E'\b', NULL '\N');"
psql -h "$SOURCE_HOST" -p "$SOURCE_PORT" -U "$SOURCE_USER" -d "$SOURCE_DB" -c "\copy name_basics FROM 'name.basics.tsv' WITH (FORMAT csv, HEADER true, DELIMITER E'\t', QUOTE E'\b', NULL '\N');"

echo "[INFO]  IMDB datasets loaded successfully."
