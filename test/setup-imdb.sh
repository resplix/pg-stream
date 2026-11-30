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

# Download to a partial file, resume interrupted transfers, and only promote a
# file into the cache once gzip has validated the complete stream.
download_file() {
    local url="$1"
    local file="$2"
    local partial="${file}.part"
    local retries=5
    local attempt

    if [[ -f "$file" ]] && gzip -t "$file" >/dev/null 2>&1; then
        echo "[INFO]  Cached dataset is valid: $file"
        return 0
    fi
    rm -f "$file"

    for ((attempt = 1; attempt <= retries; attempt++)); do
        if curl --fail --location --continue-at - --output "$partial" "$url"; then
            if gzip -t "$partial"; then
                mv "$partial" "$file"
                return 0
            fi
            echo "[WARN]  Download is not a complete gzip file; restarting it."
            rm -f "$partial"
        else
            echo "[WARN]  Download failed, retrying ($attempt/$retries) in 5s..."
            if (( attempt == retries )); then
                return 1
            fi
            sleep 5
        fi
        if (( attempt == retries )); then
            return 1
        fi
    done
}

echo "[INFO]  Downloading IMDB datasets (this might take a minute)..."

download_file "https://datasets.imdbws.com/title.basics.tsv.gz" "title.basics.tsv.gz"
download_file "https://datasets.imdbws.com/name.basics.tsv.gz" "name.basics.tsv.gz"

echo "[INFO]  Unzipping datasets..."
gzip -t title.basics.tsv.gz
gzip -t name.basics.tsv.gz
gunzip -kf title.basics.tsv.gz
gunzip -kf name.basics.tsv.gz
[[ -s title.basics.tsv && -s name.basics.tsv ]] || {
    echo "[ERROR]  Extracted IMDB dataset file is missing or empty." >&2
    exit 1
}

echo "[INFO]  Creating IMDB tables in pg-source..."

export PGPASSWORD="$SOURCE_PASS"

psql -X -v ON_ERROR_STOP=1 -h "$SOURCE_HOST" -p "$SOURCE_PORT" -U "$SOURCE_USER" -d "$SOURCE_DB" <<'EOF'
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

psql -X -v ON_ERROR_STOP=1 -h "$SOURCE_HOST" -p "$SOURCE_PORT" -U "$SOURCE_USER" -d "$SOURCE_DB" -c "\\copy title_basics FROM 'title.basics.tsv' WITH (FORMAT csv, HEADER true, DELIMITER E'\\t', QUOTE E'\\b', NULL '\\N');"
psql -X -v ON_ERROR_STOP=1 -h "$SOURCE_HOST" -p "$SOURCE_PORT" -U "$SOURCE_USER" -d "$SOURCE_DB" -c "\\copy name_basics FROM 'name.basics.tsv' WITH (FORMAT csv, HEADER true, DELIMITER E'\\t', QUOTE E'\\b', NULL '\\N');"

echo "[INFO]  IMDB datasets loaded successfully."
