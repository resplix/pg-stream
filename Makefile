# Makefile

.PHONY: help test-all test-t0 test-t1 test-t2 test-t3 test-t4 test-t5 test-fault clean dataset db-start db-stop db-reset build build-rust migrate migrate-rust verify verify-rust wal-stream wal-stream-rust wal-export backup-stream backup-job backup-transfer backup-relay test-recovery sql-count sql-verify-all sql-verify-dvdrental sql-verify-pgbench sql-verify-imdb sql-verify-tpch

help:
	@echo "Available commands:"
	@echo "  make test-all          - Run all test phases (T0-T4)"
	@echo "  make test-t0           - T0: Embedded chaotic commerce ledger (4MB)"
	@echo "  make test-t1           - T1: pgbench scale 10"
	@echo "  make test-t2           - T2: pgbench workload + physical WAL capture"
	@echo "  make test-t3           - T3: Wide-blob / TOAST overflow profile (32MB)"
	@echo "  make test-t4           - T4: Skewed hot-partition profile (64MB * scale)"
	@echo "  make test-fault        - T5: Midstream fault-harness proxy outage + SIGKILL recovery"
	@echo "  make db-start          - Start all PostgreSQL containers"
	@echo "  make db-stop           - Stop all containers"
	@echo "  make db-reset          - Stop and delete all volumes"
	@echo "  make dataset           - Seed embedded chaotic ledger via parallel COPY (SEED_SIZE=16MB)"
	@echo "  make build-rust             - Build pg-stream binary"
	@echo "  make migrate           - Copy rows to the target with resumable batch receipts"
	@echo "  make verify            - Compare source and target row counts and checksums"
	@echo "  make wal-stream        - Capture physical WAL (WAL_RESUME=1 to restart)"
	@echo "  make wal-export        - Export complete PostgreSQL WAL segments"
	@echo "  make backup-stream     - Stream a base backup into a new directory"
	@echo "  make backup-job        - Acquire a base backup and its required WAL"
	@echo "  make backup-transfer   - Transfer a saved backup file (BACKUP_RESUME=1 to restart)"
	@echo "  make backup-relay      - Transfer a saved backup through bounded WAL spools"
	@echo "  make test-recovery     - Run the disposable PostgreSQL recovery campaign"
	@echo "  make sql-verify-all    - Side-by-side SQL row count: ALL tables"
	@echo "  make sql-verify-dvdrental  - SQL verify dvdrental tables only"
	@echo "  make sql-verify-pgbench    - SQL verify pgbench tables only"
	@echo "  make sql-verify-imdb       - SQL verify IMDB tables only"
	@echo "  make sql-verify-tpch       - SQL verify TPC-H tables only"
	@echo "  make sql-count         - Print row counts from target DB"
# 	@echo "  make clean             - Clean checkpoints and temp files"

# Database management
db-start:
	docker compose -f docker/docker-compose.yml up -d
	@echo "Waiting for PostgreSQL to be ready..."
	@sleep 10
	@docker compose -f docker/docker-compose.yml ps

db-stop:
	docker compose -f docker/docker-compose.yml down

db-reset:
	docker compose -f docker/docker-compose.yml down -v
	@echo "All volumes deleted"

SEED_SIZE ?= 16MB
SEED_PROFILE ?= ledger

dataset:
	$(PG_STREAM) seed \
		--target "$${SOURCE_DSN:-postgres://postgres:test@localhost:5432/dvdrental}" \
		--size "$(SEED_SIZE)" --profile "$(SEED_PROFILE)" --workers "$(WORKERS)" --reset

# Test phases
test-all: build-rust db-start
	cargo run --manifest-path rust/Cargo.toml --bin test-harness -- --phase all

test-t0: build-rust db-start
	cargo run --manifest-path rust/Cargo.toml --bin test-harness -- --phase t0

test-t1: build-rust db-start
	cargo run --manifest-path rust/Cargo.toml --bin test-harness -- --phase t1

test-t2: build-rust db-start
	cargo run --manifest-path rust/Cargo.toml --bin test-harness -- --phase t2

test-t3: build-rust db-start
	cargo run --manifest-path rust/Cargo.toml --bin test-harness -- --phase t3

test-t4: build-rust db-start
	cargo run --manifest-path rust/Cargo.toml --bin test-harness -- --phase t4

test-t5 test-fault: build-rust db-start
	cargo run --manifest-path rust/Cargo.toml --bin test-harness -- --phase fault

build: build-rust
migrate: migrate-rust
verify: verify-rust
wal-stream: wal-stream-rust

build-rust:
	cd rust && cargo build --release -p pg-stream-cli -p pg-stream-tests
	cp rust/target/release/pg-stream rust/pg-stream 2>/dev/null || copy rust\target\release\pg-stream.exe rust\pg-stream.exe 2>nul || true

# Override PG_STREAM_BIN to run a prebuilt CLI. The default uses this checkout.
PG_STREAM_BIN ?=
PG_STREAM = $(if $(strip $(PG_STREAM_BIN)),"$$PG_STREAM_BIN",cargo run --locked --manifest-path rust/Cargo.toml -p pg-stream-cli --)

SOURCE_DSN ?=
TARGET_DSN ?= postgres://postgres:test@localhost:5433/dvdrental
SCHEMA ?= public
SHARDS ?= 10
WORKERS ?= 0
BATCH_BLOCKS ?= 100
CHECKPOINT_DIR ?= ./checkpoints
MIGRATION_ID ?=

WAL_SLOT ?= pg_stream_physical
WAL_STATE_DIR ?= ./checkpoints/physical-wal
WAL_START_LSN ?=
WAL_UNTIL_LSN ?=
WAL_SEGMENT_SIZE ?=
WAL_OUTPUT_DIR ?=
WAL_RESUME ?= 0

BACKUP_HOST ?= localhost
BACKUP_PORT ?= 5432
BACKUP_USER ?= postgres
BACKUP_OUTPUT_DIR ?=
BACKUP_FAST_CHECKPOINT ?= 0
BACKUP_SOURCE ?=
BACKUP_STATE_DIR ?= ./checkpoints/base-backup-transfer
BACKUP_OUTPUT ?=
BACKUP_RESUME ?= 0
BACKUP_RELAY_STATE_DIR ?= ./checkpoints/base-backup-relay
BACKUP_DESTINATION_STATE_DIR ?= ./checkpoints/base-backup-destination
FAULT_PROXY ?=

export PG_STREAM_BIN SOURCE_DSN TARGET_DSN SCHEMA SHARDS WORKERS BATCH_BLOCKS CHECKPOINT_DIR MIGRATION_ID
export WAL_SLOT WAL_STATE_DIR WAL_START_LSN WAL_UNTIL_LSN WAL_SEGMENT_SIZE WAL_OUTPUT_DIR WAL_RESUME
export BACKUP_HOST BACKUP_PORT BACKUP_USER BACKUP_OUTPUT_DIR BACKUP_FAST_CHECKPOINT
export BACKUP_SOURCE BACKUP_STATE_DIR BACKUP_OUTPUT BACKUP_RESUME FAULT_PROXY
export BACKUP_RELAY_STATE_DIR BACKUP_DESTINATION_STATE_DIR

verify-rust:
	@$(PG_STREAM) verify \
		--source "$${SOURCE_DSN:-postgres://postgres:test@localhost:5432/dvdrental}" \
		--target "$$TARGET_DSN" --schema "$$SCHEMA"

migrate-rust:
	@set --; \
	if [ -n "$$MIGRATION_ID" ]; then set -- --migration-id "$$MIGRATION_ID"; fi; \
	$(PG_STREAM) migrate \
		--source "$${SOURCE_DSN:-postgres://postgres:test@localhost:5432/dvdrental}" \
		--target "$$TARGET_DSN" --schema "$$SCHEMA" --shards "$$SHARDS" \
		--workers "$$WORKERS" --batch-blocks "$$BATCH_BLOCKS" --checkpoint-dir "$$CHECKPOINT_DIR" "$$@"

wal-stream-rust:
	@case "$$WAL_RESUME" in \
		0) test -n "$$WAL_START_LSN" || { echo 'Set WAL_START_LSN for a new capture.' >&2; exit 2; }; \
		   set -- --start-lsn "$$WAL_START_LSN" ;; \
		1) test -z "$$WAL_START_LSN" || { echo 'Omit WAL_START_LSN when WAL_RESUME=1.' >&2; exit 2; }; \
		   set -- --resume ;; \
		*) echo 'WAL_RESUME must be 0 or 1.' >&2; exit 2 ;; \
	esac; \
	if [ -n "$$WAL_UNTIL_LSN" ]; then set -- "$$@" --until-lsn "$$WAL_UNTIL_LSN"; fi; \
	$(PG_STREAM) wal-stream \
		--source "$${SOURCE_DSN:-postgres://postgres:test@localhost:5432/postgres}" \
		--slot "$$WAL_SLOT" --state-dir "$$WAL_STATE_DIR" "$$@"

wal-export:
	@: "$${WAL_OUTPUT_DIR:?Set WAL_OUTPUT_DIR to a new archive directory}" \
		"$${WAL_SEGMENT_SIZE:?Set WAL_SEGMENT_SIZE in bytes}" \
		"$${WAL_START_LSN:?Set WAL_START_LSN to the first segment boundary}" \
		"$${WAL_UNTIL_LSN:?Set WAL_UNTIL_LSN to the exclusive segment boundary}"; \
	$(PG_STREAM) wal-export --state-dir "$$WAL_STATE_DIR" --output-dir "$$WAL_OUTPUT_DIR" \
		--segment-size "$$WAL_SEGMENT_SIZE" --start-lsn "$$WAL_START_LSN" --until-lsn "$$WAL_UNTIL_LSN"

backup-stream:
	@: "$${BACKUP_OUTPUT_DIR:?Set BACKUP_OUTPUT_DIR to a new backup directory}"; \
	set --; \
	case "$$BACKUP_FAST_CHECKPOINT" in 0) ;; 1) set -- --fast-checkpoint ;; \
		*) echo 'BACKUP_FAST_CHECKPOINT must be 0 or 1.' >&2; exit 2 ;; esac; \
	$(PG_STREAM) backup-stream --host "$$BACKUP_HOST" --port "$$BACKUP_PORT" \
		--user "$$BACKUP_USER" --output-dir "$$BACKUP_OUTPUT_DIR" "$$@"

backup-job:
	@: "$${BACKUP_OUTPUT_DIR:?Set BACKUP_OUTPUT_DIR to the job directory}" \
		"$${WAL_START_LSN:?Set WAL_START_LSN to a retained segment boundary}" \
		"$${WAL_SEGMENT_SIZE:?Set WAL_SEGMENT_SIZE in bytes}"; \
	set --; \
	case "$$BACKUP_FAST_CHECKPOINT" in 0) ;; 1) set -- --fast-checkpoint ;; \
		*) echo 'BACKUP_FAST_CHECKPOINT must be 0 or 1.' >&2; exit 2 ;; esac; \
	$(PG_STREAM) backup-job --host "$$BACKUP_HOST" --port "$$BACKUP_PORT" \
		--user "$$BACKUP_USER" --slot "$$WAL_SLOT" --start-lsn "$$WAL_START_LSN" \
		--segment-size "$$WAL_SEGMENT_SIZE" --output-dir "$$BACKUP_OUTPUT_DIR" "$$@"

backup-transfer:
	@: "$${BACKUP_SOURCE:?Set BACKUP_SOURCE to a completed backup file}" \
		"$${BACKUP_OUTPUT:?Set BACKUP_OUTPUT to the destination file}"; \
	set --; \
	case "$$BACKUP_RESUME" in 0) ;; 1) set -- --resume ;; \
		*) echo 'BACKUP_RESUME must be 0 or 1.' >&2; exit 2 ;; esac; \
	$(PG_STREAM) backup-transfer --source "$$BACKUP_SOURCE" \
		--state-dir "$$BACKUP_STATE_DIR" --output "$$BACKUP_OUTPUT" "$$@"

backup-relay:
	@: "$${BACKUP_SOURCE:?Set BACKUP_SOURCE to a completed backup file}" \
		"$${BACKUP_OUTPUT:?Set BACKUP_OUTPUT to the restore file}"; \
	$(PG_STREAM) backup-transfer --mode relay --source "$$BACKUP_SOURCE" \
		--state-dir "$$BACKUP_RELAY_STATE_DIR" --destination-state-dir "$$BACKUP_DESTINATION_STATE_DIR" \
		--output "$$BACKUP_OUTPUT"

test-recovery:
	cargo build --locked --manifest-path rust/Cargo.toml --target-dir rust/target -p pg-stream-cli --features physical-chaos
	cargo build --locked --manifest-path rust/Cargo.toml --target-dir rust/target -p pg-stream-tests --example recovery_fault_proxy
	python3 test/test-physical-resume.py rust/target/debug/pg-stream \
		"$${FAULT_PROXY:-rust/target/debug/examples/recovery_fault_proxy}"


# Visual SQL verification: side-by-side source vs target row counts for ALL tables
sql-verify-all:
	@echo ""
	@echo "════════════════════════════════════════════════════════════════════"
	@echo "  SQL VERIFICATION: Source (5432) vs Target (5433)"
	@echo "════════════════════════════════════════════════════════════════════"
	@echo ""
	@PGPASSWORD=test psql -h localhost -p 5432 -U postgres -d dvdrental -tAq \
	    -c "SELECT string_agg(tablename, ',' ORDER BY tablename) FROM pg_tables WHERE schemaname='public';" | \
	    tr ',' '\n' | while read tbl; do \
	        SRC=$$(PGPASSWORD=test psql -h localhost -p 5432 -U postgres -d dvdrental -tAq -c "SELECT COUNT(*) FROM $$tbl;" 2>/dev/null || echo "ERR"); \
	        DST=$$(PGPASSWORD=test psql -h localhost -p 5433 -U postgres -d dvdrental -tAq -c "SELECT COUNT(*) FROM $$tbl;" 2>/dev/null || echo "N/A"); \
	        if [ "$$SRC" = "$$DST" ]; then STATUS="✓"; else STATUS="✗ MISMATCH"; fi; \
	        printf "  %-25s  SRC=%-12s  DST=%-12s  %s\n" "$$tbl" "$$SRC" "$$DST" "$$STATUS"; \
	    done
	@echo ""

# Dataset-specific visual SQL checks
sql-verify-dvdrental:
	@echo "── dvdrental tables ──────────────────────────────────────────────"
	@for tbl in actor address category city country customer film film_actor film_category inventory language payment rental staff store; do \
	    SRC=$$(PGPASSWORD=test psql -h localhost -p 5432 -U postgres -d dvdrental -tAq -c "SELECT COUNT(*) FROM $$tbl;"); \
	    DST=$$(PGPASSWORD=test psql -h localhost -p 5433 -U postgres -d dvdrental -tAq -c "SELECT COUNT(*) FROM $$tbl;" 2>/dev/null || echo "N/A"); \
	    if [ "$$SRC" = "$$DST" ]; then STATUS="✓"; else STATUS="✗"; fi; \
	    printf "  %-20s  src=%-8s  dst=%-8s  %s\n" "$$tbl" "$$SRC" "$$DST" "$$STATUS"; \
	done

sql-verify-pgbench:
	@echo "── pgbench tables ────────────────────────────────────────────────"
	@for tbl in pgbench_accounts pgbench_branches pgbench_tellers pgbench_history; do \
	    SRC=$$(PGPASSWORD=test psql -h localhost -p 5432 -U postgres -d dvdrental -tAq -c "SELECT COUNT(*) FROM $$tbl;" 2>/dev/null || echo "N/A"); \
	    DST=$$(PGPASSWORD=test psql -h localhost -p 5433 -U postgres -d dvdrental -tAq -c "SELECT COUNT(*) FROM $$tbl;" 2>/dev/null || echo "N/A"); \
	    if [ "$$SRC" = "$$DST" ]; then STATUS="✓"; else STATUS="✗"; fi; \
	    printf "  %-25s  src=%-12s  dst=%-12s  %s\n" "$$tbl" "$$SRC" "$$DST" "$$STATUS"; \
	done

sql-verify-imdb:
	@echo "── IMDB tables ───────────────────────────────────────────────────"
	@for tbl in title_basics name_basics; do \
	    SRC=$$(PGPASSWORD=test psql -h localhost -p 5432 -U postgres -d dvdrental -tAq -c "SELECT COUNT(*) FROM $$tbl;" 2>/dev/null || echo "N/A"); \
	    DST=$$(PGPASSWORD=test psql -h localhost -p 5433 -U postgres -d dvdrental -tAq -c "SELECT COUNT(*) FROM $$tbl;" 2>/dev/null || echo "N/A"); \
	    if [ "$$SRC" = "$$DST" ]; then STATUS="✓"; else STATUS="✗"; fi; \
	    printf "  %-20s  src=%-12s  dst=%-12s  %s\n" "$$tbl" "$$SRC" "$$DST" "$$STATUS"; \
	done

sql-verify-tpch:
	@echo "── TPC-H tables ──────────────────────────────────────────────────"
	@for tbl in region nation supplier part partsupp customer orders lineitem; do \
	    SRC=$$(PGPASSWORD=test psql -h localhost -p 5432 -U postgres -d dvdrental -tAq -c "SELECT COUNT(*) FROM $$tbl;" 2>/dev/null || echo "N/A"); \
	    DST=$$(PGPASSWORD=test psql -h localhost -p 5433 -U postgres -d dvdrental -tAq -c "SELECT COUNT(*) FROM $$tbl;" 2>/dev/null || echo "N/A"); \
	    if [ "$$SRC" = "$$DST" ]; then STATUS="✓"; else STATUS="✗"; fi; \
	    printf "  %-12s  src=%-12s  dst=%-12s  %s\n" "$$tbl" "$$SRC" "$$DST" "$$STATUS"; \
	done

sql-count:
	@PGPASSWORD=test psql -h localhost -p 5433 -U postgres -d dvdrental -c "\
	DO \$$$$ \
	DECLARE \
	    tbl text; \
	    cnt integer; \
	BEGIN \
	    FOR tbl IN SELECT tablename FROM pg_tables WHERE schemaname = 'public' LOOP \
	        EXECUTE 'SELECT count(*) FROM ' || tbl INTO cnt; \
	        RAISE NOTICE '% : % rows', rpad(tbl, 20), cnt; \
	    END LOOP; \
	END \$$$$;" 2>&1 | grep NOTICE
