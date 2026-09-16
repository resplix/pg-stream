# Makefile

.PHONY: help test-all test-t0 test-t1 test-t2 test-t3 test-t4 clean dataset db-start db-stop db-reset build verify wal-stream sql-count

help:
	@echo "Available commands:"
	@echo "  make test-all     - Run all test phases"
	@echo "  make test-t0      - T0: dvdrental (current baseline)"
	@echo "  make test-t1      - T1: pgbench scale 10"
	@echo "  make test-t2      - T2: pgbench + live workload"
	@echo "  make test-t3      - T3: IMDB"
	@echo "  make test-t4      - T4: TPC-H scale 1"
	@echo "  make db-start     - Start all PostgreSQL containers"
	@echo "  make db-stop      - Stop all containers"
	@echo "  make db-reset     - Stop and delete all volumes"
	@echo "  make dataset      - Download and load the dvdrental dataset"
	@echo "  make build        - Build pg-stream binary"
	@echo "  make verify       - Run verification directly"
	@echo "  make clean        - Clean checkpoints and temp files"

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

dataset:
	bash test/setup-dvdrental.sh

# Build
build:
	cd go && go build -o pg-stream ./cmd/pg-stream

# Test phases
test-all: build
	cd go && go run ./cmd/test-all

test-t0: build
	cd go && go run ./cmd/test-all -phase t0

test-t1: build
	cd go && go run ./cmd/test-all -phase t1

test-t2: build
	cd go && go run ./cmd/test-all -phase t2

test-t3: build
	cd go && go run ./cmd/test-all -phase t3

test-t4: build
	cd go && go run ./cmd/test-all -phase t4

# Verification / Utils
verify:
	cd go && ./pg-stream verify \
		--source "postgres://postgres:test@localhost:5432/dvdrental" \
		--target "postgres://postgres:test@localhost:5433/dvdrental"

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

wal-stream: build
	cd go && ./pg-stream wal-stream \
		--source "postgres://postgres:test@localhost:5432/dvdrental" \
		--publication dvdrental_pub \
		--slot pg_stream_slot

# Cleanup
clean:
	rm -rf go/checkpoints/
	rm -f go/pg-stream
	@echo "Cleaned"
