# pg-stream Makefile

.PHONY: help db-start db-stop db-reset dataset build test e2e migrate verify wal-stream sql-count

help:
	@echo "pg-stream management commands:"
	@echo ""
	@echo "Infrastructure:"
	@echo "  make db-start   - Start PostgreSQL containers"
	@echo "  make db-stop    - Stop PostgreSQL containers and keep data"
	@echo "  make db-reset   - Stop containers and DELETE all volumes"
	@echo "  make dataset    - Download and load the dvdrental dataset into pg-source"
	@echo ""
	@echo "Development:"
	@echo "  make build      - Build the pg-stream Go CLI"
	@echo "  make test       - Run unit tests"
	@echo "  make e2e        - Run the full end-to-end migration and crash recovery test"
	@echo ""
	@echo "CLI Shortcuts:"
	@echo "  make migrate    - Run the migration using the local docker setup"
	@echo "  make verify     - Run the Go verifier (Row counts and MD5 hashes)"
	@echo "  make sql-count  - Run a pure SQL row count on the target database"
	@echo "  make wal-stream - Start streaming WAL changes from the source database"

db-start:
	docker compose -f docker/docker-compose.yml up -d

db-stop:
	docker compose -f docker/docker-compose.yml down

db-reset:
	docker compose -f docker/docker-compose.yml down -v

dataset:
	bash test/setup-dvdrental.sh

build:
	cd go && go build -o pg-stream ./cmd/pg-stream

test:
	cd go && go test ./internal/... -v

e2e: build
	bash test/test-migration.sh ./go/pg-stream

migrate: build
	./go/pg-stream migrate \
		--source "postgres://postgres:test@localhost:5432/dvdrental" \
		--target "postgres://postgres:test@localhost:5433/dvdrental" \
		--shards 10 \
		--workers 4 \
		--checkpoint-dir ./checkpoints

verify: build
	./go/pg-stream verify \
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
	./go/pg-stream wal-stream \
		--source "postgres://postgres:test@localhost:5432/dvdrental" \
		--publication dvdrental_pub \
		--slot pg_stream_slot
