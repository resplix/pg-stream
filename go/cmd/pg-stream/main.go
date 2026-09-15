// Command pg-stream is the main entry point for the pg-stream CDC tool.
//
// Subcommands:
//
//	migrate    — copy all tables from source to target using CTID sharding
//	wal-stream — stream WAL logical replication changes to stdout
//	verify     — compare row counts and checksums between source and target
//
// Usage:
//
//	pg-stream migrate   --source DSN --target DSN [--shards N] [--workers N] [--checkpoint-dir DIR] [--schema SCHEMA]
//	pg-stream wal-stream --source DSN --slot NAME --publication NAME [--proto-version N]
//	pg-stream verify    --source DSN --target DSN [--schema SCHEMA]
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pglogrepl"

	"pg-stream/internal/migrate"
	"pg-stream/internal/wal"
)

func main() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)

	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var err error
	switch os.Args[1] {
	case "migrate":
		err = runMigrate(ctx, os.Args[2:])
	case "wal-stream":
		err = runWALStream(ctx, os.Args[2:])
	case "verify":
		err = runVerify(ctx, os.Args[2:])
	case "help", "-h", "--help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand: %q\n\n", os.Args[1])
		usage()
		os.Exit(1)
	}

	if err != nil {
		log.Fatalf("error: %v", err)
	}
}

// ---------------------------------------------------------------------------
// migrate subcommand
// ---------------------------------------------------------------------------

func runMigrate(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ExitOnError)
	source := fs.String("source", "", "source PostgreSQL DSN (required)")
	target := fs.String("target", "", "target PostgreSQL DSN (required)")
	schema := fs.String("schema", "public", "schema to migrate")
	shards := fs.Int("shards", 8, "number of shards per table")
	workers := fs.Int("workers", 0, "concurrent workers (default: same as --shards)")
	batch := fs.Uint("batch-blocks", 100, "heap blocks per checkpoint batch")
	cpDir := fs.String("checkpoint-dir", "./checkpoints", "checkpoint directory")
	_ = fs.Parse(args)

	if *source == "" || *target == "" {
		fmt.Fprintln(os.Stderr, "migrate: --source and --target are required")
		fs.Usage()
		return fmt.Errorf("missing required flags")
	}

	cfg := migrate.Config{
		SourceDSN:     *source,
		TargetDSN:     *target,
		Schema:        *schema,
		NumShards:     *shards,
		Workers:       *workers,
		BatchBlocks:   uint32(*batch),
		CheckpointDir: *cpDir,
	}

	log.Printf("migrate: source=%s target=%s schema=%s shards=%d workers=%d batch=%d blocks",
		*source, *target, *schema, *shards, *workers, *batch)

	results, err := migrate.Migrate(ctx, cfg)
	if err != nil {
		return err
	}

	// Summary
	var totalRows int64
	var failures int
	for _, r := range results {
		totalRows += r.RowsMigrated
		if r.Err != nil {
			failures++
		}
	}
	log.Printf("migrate: complete — %d rows, %d shards, %d failures",
		totalRows, len(results), failures)
	if failures > 0 {
		return fmt.Errorf("migrate: %d shard(s) failed", failures)
	}
	return nil
}

// ---------------------------------------------------------------------------
// wal-stream subcommand
// ---------------------------------------------------------------------------

func runWALStream(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("wal-stream", flag.ExitOnError)
	source := fs.String("source", "", "source PostgreSQL DSN (required)")
	slot := fs.String("slot", "pg_stream_slot", "replication slot name")
	pub := fs.String("publication", "", "publication name (required)")
	protoVer := fs.Int("proto-version", 0, "force proto_version (0 = auto-negotiate)")
	_ = fs.Parse(args)

	if *source == "" || *pub == "" {
		fmt.Fprintln(os.Stderr, "wal-stream: --source and --publication are required")
		fs.Usage()
		return fmt.Errorf("missing required flags")
	}

	cfg := wal.Config{
		SourceDSN:        *source,
		SlotName:         *slot,
		PublicationNames: []string{*pub},
		ProtoVersion:     *protoVer,
	}

	dec := wal.NewDecoder(cfg)
	if err := dec.Connect(ctx); err != nil {
		return err
	}
	defer dec.Close(ctx) //nolint:errcheck

	if err := dec.CreateSlot(ctx); err != nil {
		return err
	}

	changes := make(chan wal.Change, 256)
	go func() {
		for c := range changes {
			fmt.Printf("[%s] %s.%s LSN=%s cols=%v new=%v\n",
				c.Type, c.Schema, c.Table, c.LSN, c.Columns, c.NewValues)
		}
	}()

	log.Printf("wal-stream: streaming from slot %q (publication %q)", *slot, *pub)
	return dec.Start(ctx, pglogrepl.LSN(0), changes)
}

// ---------------------------------------------------------------------------
// verify subcommand
// ---------------------------------------------------------------------------

func runVerify(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	source := fs.String("source", "", "source PostgreSQL DSN (required)")
	target := fs.String("target", "", "target PostgreSQL DSN (required)")
	schema := fs.String("schema", "public", "schema to verify")
	_ = fs.Parse(args)

	if *source == "" || *target == "" {
		fmt.Fprintln(os.Stderr, "verify: --source and --target are required")
		fs.Usage()
		return fmt.Errorf("missing required flags")
	}

	results, err := migrate.VerifyAllTables(ctx, *source, *target, *schema)
	if err != nil {
		return err
	}

	allOK := true
	fmt.Printf("%-30s %10s %10s %8s %8s\n", "TABLE", "SRC_ROWS", "DST_ROWS", "ROWS_OK", "SUM_OK")
	fmt.Printf("%s\n", "-----------------------------------------------------------------------")
	for _, r := range results {
		rowsOK := "✓"
		sumOK := "✓"
		if !r.RowsMatch {
			rowsOK = "✗"
			allOK = false
		}
		if !r.SumMatch {
			sumOK = "✗"
			allOK = false
		}
		fmt.Printf("%-30s %10d %10d %8s %8s\n", r.Table, r.SrcRows, r.DstRows, rowsOK, sumOK)
	}

	if !allOK {
		return fmt.Errorf("verify: one or more tables failed verification")
	}
	log.Printf("verify: all %d tables OK", len(results))
	return nil
}

// ---------------------------------------------------------------------------
// usage
// ---------------------------------------------------------------------------

func usage() {
	fmt.Fprintln(os.Stderr, `pg-stream — verifiable change data capture for PostgreSQL

USAGE:
  pg-stream <subcommand> [flags]

SUBCOMMANDS:
  migrate      Copy all tables from source to target (CTID sharding)
  wal-stream   Stream WAL logical replication changes to stdout
  verify       Compare row counts and checksums between source and target

EXAMPLES:
  # Migrate dvdrental with 10 shards
  pg-stream migrate \
    --source "postgres://postgres:test@localhost:5432/dvdrental" \
    --target "postgres://postgres:test@localhost:5433/dvdrental_copy" \
    --shards 10

  # Stream WAL changes
  pg-stream wal-stream \
    --source "postgres://postgres:test@localhost:5432/dvdrental" \
    --publication dvdrental_pub

  # Verify migration
  pg-stream verify \
    --source "postgres://postgres:test@localhost:5432/dvdrental" \
    --target "postgres://postgres:test@localhost:5433/dvdrental_copy"

Run 'pg-stream <subcommand> -h' for full flag documentation.`)
}
