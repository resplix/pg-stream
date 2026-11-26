// Package migrate orchestrates the snapshot-consistent table migration from a
// source PostgreSQL instance to a target PostgreSQL instance.
//
// High-level flow:
//
//  1. Export an MVCC snapshot on the source (pg_export_snapshot).
//  2. Query the system catalog to learn each table's physical block range.
//  3. Split each table into N shards using the shard planner.
//  4. Dispatch a worker goroutine per shard (up to Workers concurrently).
//  5. Each worker sets the exported snapshot, reads rows block-by-block,
//     bulk-inserts them into the target via COPY, and saves a checkpoint
//     after every batch.
//  6. On restart, workers load their checkpoint and resume from LastBlock.
package migrate

import (
	"context"
	"fmt"
	"log"
	"sync"

	"github.com/jackc/pgx/v5"

	"pg-stream/internal/pg"
	"pg-stream/internal/shard"
	"pg-stream/internal/snapshot"
)

// Config holds all migration parameters.
type Config struct {
	// SourceDSN is the connection string for the source PostgreSQL instance.
	SourceDSN string
	// TargetDSN is the connection string for the target PostgreSQL instance.
	TargetDSN string
	// Schema is the PostgreSQL schema to migrate (e.g. "public").
	Schema string
	// Tables is an optional whitelist.  If empty, all user tables are migrated.
	Tables []string
	// NumShards is the number of shards to create per table.
	NumShards int
	// BatchBlocks is the number of heap blocks processed per checkpoint interval.
	// Smaller values = more frequent checkpoints = faster resume after a crash.
	// Default: 100.
	BatchBlocks uint32
	// CheckpointDir is the directory where checkpoint JSON files are stored.
	CheckpointDir string
	// Workers is the maximum number of concurrent shard workers.
	// Defaults to NumShards when 0.
	Workers int
}

// Result holds the outcome of a single shard migration.
type Result struct {
	Shard        shard.Shard
	RowsMigrated int64
	Err          error
}

// Migrate copies all eligible tables from source → target under a single
// consistent MVCC snapshot and returns per-shard results.
//
// The caller should check Result.Err for each entry; a partial failure does not
// abort the entire migration (the completed shards can be resumed later).
func Migrate(ctx context.Context, cfg Config) ([]Result, error) {
	if cfg.BatchBlocks == 0 {
		cfg.BatchBlocks = 100
	}
	if cfg.NumShards < 1 {
		cfg.NumShards = 1
	}
	workers := cfg.Workers
	if workers < 1 {
		workers = cfg.NumShards
	}

	// -------------------------------------------------------------------------
	// 1. Source connection for snapshot export and catalog queries.
	// -------------------------------------------------------------------------
	srcConn, err := pg.Connect(ctx, cfg.SourceDSN)
	if err != nil {
		return nil, fmt.Errorf("migrate: connect source: %w", err)
	}
	defer srcConn.Close(ctx)

	// -------------------------------------------------------------------------
	// 2. Export snapshot — this is the consistency anchor.
	//    The transaction MUST stay open until all workers finish.
	// -------------------------------------------------------------------------
	snapTx, snapshotID, err := snapshot.ExportSnapshot(ctx, srcConn)
	if err != nil {
		return nil, fmt.Errorf("migrate: export snapshot: %w", err)
	}
	defer snapTx.Rollback(ctx) //nolint:errcheck

	log.Printf("migrate: snapshot exported: %s", snapshotID)

	// -------------------------------------------------------------------------
	// 3. Determine which tables to migrate.
	// -------------------------------------------------------------------------
	tables := cfg.Tables
	if len(tables) == 0 {
		tables, err = pg.ListUserTables(ctx, srcConn, cfg.Schema)
		if err != nil {
			return nil, fmt.Errorf("migrate: list tables: %w", err)
		}
	}
	log.Printf("migrate: %d table(s) in schema %q", len(tables), cfg.Schema)

	// -------------------------------------------------------------------------
	// 4. Plan shards for every table.
	// -------------------------------------------------------------------------
	var allShards []shard.Shard
	for _, table := range tables {
		cr, err := pg.GetCTIDRange(ctx, srcConn, cfg.Schema, table)
		if err != nil {
			return nil, err
		}
		shards := shard.Plan(cfg.Schema, table, cr.MinBlock, cr.MaxBlock, cfg.NumShards)
		log.Printf("  %s.%s: %d blocks → %d shards (est. %d rows)",
			cfg.Schema, table, cr.TotalBlocks, len(shards), cr.EstimatedRows)
		allShards = append(allShards, shards...)
	}

	// -------------------------------------------------------------------------
	// 5. Dispatch worker pool.
	// -------------------------------------------------------------------------
	jobs := make(chan shard.Shard, len(allShards))
	for _, s := range allShards {
		jobs <- s
	}
	close(jobs)

	results := make(chan Result, len(allShards))

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for s := range jobs {
				results <- migrateOneShard(ctx, cfg, snapshotID, s)
			}
		}()
	}

	wg.Wait()
	close(results)

	var out []Result
	for r := range results {
		out = append(out, r)
		if r.Err != nil {
			log.Printf("WARN: %s failed: %v", r.Shard, r.Err)
		} else {
			log.Printf("OK:   %s — %d rows", r.Shard, r.RowsMigrated)
		}
	}
	return out, nil
}

// migrateOneShard copies a single shard from source to target.
func migrateOneShard(ctx context.Context, cfg Config, snapshotID string, s shard.Shard) Result {
	// ----- load or create checkpoint -----
	cp, err := shard.Load(cfg.CheckpointDir, s.Schema, s.Table, s.ID)
	if err != nil {
		return Result{Shard: s, Err: fmt.Errorf("checkpoint load: %w", err)}
	}
	if cp == nil {
		cp = shard.NewFromShard(s)
	}
	if cp.Status == shard.StatusComplete {
		log.Printf("%s: already complete, skipping", s)
		return Result{Shard: s, RowsMigrated: cp.RowsMigrated}
	}

	// ----- source connection -----
	srcConn, err := pg.Connect(ctx, cfg.SourceDSN)
	if err != nil {
		return Result{Shard: s, Err: fmt.Errorf("connect source: %w", err)}
	}
	defer srcConn.Close(ctx)

	srcTx, err := snapshot.SetSnapshot(ctx, srcConn, snapshotID)
	if err != nil {
		return Result{Shard: s, Err: fmt.Errorf("set snapshot: %w", err)}
	}
	defer srcTx.Rollback(ctx) //nolint:errcheck

	// ----- target connection -----
	dstConn, err := pg.Connect(ctx, cfg.TargetDSN)
	if err != nil {
		return Result{Shard: s, Err: fmt.Errorf("connect target: %w", err)}
	}
	defer dstConn.Close(ctx)

	// Disable triggers and foreign key checks for this session to allow parallel load
	if _, err := dstConn.Exec(ctx, "SET session_replication_role = 'replica'"); err != nil {
		return Result{Shard: s, Err: fmt.Errorf("set replication role: %w", err)}
	}

	cols, err := pg.GetColumnNames(ctx, srcConn, s.Schema, s.Table)
	if err != nil {
		return Result{Shard: s, Err: err}
	}

	// ----- batch loop: resume from cp.LastBlock -----
	var hasher BatchHasher
	// Re-play the Merkle state from the checkpoint if resuming.
	if cp.MerkleRoot != "" {
		hasher.Add(cp.MerkleRoot)
	}

	// The first batch starts at the block *after* the last completed block,
	// unless this is a fresh start.
	resumeBlock := cp.LastBlock
	// A freshly created checkpoint has LastBlock == StartBlock but has NOT
	// processed that block yet.  A resumed checkpoint has processed everything
	// up to and including LastBlock, so we advance by one.
	alreadyStarted := cp.RowsMigrated > 0
	if alreadyStarted {
		resumeBlock = cp.LastBlock + 1
	}

	for resumeBlock <= s.EndBlock {
		batchEnd := resumeBlock + cfg.BatchBlocks - 1
		if batchEnd > s.EndBlock {
			batchEnd = s.EndBlock
		}

		n, batchHash, err := copyBatch(ctx, srcTx, dstConn, s.Schema, s.Table, cols, resumeBlock, batchEnd)
		if err != nil {
			return Result{Shard: s, Err: fmt.Errorf("batch [%d-%d]: %w", resumeBlock, batchEnd, err)}
		}

		cp.RowsMigrated += n
		cp.LastBlock = batchEnd
		hasher.Add(batchHash)
		cp.MerkleRoot = hasher.Root()

		if err := cp.Save(cfg.CheckpointDir); err != nil {
			return Result{Shard: s, Err: fmt.Errorf("checkpoint save: %w", err)}
		}

		if n > 0 {
			log.Printf("%s: batch [%d-%d] → %d rows (cumulative %d)",
				s, resumeBlock, batchEnd, n, cp.RowsMigrated)
		}
		resumeBlock = batchEnd + 1
	}

	cp.Status = shard.StatusComplete
	if err := cp.Save(cfg.CheckpointDir); err != nil {
		return Result{Shard: s, Err: fmt.Errorf("final checkpoint save: %w", err)}
	}
	return Result{Shard: s, RowsMigrated: cp.RowsMigrated}
}

// copyBatch reads one block range from the source transaction and bulk-inserts
// into the target using PostgreSQL COPY.
//
// Returns (rowCount, merkleRootHex, error).
func copyBatch(
	ctx context.Context,
	srcTx pgx.Tx,
	dstConn *pgx.Conn,
	schema, table string,
	cols []string,
	startBlock, endBlock uint32,
) (int64, string, error) {
	fqTable := pgx.Identifier{schema, table}.Sanitize()

	// PostgreSQL ctid range filter: WHERE ctid >= '(start,0)'::tid AND ctid <= '(end,65535)'::tid
	// The ::tid cast is required; ctid is not a native text comparison.
	q := fmt.Sprintf(
		"SELECT * FROM %s WHERE ctid >= '(%d,0)'::tid AND ctid <= '(%d,65535)'::tid",
		fqTable, startBlock, endBlock,
	)

	rows, err := srcTx.Query(ctx, q)
	if err != nil {
		return 0, "", fmt.Errorf("query: %w", err)
	}
	defer rows.Close()

	var batch [][]interface{}
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return 0, "", fmt.Errorf("scan: %w", err)
		}
		batch = append(batch, vals)
	}
	if err := rows.Err(); err != nil {
		return 0, "", err
	}

	if len(batch) == 0 {
		return 0, "", nil // sparse block range — no rows
	}

	// Bulk-insert using PostgreSQL COPY FROM STDIN.
	n, err := dstConn.CopyFrom(
		ctx,
		pgx.Identifier{schema, table},
		cols,
		pgx.CopyFromRows(batch),
	)
	if err != nil {
		return 0, "", fmt.Errorf("COPY: %w", err)
	}

	return n, BuildMerkleRoot(batch), nil
}
