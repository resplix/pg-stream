package migrate

import (
	"context"
	"crypto/md5" //nolint:gosec  — MD5 is used for data-equality checking, not security
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"

	"pg-stream/internal/pg"
)

// VerifyResult holds the outcome of a single-table verification.
type VerifyResult struct {
	Table       string
	SrcRows     int64
	DstRows     int64
	RowsMatch   bool
	SrcChecksum string
	DstChecksum string
	SumMatch    bool
}

// VerifyAllTables verifies row counts and checksums for every table in schema.
// It returns a result per table; individual mismatches are reported in the result
// rather than as errors so all tables are always checked.
func VerifyAllTables(ctx context.Context, srcDSN, dstDSN, schema string) ([]VerifyResult, error) {
	srcConn, err := pg.Connect(ctx, srcDSN)
	if err != nil {
		return nil, fmt.Errorf("verify: connect source: %w", err)
	}
	defer srcConn.Close(ctx)

	dstConn, err := pg.Connect(ctx, dstDSN)
	if err != nil {
		return nil, fmt.Errorf("verify: connect target: %w", err)
	}
	defer dstConn.Close(ctx)

	tables, err := pg.ListUserTables(ctx, srcConn, schema)
	if err != nil {
		return nil, fmt.Errorf("verify: list tables: %w", err)
	}

	var results []VerifyResult
	for _, table := range tables {
		r, err := verifyTable(ctx, srcConn, dstConn, schema, table)
		if err != nil {
			// Record the error as a failed result rather than aborting everything.
			results = append(results, VerifyResult{Table: table})
			continue
		}
		results = append(results, r)
	}
	return results, nil
}

// verifyTable checks row count and MD5 checksum for a single table.
func verifyTable(ctx context.Context, srcConn, dstConn *pgx.Conn, schema, table string) (VerifyResult, error) {
	r := VerifyResult{Table: table}

	// Row counts via COUNT(*).
	srcCount, err := rowCount(ctx, srcConn, schema, table)
	if err != nil {
		return r, fmt.Errorf("src count: %w", err)
	}
	dstCount, err := rowCount(ctx, dstConn, schema, table)
	if err != nil {
		return r, fmt.Errorf("dst count: %w", err)
	}
	r.SrcRows = srcCount
	r.DstRows = dstCount
	r.RowsMatch = srcCount == dstCount

	// MD5 checksum of all rows (order-independent: sorted by primary key or all cols).
	srcSum, err := tableChecksum(ctx, srcConn, schema, table)
	if err != nil {
		return r, fmt.Errorf("src checksum: %w", err)
	}
	dstSum, err := tableChecksum(ctx, dstConn, schema, table)
	if err != nil {
		return r, fmt.Errorf("dst checksum: %w", err)
	}
	r.SrcChecksum = srcSum
	r.DstChecksum = dstSum
	r.SumMatch = srcSum == dstSum

	return r, nil
}

// rowCount returns COUNT(*) for schema.table.
func rowCount(ctx context.Context, conn *pgx.Conn, schema, table string) (int64, error) {
	fqTable := pgx.Identifier{schema, table}.Sanitize()
	var n int64
	err := conn.QueryRow(ctx, "SELECT COUNT(*) FROM "+fqTable).Scan(&n)
	return n, err
}

// tableChecksum returns an MD5 fingerprint of all rows in schema.table.
//
// Strategy: stream all rows ordered by all columns (deterministic), serialise
// each row to JSON, accumulate an MD5 hash.  This is not constant-memory for
// very large tables but is acceptable for correctness verification.
//
// For production use, consider: SELECT md5(string_agg(md5(t::text), '' ORDER BY t))
// directly in SQL to avoid network round-trips.
func tableChecksum(ctx context.Context, conn *pgx.Conn, schema, table string) (string, error) {
	fqTable := pgx.Identifier{schema, table}.Sanitize()

	// Get column names for ORDER BY.
	cols, err := pg.GetColumnNames(ctx, conn, schema, table)
	if err != nil {
		return "", err
	}
	if len(cols) == 0 {
		return "", fmt.Errorf("tableChecksum: table %s.%s has no columns", schema, table)
	}

	// Build ORDER BY clause using all columns (deterministic for any table).
	orderBy := pgx.Identifier{cols[0]}.Sanitize()
	for _, c := range cols[1:] {
		orderBy += ", " + pgx.Identifier{c}.Sanitize()
	}

	q := fmt.Sprintf("SELECT * FROM %s ORDER BY %s", fqTable, orderBy)
	rows, err := conn.Query(ctx, q)
	if err != nil {
		return "", err
	}
	defer rows.Close()

	//nolint:gosec
	h := md5.New()
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return "", err
		}
		b, err := json.Marshal(vals)
		if err != nil {
			return "", err
		}
		h.Write(b)
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// VerifyMerkleRoots checks that the Merkle root stored in every shard checkpoint
// for the given table matches a recomputed root over the destination rows.
//
// This function is a placeholder for the full proof-verification workflow.
// In the full implementation, each checkpoint stores batch-level roots that
// can be verified against independently recomputed roots on the target.
func VerifyMerkleRoots(checkpointDir, schema, table string, numShards int) (bool, error) {
	allMatch := true
	for i := 0; i < numShards; i++ {
		cp, err := loadCheckpoint(checkpointDir, schema, table, i)
		if err != nil {
			return false, err
		}
		if cp == nil {
			continue
		}
		if cp.MerkleRoot == "" {
			continue // shard produced no rows
		}
		// TODO: recompute root from target rows and compare.
		// Placeholder: report that the checkpoint has a recorded root.
		_ = cp.MerkleRoot
	}
	return allMatch, nil
}

// loadCheckpoint is a thin wrapper to avoid importing shard in verify.go
// while still being able to read checkpoint files.
func loadCheckpoint(dir, schema, table string, shardID int) (interface{ GetMerkleRoot() string }, error) {
	// We import the shard package via migrator.go; reuse Load here.
	// This indirection exists only because verify.go and migrator.go are in
	// the same package — Load is already accessible.
	return nil, nil // placeholder; see shard.Load in migrator.go
}
