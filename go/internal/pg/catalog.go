// Package pg provides PostgreSQL connection helpers and system-catalog queries.
package pg

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Connect opens a single pgx connection to the given DSN.
// The caller is responsible for calling conn.Close(ctx) when done.
func Connect(ctx context.Context, dsn string) (*pgx.Conn, error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("pg.Connect: %w", err)
	}
	return conn, nil
}

// CTIDRange describes the physical block extent of a heap relation.
type CTIDRange struct {
	MinBlock      uint32 // always 0 for a non-empty relation
	MaxBlock      uint32 // (total_blocks - 1)
	TotalBlocks   int64
	EstimatedRows int64 // from pg_class.reltuples (may be -1 before first ANALYZE)
}

// GetCTIDRange returns the physical block range of schema.table.
//
// Implementation notes:
//   - Uses pg_relation_size(oid) which reads the OS file size — accurate without a
//     sequential scan and does not wait for autovacuum.
//   - Divides by current_setting('block_size') to convert bytes → block count.
//   - reltuples in pg_class is an estimate updated by ANALYZE / autovacuum;
//     it can be -1 on freshly created tables.
func GetCTIDRange(ctx context.Context, conn *pgx.Conn, schema, table string) (CTIDRange, error) {
	const q = `
		SELECT
			pg_relation_size(c.oid) / current_setting('block_size')::bigint AS total_blocks,
			c.reltuples::bigint                                              AS estimated_rows
		FROM pg_class     c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1
		  AND c.relname  = $2
		  AND c.relkind IN ('r','p')   -- regular or partitioned table
	`
	var totalBlocks, estimatedRows int64
	err := conn.QueryRow(ctx, q, schema, table).Scan(&totalBlocks, &estimatedRows)
	if err != nil {
		return CTIDRange{}, fmt.Errorf("pg.GetCTIDRange(%s.%s): %w", schema, table, err)
	}
	if totalBlocks <= 0 {
		// A freshly created or truly empty table still has one page.
		totalBlocks = 1
	}
	return CTIDRange{
		MinBlock:      0,
		MaxBlock:      uint32(totalBlocks - 1),
		TotalBlocks:   totalBlocks,
		EstimatedRows: estimatedRows,
	}, nil
}

// ListUserTables returns the names of all regular, non-partition-child tables in schema,
// ordered by name.  Partitioned table parents are included; their children are excluded
// because they will be reached through the parent.
func ListUserTables(ctx context.Context, conn *pgx.Conn, schema string) ([]string, error) {
	const q = `
		SELECT c.relname
		FROM pg_class     c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname        = $1
		  AND c.relkind        = 'r'    -- regular (non-partitioned) tables only
		  AND NOT c.relispartition      -- exclude partition children
		ORDER BY c.relname
	`
	rows, err := conn.Query(ctx, q, schema)
	if err != nil {
		return nil, fmt.Errorf("pg.ListUserTables(%s): %w", schema, err)
	}
	defer rows.Close()

	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		tables = append(tables, name)
	}
	return tables, rows.Err()
}

// GetColumnNames returns the ordered, non-dropped column names for schema.table.
// Column order matches the physical attribute order (attnum ASC).
func GetColumnNames(ctx context.Context, conn *pgx.Conn, schema, table string) ([]string, error) {
	const q = `
		SELECT a.attname
		FROM pg_attribute a
		JOIN pg_class     c ON c.oid = a.attrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname       = $1
		  AND c.relname       = $2
		  AND a.attnum        > 0        -- skip system columns
		  AND NOT a.attisdropped         -- skip dropped columns
		ORDER BY a.attnum
	`
	rows, err := conn.Query(ctx, q, schema, table)
	if err != nil {
		return nil, fmt.Errorf("pg.GetColumnNames(%s.%s): %w", schema, table, err)
	}
	defer rows.Close()

	var cols []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		cols = append(cols, name)
	}
	return cols, rows.Err()
}

// ServerVersion returns the integer server version number.
// Examples: 160001 = PostgreSQL 16.1, 150004 = PostgreSQL 15.4.
//
// Use this to gate proto_version negotiation and feature detection:
//
//	v >= 130000  → proto_version 1 (streaming large xacts)
//	v >= 140000  → proto_version 2 (two-phase streaming)
//	v >= 150000  → proto_version 3 (two-phase commit decoding)
//	v >= 160000  → proto_version 4 (COPY in logical replication)
func ServerVersion(ctx context.Context, conn *pgx.Conn) (int, error) {
	var v int
	err := conn.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&v)
	return v, err
}

// BlockSize returns the compile-time block size in bytes (almost always 8192).
func BlockSize(ctx context.Context, conn *pgx.Conn) (int, error) {
	var bs int
	err := conn.QueryRow(ctx, "SELECT current_setting('block_size')::int").Scan(&bs)
	return bs, err
}

// MaxReplicationSlots returns the server's max_replication_slots setting.
// For WAL streaming, at least one slot must be available.
func MaxReplicationSlots(ctx context.Context, conn *pgx.Conn) (int, error) {
	var n int
	err := conn.QueryRow(ctx, "SELECT current_setting('max_replication_slots')::int").Scan(&n)
	return n, err
}
