package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"pg-stream/internal/snapshot"
)

func main() {
	if len(os.Args) < 6 {
		log.Fatalf("Usage: %s <db_url> <table_name> <snapshot_id> <start_block> <end_block>", os.Args[0])
	}

	dbURL := os.Args[1]
	tableName := os.Args[2]
	snapshotID := os.Args[3]
	startBlock, _ := strconv.Atoi(os.Args[4])
	endBlock, _ := strconv.Atoi(os.Args[5])

	ctx := context.Background()

	// Use a single connection for the worker
	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close(ctx)

	log.Printf("Worker started | Table: %s | Snapshot: %s | Blocks: %d-%d", tableName, snapshotID, startBlock, endBlock)

	// Join the exported snapshot
	tx, err := snapshot.SetSnapshot(ctx, conn, snapshotID)
	if err != nil {
		log.Fatalf("Failed to set snapshot: %v", err)
	}
	defer tx.Rollback(ctx)

	// Scan the partition based on CTID
	// The maximum tuple index on a page is 65535, though practically much smaller.
	query := fmt.Sprintf("SELECT * FROM %s WHERE ctid >= '(%d, 0)' AND ctid <= '(%d, 65535)'", tableName, startBlock, endBlock)
	
	start := time.Now()
	rows, err := tx.Query(ctx, query)
	if err != nil {
		log.Fatalf("Query failed: %v", err)
	}
	defer rows.Close()

	rowCount := 0
	for rows.Next() {
		// In a real system, we would stream or serialize these rows.
		// For the prototype, we simply count them to prove we don't miss or duplicate rows.
		rowCount++
	}

	if err := rows.Err(); err != nil {
		log.Fatalf("Row iteration error: %v", err)
	}

	log.Printf("Worker completed | Blocks: %d-%d | Rows Scanned: %d | Time: %v", startBlock, endBlock, rowCount, time.Since(start))
}
