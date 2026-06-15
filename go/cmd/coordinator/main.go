package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"pg-stream/internal/scan"
	"pg-stream/internal/snapshot"
)

func main() {
	if len(os.Args) < 3 {
		log.Fatalf("Usage: %s <db_url> <table_name>", os.Args[0])
	}
/*	
	os.Args is a globally exported variable in the os package that provides access to raw command-line arguments passed to the program during execution. It stores these values as a slice of strings ([]string).
	The first element (index 0) is always the path to the executable itself.
	Subsequent elements (index 1, 2, 3, ...) are the actual arguments provided by the user when running the program.

	For example, if you run the program like this:

go run main.go http://localhost:8080/api users

then os.Args would be: ["go", "run", "main.go", "http://localhost:8080/api", "users"]

Index 0: "go" (the executable)
Index 1: "run" (the first argument)
Index 2: "main.go" (the second argument)
Index 3: "http://localhost:8080/api" (the third argument)
Index 4: "users" (the fourth argument)

In the coordinator/main.go example, the code uses os.Args[1] and os.Args[2] to access the database URL and table name arguments provided by the user when they run the program from the command line.
*/
	dbURL := os.Args[1]
	tableName := os.Args[2]

	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close(ctx)

	log.Println("Starting Coordinator...")

	// 1. Export Snapshot
	tx, snapshotID, err := snapshot.ExportSnapshot(ctx, conn)
	if err != nil {
		log.Fatalf("Failed to export snapshot: %v", err)
	}
	// The transaction must remain open until all workers are done using the snapshot!
	defer tx.Rollback(ctx) 

	log.Printf("Exported Snapshot ID: %s", snapshotID)

	// 2. Plan Partitions
	// Here we chunk into 100-block partitions. Adjust based on table size.
	blocksPerPartition := uint32(100)
	partitions, err := scan.PlanPartitions(ctx, tx, tableName, blocksPerPartition)
	if err != nil {
		log.Fatalf("Failed to plan partitions: %v", err)
	}

	log.Printf("Planned %d partitions (Blocks per partition: %d)", len(partitions), blocksPerPartition)

	// 3. Setup Streaming Pipeline
	start := time.Now()

	// Open the backup file
	outFile := fmt.Sprintf("%s_backup.jsonl", tableName)
	file, err := os.Create(outFile)
	if err != nil {
		log.Fatalf("Failed to create backup file: %v", err)
	}
	defer file.Close()

	// Channel to collect JSON-encoded rows from workers
	results := make(chan []byte, 1000)
	writerDone := make(chan struct{})

	// File Writer Goroutine
	go func() {
		for b := range results {
			file.Write(b)
			file.WriteString("\n")
		}
		close(writerDone)
	}()

	// 4. Dispatch Worker Goroutines
	var wg sync.WaitGroup
	for i, part := range partitions {
		wg.Add(1)
		go func(p scan.Partition, workerID int) {
			defer wg.Done()
			log.Printf("Worker %d starting (Blocks %d-%d)...", workerID, p.StartBlock, p.EndBlock)
			
			// Each worker needs its own connection
			wConn, err := pgx.Connect(ctx, dbURL)
			if err != nil {
				log.Printf("Worker %d failed to connect: %v", workerID, err)
				return
			}
			defer wConn.Close(ctx)

			// Join the snapshot
			wTx, err := snapshot.SetSnapshot(ctx, wConn, snapshotID)
			if err != nil {
				log.Printf("Worker %d failed to set snapshot: %v", workerID, err)
				return
			}
			defer wTx.Rollback(ctx)

			query := fmt.Sprintf("SELECT * FROM %s WHERE ctid >= '(%d, 0)' AND ctid <= '(%d, 65535)'", tableName, p.StartBlock, p.EndBlock)
			rows, err := wTx.Query(ctx, query)
			if err != nil {
				log.Printf("Worker %d query failed: %v", workerID, err)
				return
			}
			defer rows.Close()

			rowCount := 0
			for rows.Next() {
				vals, err := rows.Values()
				if err == nil {
					b, _ := json.Marshal(vals)
					results <- b
					rowCount++
				}
			}
			if err := rows.Err(); err != nil {
				log.Printf("Worker %d row iteration error: %v", workerID, err)
			}
			log.Printf("Worker %d completed: %d rows", workerID, rowCount)
		}(part, i)
	}

	wg.Wait()
	close(results) // Tell the writer no more rows are coming
	<-writerDone   // Wait for the writer to finish flushing to disk

	log.Printf("Coordinator completed backup to %s in %v", outFile, time.Since(start))
}
