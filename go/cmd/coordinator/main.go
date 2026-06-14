package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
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

	// 3. Dispatch Workers
	start := time.Now()
	var wg sync.WaitGroup

	for i, part := range partitions {
		wg.Add(1)
		go func(p scan.Partition, workerID int) {
			defer wg.Done()
			
			// Build worker command. We use `go run` so we don't have to pre-build during dev.
			cmd := exec.CommandContext(ctx, "go", "run", "./cmd/worker",
				dbURL, tableName, snapshotID, 
				fmt.Sprint(p.StartBlock), fmt.Sprint(p.EndBlock),
			)
			cmd.Stdout = os.Stdout
			cmd.Stderr = os.Stderr

			log.Printf("Dispatching Worker %d (Blocks %d-%d)...", workerID, p.StartBlock, p.EndBlock)
			if err := cmd.Run(); err != nil {
				log.Printf("Worker %d failed: %v", workerID, err)
			}
		}(part, i)
	}

	wg.Wait()
	log.Printf("Coordinator completed all %d partitions in %v", len(partitions), time.Since(start))
}
