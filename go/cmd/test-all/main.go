package main

import (
	"database/sql"
	"fmt"
	"log"
	"os"
	"os/exec"
	"time"
    "flag"

	_ "github.com/lib/pq"
)

type TestPhase struct {
	Name    string
	Setup   func() error
	Run     func() error
	Verify  func() error
	Cleanup func() error
}

type TestConfig struct {
	SourceHost     string
	SourcePort     int
	SourceDB       string
	SourceUser     string
	SourcePassword string

	TargetHost     string
	TargetPort     int
	TargetDB       string
	TargetUser     string
	TargetPassword string

	Shards        int
	Workers       int
	CheckpointDir string
    
    // Configurable scales to not blow up local machines by default
    PgbenchScale int
    TpchScale    int
}

func main() {
    phaseFlag := flag.String("phase", "all", "Specific phase to run (all, t0, t1, t2, t3, t4)")
    pgbenchScale := flag.Int("pgbench-scale", 10, "Scale for pgbench (10 = ~150MB, 3000 = ~45GB)")
    tpchScale := flag.Int("tpch-scale", 1, "Scale for TPC-H (1 = ~1GB, 100 = ~100GB)")
    flag.Parse()

	config := &TestConfig{
		SourceHost:     "localhost",
		SourcePort:     5432,
		SourceDB:       "dvdrental",
		SourceUser:     "postgres",
		SourcePassword: "test",
		TargetHost:     "localhost",
		TargetPort:     5433,
		TargetDB:       "dvdrental",
		TargetUser:     "postgres",
		TargetPassword: "test",
		Shards:         20,
		Workers:        8,
		CheckpointDir:  "../checkpoints",
        PgbenchScale:   *pgbenchScale,
        TpchScale:      *tpchScale,
	}

	phases := []TestPhase{
        {
			Name:  "T0: dvdrental (3MB, Complex Types)",
			Setup: func() error { return setupDvdRental() },
			Run:   func() error { return runMigration(config) },
			Verify: func() error { return verifyMigration(config) },
		},
		{
			Name:  fmt.Sprintf("T1: pgbench Scale %d", config.PgbenchScale),
			Setup: func() error { return setupPgbench(config, config.PgbenchScale) },
			Run:   func() error { return runMigration(config) },
			Verify: func() error { return verifyMigration(config) },
		},
		{
			Name:  "T2: pgbench + Live Workload (CDC Streaming)",
			Setup: func() error { return startCDCStream(config) },
			Run:   func() error { return runLiveWorkload(config, 30) },
			Verify: func() error { return verifyCDCStream(config) },
		},
		{
			Name:  "T3: IMDB (Realistic Data)",
			Setup: func() error { return setupIMDB(config) },
			Run:   func() error { return runMigration(config) },
			Verify: func() error { return verifyMigration(config) },
		},
		{
			Name:  fmt.Sprintf("T4: TPC-H Scale %d (Complex FKs)", config.TpchScale),
			Setup: func() error { return setupTPCH(config, config.TpchScale) },
			Run:   func() error { return runMigration(config) },
			Verify: func() error { return verifyMigration(config) },
		},
	}

	for i, phase := range phases {
        phaseId := fmt.Sprintf("t%d", i)
        if *phaseFlag != "all" && *phaseFlag != phaseId {
            continue
        }

		fmt.Printf("\n╔══════════════════════════════════════════════════════════╗\n")
		fmt.Printf("║  %s\n", phase.Name)
		fmt.Printf("╚══════════════════════════════════════════════════════════╝\n")

		if phase.Setup != nil {
			fmt.Println("▶ Setup...")
			if err := phase.Setup(); err != nil {
				log.Fatalf("Setup failed: %v", err)
			}
		}

		if phase.Run != nil {
			fmt.Println("▶ Run...")
			start := time.Now()
			if err := phase.Run(); err != nil {
				log.Fatalf("Run failed: %v", err)
			}
			fmt.Printf("  Completed in %v\n", time.Since(start))
		}

		if phase.Verify != nil {
			fmt.Println("▶ Verify...")
			if err := phase.Verify(); err != nil {
				log.Fatalf("Verify failed: %v", err)
			}
		}

		fmt.Println("✓ Phase complete")
	}

	fmt.Println("\n╔══════════════════════════════════════════════════════════╗")
	fmt.Println("║  ALL REQUESTED PHASES COMPLETE                           ║")
	fmt.Println("╚══════════════════════════════════════════════════════════╝")
}

// ============================================
// T0: dvdrental Setup
// ============================================

func setupDvdRental() error {
    cmd := exec.Command("bash", "../test/setup-dvdrental.sh")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

// ============================================
// T1: pgbench Setup
// ============================================

func setupPgbench(config *TestConfig, scale int) error {
	connStr := fmt.Sprintf(
		"postgres://%s:%s@%s:%d/%s?sslmode=disable",
		config.SourceUser, config.SourcePassword,
		config.SourceHost, config.SourcePort, config.SourceDB,
	)

	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return err
	}
	defer db.Close()

	var exists bool
	db.QueryRow("SELECT EXISTS (SELECT FROM pg_tables WHERE tablename = 'pgbench_accounts')").Scan(&exists)
	if exists {
		log.Println("  pgbench tables already exist, skipping generation")
		return nil
	}

	cmd := exec.Command("docker", "exec",
		"-e", fmt.Sprintf("PGPASSWORD=%s", config.SourcePassword),
		"pg-source",
		"pgbench", "-i", "-s", fmt.Sprintf("%d", scale),
		"-h", "localhost",
		"-p", "5432",
		"-U", config.SourceUser,
		config.SourceDB,
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	return cmd.Run()
}

// ============================================
// Migration Runner
// ============================================

func runMigration(config *TestConfig) error {
	os.RemoveAll(config.CheckpointDir)

	// Clean target database before migration
	targetDB, err := sql.Open("postgres", fmt.Sprintf(
		"postgres://%s:%s@%s:%d/%s?sslmode=disable",
		config.TargetUser, config.TargetPassword,
		config.TargetHost, config.TargetPort, config.TargetDB,
	))
	if err != nil {
		return err
	}
	defer targetDB.Close()

	// Drop and recreate schema on target to ensure it's completely clean and matches source perfectly
	if _, err := targetDB.Exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public; GRANT ALL ON SCHEMA public TO postgres; GRANT ALL ON SCHEMA public TO public;"); err != nil {
		log.Printf("Warning: failed to drop schema on target: %v", err)
	}
	targetDB.Close() // Close before restoring schema

	// Sync schema from source to target
	dumpCmd := exec.Command("docker", "exec",
		"-e", fmt.Sprintf("PGPASSWORD=%s", config.SourcePassword),
		"pg-source",
		"pg_dump", "-s", "-h", "localhost", "-p", "5432", "-U", config.SourceUser, config.SourceDB)
	
	restoreCmd := exec.Command("docker", "exec", "-i",
		"-e", fmt.Sprintf("PGPASSWORD=%s", config.TargetPassword),
		"pg-target",
		"psql", "-h", "localhost", "-p", "5432", "-U", config.TargetUser, config.TargetDB)
	
	pipe, _ := dumpCmd.StdoutPipe()
	restoreCmd.Stdin = pipe
	
	if err := dumpCmd.Start(); err != nil {
		return fmt.Errorf("failed to start pg_dump: %v", err)
	}
	if err := restoreCmd.Run(); err != nil {
		return fmt.Errorf("failed to run psql schema restore: %v", err)
	}
	dumpCmd.Wait()

	cmd := exec.Command("./pg-stream", "migrate",
		"--source", fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable",
			config.SourceUser, config.SourcePassword,
			config.SourceHost, config.SourcePort, config.SourceDB),
		"--target", fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable",
			config.TargetUser, config.TargetPassword,
			config.TargetHost, config.TargetPort, config.TargetDB),
		"--shards", fmt.Sprintf("%d", config.Shards),
		"--workers", fmt.Sprintf("%d", config.Workers),
		"--checkpoint-dir", config.CheckpointDir,
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	return cmd.Run()
}

// ============================================
// Verification
// ============================================

func verifyMigration(config *TestConfig) error {
	cmd := exec.Command("./pg-stream", "verify",
		"--source", fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable",
			config.SourceUser, config.SourcePassword,
			config.SourceHost, config.SourcePort, config.SourceDB),
		"--target", fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable",
			config.TargetUser, config.TargetPassword,
			config.TargetHost, config.TargetPort, config.TargetDB),
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

// ============================================
// T2: CDC Streaming
// ============================================

func startCDCStream(config *TestConfig) error {
	connStr := fmt.Sprintf(
		"postgres://%s:%s@%s:%d/%s?sslmode=disable",
		config.SourceUser, config.SourcePassword,
		config.SourceHost, config.SourcePort, config.SourceDB,
	)

	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return err
	}
	defer db.Close()

	_, err = db.Exec("CREATE PUBLICATION pgbench_pub FOR ALL TABLES")
	if err != nil {
		log.Printf("  Publication may already exist: %v", err)
	}

	cmd := exec.Command("./pg-stream", "wal-stream",
		"--source", connStr,
		"--publication", "pgbench_pub",
		"--slot", "pg_stream_slot_pgbench",
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	return cmd.Start()
}

func runLiveWorkload(config *TestConfig, seconds int) error {
	cmd := exec.Command("docker", "exec",
		"-e", fmt.Sprintf("PGPASSWORD=%s", config.SourcePassword),
		"pg-source",
		"pgbench",
		"-c", "10",
		"-T", fmt.Sprintf("%d", seconds),
		"-h", "localhost",
		"-p", "5432",
		"-U", config.SourceUser,
		config.SourceDB,
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	return cmd.Run()
}

func verifyCDCStream(config *TestConfig) error {
	connStr := fmt.Sprintf(
		"postgres://%s:%s@%s:%d/%s?sslmode=disable",
		config.SourceUser, config.SourcePassword,
		config.SourceHost, config.SourcePort, config.SourceDB,
	)

	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return err
	}
	defer db.Close()

	var slotName string
	var lag string
	err = db.QueryRow(`
        SELECT slot_name, 
               pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn))
        FROM pg_replication_slots
        WHERE slot_name = 'pg_stream_slot_pgbench'
    `).Scan(&slotName, &lag)

	if err != nil {
		return err
	}

	fmt.Printf("  Slot: %s, WAL lag: %s\n", slotName, lag)
	return nil
}

// ============================================
// T3: IMDB Setup
// ============================================

func setupIMDB(config *TestConfig) error {
	connStr := fmt.Sprintf(
		"postgres://%s:%s@%s:%d/%s?sslmode=disable",
		config.SourceUser, config.SourcePassword,
		config.SourceHost, config.SourcePort, config.SourceDB,
	)

	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return err
	}
	defer db.Close()

	var exists bool
	db.QueryRow("SELECT EXISTS (SELECT FROM pg_tables WHERE tablename = 'title_basics')").Scan(&exists)
	if exists {
		log.Println("  IMDB tables already exist, skipping")
		return nil
	}

	cmd := exec.Command("bash", "../test/setup-imdb.sh")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	return cmd.Run()
}

// ============================================
// T4: TPC-H Setup
// ============================================

func setupTPCH(config *TestConfig, scale int) error {
	connStr := fmt.Sprintf(
		"postgres://%s:%s@%s:%d/%s?sslmode=disable",
		config.SourceUser, config.SourcePassword,
		config.SourceHost, config.SourcePort, config.SourceDB,
	)

	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return err
	}
	defer db.Close()

	var exists bool
	db.QueryRow("SELECT EXISTS (SELECT FROM pg_tables WHERE tablename = 'lineitem')").Scan(&exists)
	if exists {
		log.Println("  TPC-H tables already exist, skipping")
		return nil
	}

    script := fmt.Sprintf(`
set -e
cd /tmp
if [ ! -d "tpch" ]; then
    git clone https://github.com/pg-open-datasets/tpch.git
fi
cd tpch
./generate.sh --scale %d --host %s --port %d --database %s --user %s
`, scale, config.SourceHost, config.SourcePort, config.SourceDB, config.SourceUser)

	cmd := exec.Command("bash", "-c", script)
    cmd.Env = append(os.Environ(), fmt.Sprintf("PGPASSWORD=%s", config.SourcePassword))
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	return cmd.Run()
}
