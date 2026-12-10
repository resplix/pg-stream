use anyhow::{Context, Result, anyhow};
use clap::Parser;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Instant;
use tokio::process::Command;
use tokio_postgres::NoTls;

mod tee_guard;
use tee_guard::StdoutTeeGuard;

// ============================================
// Config
// ============================================

#[derive(Debug, Clone)]
struct TestConfig {
    source_host: String,
    source_container: String,
    source_port: u16,
    source_db: String,
    source_user: String,
    source_password: String,

    target_host: String,
    target_port: u16,
    target_db: String,
    target_user: String,
    target_password: String,

    shards: u32,
    workers: u32,
    checkpoint_dir: String,

    pgbench_scale: i32,
    tpch_scale: i32,
}

impl TestConfig {
    fn source_url(&self) -> String {
        format!(
            "postgres://{}:{}@{}:{}/{}?sslmode=disable",
            self.source_user,
            self.source_password,
            self.source_host,
            self.source_port,
            self.source_db
        )
    }

    fn target_url(&self) -> String {
        format!(
            "postgres://{}:{}@{}:{}/{}?sslmode=disable",
            self.target_user,
            self.target_password,
            self.target_host,
            self.target_port,
            self.target_db
        )
    }
}

// ============================================
// Phase definition (async closures via boxed futures)
// ============================================

type PhaseFn = Box<dyn Fn() -> PinBoxFut<Result<()>> + Send + Sync>;
type PinBoxFut<T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send>>;

struct TestPhase {
    name: String,
    setup: Option<PhaseFn>,
    run: Option<PhaseFn>,
    verify: Option<PhaseFn>,
}

// ============================================
// CLI
// ============================================

#[derive(Parser, Debug)]
#[command(name = "test-harness")]
struct Cli {
    /// Specific phase to run (all, t0, t1, t2, t3, t4)
    #[arg(long, default_value = "all")]
    phase: String,

    /// Scale for pgbench (10 = ~150MB, 3000 = ~45GB)
    #[arg(long = "pgbench-scale", default_value_t = 10)]
    pgbench_scale: i32,

    /// Scale for TPC-H (1 = ~1GB, 100 = ~100GB)
    #[arg(long = "tpch-scale", default_value_t = 1)]
    tpch_scale: i32,
}

// ============================================
// Helpers
// ============================================

/// Open a connection, returning (client, connection-handle future).
/// The caller must keep the connection future alive (spawn it) so the
/// client keeps working.
async fn connect(url: &str) -> Result<tokio_postgres::Client> {
    let (client, connection) = tokio_postgres::connect(url, NoTls)
        .await
        .context("connecting to postgres")?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("connection error: {e}");
        }
    });
    Ok(client)
}

/// Run a child process attached to stdout/stderr.
async fn run_child(mut cmd: Command) -> Result<()> {
    let status = cmd
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .status()
        .await
        .context("spawning child process")?;
    if !status.success() {
        return Err(anyhow!("child process exited with {status}"));
    }
    Ok(())
}

fn repository_path(path: &str) -> PathBuf {
    let local = PathBuf::from(path);
    if local.exists() {
        local
    } else {
        Path::new("..").join(path)
    }
}

fn pg_stream_binary() -> PathBuf {
    if let Some(path) = std::env::var_os("PG_STREAM_BIN").filter(|path| !path.is_empty()) {
        return PathBuf::from(path);
    }

    [
        "./pg-stream",
        "./rust/target/release/pg-stream",
        "./target/release/pg-stream",
    ]
    .into_iter()
    .map(PathBuf::from)
    .find(|path| path.is_file())
    .unwrap_or_else(|| PathBuf::from("./pg-stream"))
}

/// Build `docker exec ... <container> <program> <args>`.
fn docker_exec(container: &str, env_pgpassword: &str) -> Command {
    let mut cmd = Command::new("docker");
    cmd.arg("exec")
        .arg("-e")
        .arg(format!("PGPASSWORD={env_pgpassword}"))
        .arg(container);
    cmd
}

fn docker_exec_with_stdin(container: &str, env_pgpassword: &str) -> Command {
    let mut cmd = Command::new("docker");
    cmd.arg("exec")
        .arg("-i")
        .arg("-e")
        .arg(format!("PGPASSWORD={env_pgpassword}"))
        .arg(container);
    cmd
}

// ============================================
// T0: dvdrental Setup
// ============================================

async fn setup_dvdrental() -> Result<()> {
    let mut cmd = Command::new("bash");
    cmd.arg(repository_path("test/setup-dvdrental.sh"));
    run_child(cmd).await
}

// ============================================
// T1: pgbench Setup
// ============================================

async fn setup_pgbench(config: &TestConfig, scale: i32) -> Result<()> {
    let client = connect(&config.source_url()).await?;

    let row = client
        .query_one(
            "SELECT EXISTS (SELECT FROM pg_tables WHERE tablename = 'pgbench_accounts')",
            &[],
        )
        .await?;
    let exists: bool = row.get(0);

    if exists {
        eprintln!("  pgbench tables already exist, skipping generation");
        return Ok(());
    }

    let mut cmd = docker_exec(&config.source_container, &config.source_password);
    cmd.arg("pgbench")
        .arg("-i")
        .arg("-s")
        .arg(scale.to_string())
        .arg("-h")
        .arg("localhost")
        .arg("-p")
        .arg("5432")
        .arg("-U")
        .arg(&config.source_user)
        .arg(&config.source_db);

    run_child(cmd).await
}

// ============================================
// Migration Runner
// ============================================

async fn run_migration(config: &TestConfig) -> Result<()> {
    let _ = std::fs::remove_dir_all(&config.checkpoint_dir);

    // Clean target schema
    {
        let target_db = connect(&config.target_url()).await?;
        target_db
            .batch_execute(
                "DROP SCHEMA public CASCADE; \
                 CREATE SCHEMA public; \
                 GRANT ALL ON SCHEMA public TO postgres; \
                 GRANT ALL ON SCHEMA public TO public;",
            )
            .await
            .context("resetting target public schema")?;
        // client + connection drop here (connection future is spawned; it
        // will terminate when the client is dropped). To be safe, give it a tick.
        drop(target_db);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    // Sync schema: pg_dump | psql
    let mut dump_cmd = docker_exec(&config.source_container, &config.source_password);
    dump_cmd
        .arg("pg_dump")
        .arg("-s")
        .arg("--no-publications")
        .arg("-h")
        .arg("localhost")
        .arg("-p")
        .arg("5432")
        .arg("-U")
        .arg(&config.source_user)
        .arg(&config.source_db)
        .stdout(Stdio::piped());

    let mut dump_child = dump_cmd.spawn().context("starting pg_dump")?;
    let dump_stdout = dump_child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("no stdout from pg_dump"))?;

    let dump_stdio = Stdio::from(dump_stdout.into_owned_fd()?);

    let mut restore_cmd = docker_exec_with_stdin("pg-target", &config.target_password);
    restore_cmd
        .arg("psql")
        .arg("-X")
        .arg("-v")
        .arg("ON_ERROR_STOP=1")
        .arg("-h")
        .arg("localhost")
        .arg("-p")
        .arg("5432")
        .arg("-U")
        .arg(&config.target_user)
        .arg(&config.target_db)
        .stdin(dump_stdio)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());

    let restore_status = restore_cmd.status().await.context("running psql restore")?;
    if !restore_status.success() {
        return Err(anyhow!("psql schema restore failed: {restore_status}"));
    }
    let dump_status = dump_child.wait().await.context("waiting for pg_dump")?;
    if !dump_status.success() {
        return Err(anyhow!("pg_dump schema export failed: {dump_status}"));
    }

    // Run migration
    let mut cmd = Command::new(pg_stream_binary());
    cmd.arg("migrate")
        .arg("--source")
        .arg(config.source_url())
        .arg("--target")
        .arg(config.target_url())
        .arg("--shards")
        .arg(config.shards.to_string())
        .arg("--workers")
        .arg(config.workers.to_string())
        .arg("--checkpoint-dir")
        .arg(&config.checkpoint_dir);

    run_child(cmd).await
}

// ============================================
// Verification
// ============================================

async fn verify_migration(config: &TestConfig) -> Result<()> {
    let mut cmd = Command::new(pg_stream_binary());
    cmd.arg("verify")
        .arg("--source")
        .arg(config.source_url())
        .arg("--target")
        .arg(config.target_url());
    run_child(cmd).await
}

// ============================================
// T2: Physical WAL capture
// ============================================

async fn run_physical_workload(config: &TestConfig, seconds: u32) -> Result<()> {
    let client = connect(&config.source_url()).await?;
    let state = tempfile::tempdir().context("create physical capture test state")?;
    let slot = format!("pg_stream_test_{}", std::process::id());
    client
        .query_one(
            "SELECT pg_create_physical_replication_slot($1::text::name, true)",
            &[&slot],
        )
        .await
        .context("create physical capture test slot")?;

    let result = async {
        let start: String = client
            .query_one("SELECT pg_current_wal_flush_lsn()::text", &[])
            .await?
            .get(0);
        run_live_workload(config, seconds).await?;
        let end: String = client
            .query_one("SELECT pg_current_wal_flush_lsn()::text", &[])
            .await?
            .get(0);
        if start == end {
            return Err(anyhow!("pgbench generated no flushed WAL"));
        }

        let mut cmd = Command::new(pg_stream_binary());
        cmd.arg("wal-stream")
            .arg("--source")
            .arg(config.source_url())
            .arg("--slot")
            .arg(&slot)
            .arg("--state-dir")
            .arg(state.path())
            .arg("--start-lsn")
            .arg(&start)
            .arg("--until-lsn")
            .arg(&end)
            .kill_on_drop(true);
        let output = tokio::time::timeout(std::time::Duration::from_secs(120), cmd.output())
            .await
            .context("physical capture timed out")?
            .context("run physical capture")?;
        let expected = format!("durable_lsn={end}");
        if !output.status.success()
            || !String::from_utf8_lossy(&output.stdout)
                .lines()
                .any(|line| line == expected)
        {
            return Err(anyhow!(
                "physical capture failed to reach {end}: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        println!("  Physical WAL captured from {start} through {end}");
        Ok(())
    }
    .await;

    let cleanup = drop_physical_test_slot(&client, &slot).await;
    match (result, cleanup) {
        (Err(error), Err(cleanup)) => Err(error.context(format!("slot cleanup failed: {cleanup}"))),
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Ok(()), Ok(())) => Ok(()),
    }
}

async fn drop_physical_test_slot(client: &tokio_postgres::Client, slot: &str) -> Result<()> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let status = client
            .query_opt(
                "SELECT active FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .await?;
        match status.map(|row| row.get::<_, bool>(0)) {
            None => return Ok(()),
            Some(false) => {
                client
                    .query_one("SELECT pg_drop_replication_slot($1)", &[&slot])
                    .await?;
                return Ok(());
            }
            Some(true) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            Some(true) => return Err(anyhow!("physical test slot {slot} is still active")),
        }
    }
}

async fn run_live_workload(config: &TestConfig, seconds: u32) -> Result<()> {
    let mut cmd = docker_exec(&config.source_container, &config.source_password);
    cmd.arg("pgbench")
        .arg("-c")
        .arg("10")
        .arg("-T")
        .arg(seconds.to_string())
        .arg("-h")
        .arg("localhost")
        .arg("-p")
        .arg("5432")
        .arg("-U")
        .arg(&config.source_user)
        .arg(&config.source_db);

    run_child(cmd).await
}

// ============================================
// T3: IMDB Setup
// ============================================

async fn setup_imdb(config: &TestConfig) -> Result<()> {
    let client = connect(&config.source_url()).await?;

    let row = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = 'public' AND tablename = 'title_basics') \
             AND EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = 'public' AND tablename = 'name_basics')",
            &[],
        )
        .await?;
    let tables_exist: bool = row.get(0);
    if tables_exist {
        let row = client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM public.title_basics) \
                 AND EXISTS (SELECT 1 FROM public.name_basics)",
                &[],
            )
            .await?;
        let both_have_rows: bool = row.get(0);
        if both_have_rows {
            eprintln!("  IMDB tables already contain data, skipping setup");
            return Ok(());
        }
    }
    drop(client);

    let mut cmd = Command::new("bash");
    cmd.arg(repository_path("test/setup-imdb.sh"));
    run_child(cmd).await
}

// ============================================
// T4: TPC-H Setup
// ============================================

async fn setup_tpch(config: &TestConfig, scale: i32) -> Result<()> {
    let client = connect(&config.source_url()).await?;

    let row = client
        .query_one(
            "SELECT EXISTS (SELECT FROM pg_tables WHERE tablename = 'lineitem')",
            &[],
        )
        .await?;
    let exists: bool = row.get(0);
    if exists {
        eprintln!("  TPC-H tables already exist, skipping");
        return Ok(());
    }

    let mut cmd = Command::new("bash");
    cmd.arg(repository_path("test/setup-tpch.sh"))
        .env("PGPASSWORD", &config.source_password)
        .env("SOURCE_USER", &config.source_user)
        .env("SOURCE_HOST", &config.source_host)
        .env("SOURCE_PORT", config.source_port.to_string())
        .env("SOURCE_DB", &config.source_db)
        .env("SCALE", scale.to_string());

    run_child(cmd).await
}

// ============================================
// Phase table builder
// ============================================

fn build_phases(config: &TestConfig) -> Vec<TestPhase> {
    // Clone-able config captured by each phase via move closures.
    let cfg = config.clone();

    let c0 = cfg.clone();
    let c1 = cfg.clone();
    let c1b = cfg.clone();
    let c2 = cfg.clone();
    let c2b = cfg.clone();
    let c2c = cfg.clone();
    let c3 = cfg.clone();
    let c4 = cfg.clone();
    let c4b = cfg.clone();

    vec![
        TestPhase {
            name: "T0: dvdrental (3MB, Complex Types)".into(),
            setup: Some(Box::new(|| Box::pin(setup_dvdrental()))),
            run: Some(Box::new(move || {
                let c = c0.clone();
                Box::pin(async move { run_migration(&c).await })
            })),
            verify: Some(Box::new(move || {
                let c = c1b.clone();
                Box::pin(async move { verify_migration(&c).await })
            })),
        },
        TestPhase {
            name: format!("T1: pgbench Scale {}", cfg.pgbench_scale),
            setup: Some(Box::new(move || {
                let c = c1.clone();
                let scale = c.pgbench_scale;
                Box::pin(async move { setup_pgbench(&c, scale).await })
            })),
            run: Some(Box::new(move || {
                let c = c2.clone();
                Box::pin(async move { run_migration(&c).await })
            })),
            verify: Some(Box::new(move || {
                let c = c2b.clone();
                Box::pin(async move { verify_migration(&c).await })
            })),
        },
        TestPhase {
            name: "T2: pgbench + Physical WAL capture".into(),
            setup: Some(Box::new(move || {
                let c = c2c.clone();
                let scale = c.pgbench_scale;
                Box::pin(async move { setup_pgbench(&c, scale).await })
            })),
            run: Some(Box::new(move || {
                let c = c3.clone();
                Box::pin(async move { run_physical_workload(&c, 30).await })
            })),
            verify: None,
        },
        TestPhase {
            name: "T3: IMDB (Realistic Data)".into(),
            setup: Some(Box::new(move || {
                let c = c4.clone();
                Box::pin(async move { setup_imdb(&c).await })
            })),
            run: Some(Box::new(move || {
                let c = c4b.clone();
                Box::pin(async move { run_migration(&c).await })
            })),
            verify: {
                let cc = cfg.clone();
                Some(Box::new(move || {
                    let c = cc.clone();
                    Box::pin(async move { verify_migration(&c).await })
                }))
            },
        },
        TestPhase {
            name: format!("T4: TPC-H Scale {} (Complex FKs)", cfg.tpch_scale),
            setup: {
                let cc = cfg.clone();
                let s = cfg.tpch_scale;
                Some(Box::new(move || {
                    let c = cc.clone();
                    Box::pin(async move { setup_tpch(&c, s).await })
                }))
            },
            run: {
                let cc = cfg.clone();
                Some(Box::new(move || {
                    let c = cc.clone();
                    Box::pin(async move { run_migration(&c).await })
                }))
            },
            verify: {
                let cc = cfg.clone();
                Some(Box::new(move || {
                    let c = cc.clone();
                    Box::pin(async move { verify_migration(&c).await })
                }))
            },
        },
    ]
}

// ============================================
// Main
// ============================================

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs();
    let log_dir = PathBuf::from("./test-logs").join(format!("run-{timestamp}"));
    // Pass `true` to keep seeing `println!` on terminal, or `false` for quiet long runs.
    let log_guard = StdoutTeeGuard::start(&log_dir, "harness.log", true)?;

    let config = TestConfig {
        source_host: "localhost".into(),
        source_container: std::env::var("PG_STREAM_TEST_SOURCE_CONTAINER")
            .unwrap_or_else(|_| "pg-source".into()),
        source_port: std::env::var("PG_STREAM_TEST_SOURCE_PORT")
            .unwrap_or_else(|_| "5432".into())
            .parse()
            .context("parse PG_STREAM_TEST_SOURCE_PORT")?,
        source_db: "dvdrental".into(),
        source_user: "postgres".into(),
        source_password: "test".into(),

        target_host: "localhost".into(),
        target_port: 5433,
        target_db: "dvdrental".into(),
        target_user: "postgres".into(),
        target_password: "test".into(),

        shards: 20,
        workers: 8,
        checkpoint_dir: if Path::new("rust").is_dir() {
            "checkpoints".into()
        } else {
            "../checkpoints".into()
        },

        pgbench_scale: cli.pgbench_scale,
        tpch_scale: cli.tpch_scale,
    };

    let run_outcome = tokio::select! {
        res = async {
            let phases = build_phases(&config);

            for (i, phase) in phases.iter().enumerate() {
                let phase_id = format!("t{i}");
                if cli.phase != "all" && cli.phase != phase_id {
                    continue;
                }

                println!("\n╔══════════════════════════════════════════════════════════╗");
                println!("║  {}", phase.name);
                println!("╚══════════════════════════════════════════════════════════╝");

                if let Some(setup) = &phase.setup {
                    println!("▶ Setup...");
                    setup().await.context("Setup failed")?;
                }

                if let Some(run) = &phase.run {
                    println!("▶ Run...");
                    let start = Instant::now();
                    run().await.context("Run failed")?;
                    println!("  Completed in {:?}", start.elapsed());
                }

                if let Some(verify) = &phase.verify {
                    println!("▶ Verify...");
                    verify().await.context("Verify failed")?;
                }

                println!("✓ Phase complete");
            }

            println!("\n╔══════════════════════════════════════════════════════════╗");
            println!("║  ALL REQUESTED PHASES COMPLETE                           ║");
            println!("╚══════════════════════════════════════════════════════════╝");
            Ok::<(), anyhow::Error>(())
        } => res,
        sig = tokio::signal::ctrl_c() => {
            match sig {
                Ok(()) => {
                    eprintln!("\n[signal] Received SIGINT (Ctrl+C); stopping harness and flushing logs...");
                    Ok(())
                }
                Err(err) => Err(err.into()),
            }
        }
    };
    run_outcome?;
    log_guard.finish()?;
    Ok(())
}
