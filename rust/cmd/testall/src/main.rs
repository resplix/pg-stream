use anyhow::{Context, Result, anyhow};
use clap::Parser;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Instant;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio_postgres::NoTls;

mod tee_guard;
use tee_guard::StdoutTeeGuard;

const CDC_SLOT_NAME: &str = "pg_stream_slot_pgbench";

// ============================================
// Config
// ============================================

#[derive(Debug, Clone)]
struct TestConfig {
    source_host: String,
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
    if let Some(path) = std::env::var_os("PG_STREAM_BIN") {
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

    let mut cmd = docker_exec("pg-source", &config.source_password);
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
    let mut dump_cmd = docker_exec("pg-source", &config.source_password);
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
// T2: CDC Streaming
// ============================================

async fn ensure_cdc_publication(config: &TestConfig) -> Result<()> {
    let client = connect(&config.source_url()).await?;
    let row = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)",
            &[&"pgbench_pub"],
        )
        .await?;
    if row.get::<_, bool>(0) {
        println!("  pgbench_pub already exists, reusing it");
    } else {
        client
            .batch_execute("CREATE PUBLICATION pgbench_pub FOR ALL TABLES")
            .await
            .context("creating pgbench_pub publication")?;
    }
    drop(client);

    Ok(())
}

async fn setup_cdc(config: &TestConfig, scale: i32) -> Result<()> {
    // T2 must also work as a standalone CI phase on a fresh database.
    setup_pgbench(config, scale).await?;
    ensure_cdc_publication(config).await
}

async fn drop_inactive_cdc_slot(client: &tokio_postgres::Client) -> Result<()> {
    let row = client
        .query_opt(
            "SELECT active FROM pg_replication_slots WHERE slot_name = $1",
            &[&CDC_SLOT_NAME],
        )
        .await?;
    if let Some(row) = row {
        let active: bool = row.get(0);
        if active {
            return Err(anyhow!(
                "replication slot {CDC_SLOT_NAME} is active; refusing to drop a live slot"
            ));
        }
        client
            .query_one("SELECT pg_drop_replication_slot($1)", &[&CDC_SLOT_NAME])
            .await
            .context("dropping inactive CDC test slot")?;
    }
    Ok(())
}

async fn wait_for_cdc_slot(config: &TestConfig, child: &mut Child) -> Result<()> {
    let client = connect(&config.source_url()).await?;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);

    loop {
        if let Some(status) = child.try_wait().context("checking wal-stream process")? {
            return Err(anyhow!(
                "wal-stream exited before becoming active: {status}"
            ));
        }

        let row = client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_replication_slots \
                 WHERE slot_name = $1 AND active)",
                &[&CDC_SLOT_NAME],
            )
            .await?;
        if row.get::<_, bool>(0) {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(anyhow!(
                "wal-stream slot did not become active within 30 seconds"
            ));
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

async fn run_cdc_workload(config: &TestConfig, seconds: u32) -> Result<()> {
    let client = connect(&config.source_url()).await?;
    drop_inactive_cdc_slot(&client).await?;
    drop(client);

    let mut cmd = Command::new(pg_stream_binary());
    cmd.arg("wal-stream")
        .arg("--source")
        .arg(config.source_url())
        .arg("--publication")
        .arg("pgbench_pub")
        .arg("--slot")
        .arg(CDC_SLOT_NAME)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);

    let mut child = cmd.spawn().context("starting wal-stream")?;
    let stdout = child.stdout.take().context("capturing wal-stream output")?;
    let event_reader = tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        let mut events = Vec::new();
        while let Some(line) = lines.next_line().await? {
            if line.starts_with("[INSERT]")
                || line.starts_with("[UPDATE]")
                || line.starts_with("[DELETE]")
            {
                events.push(line);
            }
        }
        Ok::<_, std::io::Error>(events)
    });
    let result = async {
        wait_for_cdc_slot(config, &mut child).await?;
        run_live_workload(config, seconds).await
    }
    .await;

    // Stop and reap the stream in both success and error paths. kill_on_drop
    // also covers cancellation when the harness receives Ctrl+C.
    let stop_result = match child.try_wait().context("checking wal-stream process")? {
        Some(status) => Err(anyhow!("wal-stream exited during the workload: {status}")),
        None => match child.kill().await {
            Ok(()) => Ok(()),
            Err(_) if child.try_wait().ok().flatten().is_some() => Ok(()),
            Err(err) => Err(err).context("stopping wal-stream"),
        },
    };

    let operation_result = match (result, stop_result) {
        (Err(err), _) => Err(err),
        (Ok(()), Err(err)) => Err(err),
        (Ok(()), Ok(())) => Ok(()),
    };

    let events = event_reader
        .await
        .context("waiting for wal-stream event collector")?
        .context("reading wal-stream events")?;

    if let Err(operation_err) = operation_result {
        let cleanup_result = async {
            let client = connect(&config.source_url()).await?;
            drop_inactive_cdc_slot(&client).await
        }
        .await;
        return match cleanup_result {
            Ok(()) => Err(operation_err),
            Err(cleanup_err) => Err(operation_err.context(format!(
                "also failed to clean up the CDC test slot: {cleanup_err}"
            ))),
        };
    }

    let pgbench_events: Vec<_> = events
        .iter()
        .filter(|line| line.contains("public.pgbench_"))
        .collect();
    let inserts = pgbench_events
        .iter()
        .filter(|line| line.starts_with("[INSERT]"))
        .count();
    let updates = pgbench_events
        .iter()
        .filter(|line| line.starts_with("[UPDATE]"))
        .count();
    if inserts == 0 || updates == 0 {
        let client = connect(&config.source_url()).await?;
        drop_inactive_cdc_slot(&client)
            .await
            .context("cleaning up CDC slot after missing decoded events")?;
        return Err(anyhow!(
            "CDC did not decode expected pgbench changes ({} events, {inserts} inserts, {updates} updates)",
            pgbench_events.len()
        ));
    }
    println!(
        "  CDC decoded {} pgbench changes ({inserts} inserts, {updates} updates)",
        pgbench_events.len()
    );
    Ok(())
}

async fn run_live_workload(config: &TestConfig, seconds: u32) -> Result<()> {
    let mut cmd = docker_exec("pg-source", &config.source_password);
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

async fn verify_cdc_stream(config: &TestConfig) -> Result<()> {
    let client = connect(&config.source_url()).await?;
    let row = client
        .query_opt(
            "SELECT \
                 pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)), \
                 pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) \
             FROM pg_replication_slots WHERE slot_name = $1",
            &[&CDC_SLOT_NAME],
        )
        .await?
        .ok_or_else(|| anyhow!("CDC replication slot {CDC_SLOT_NAME} was not found"))?;

    let retained_wal: Option<String> = row.get(0);
    let unconfirmed_wal: Option<String> = row.get(1);
    drop_inactive_cdc_slot(&client).await?;

    println!(
        "  Slot: {CDC_SLOT_NAME}, WAL retained: {}, consumer unconfirmed: {} (test slot removed)",
        retained_wal.unwrap_or_else(|| "unknown".into()),
        unconfirmed_wal.unwrap_or_else(|| "unknown".into())
    );
    Ok(())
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
    let c3b = cfg.clone();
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
            name: "T2: pgbench + Live Workload (CDC Streaming)".into(),
            setup: Some(Box::new(move || {
                let c = c2c.clone();
                let scale = c.pgbench_scale;
                Box::pin(async move { setup_cdc(&c, scale).await })
            })),
            run: Some(Box::new(move || {
                let c = c3.clone();
                Box::pin(async move { run_cdc_workload(&c, 30).await })
            })),
            verify: Some(Box::new(move || {
                let c = c3b.clone();
                Box::pin(async move { verify_cdc_stream(&c).await })
            })),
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
        source_port: 5432,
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
