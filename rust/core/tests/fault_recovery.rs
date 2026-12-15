use std::{
    fs::{self, OpenOptions},
    io::{self, Write},
    net::Ipv4Addr,
    time::Duration,
};

use fault_harness::proxy::TcpProxy;
use tempfile::tempdir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};
use wal_rs::{AppendOutcome, Writer, WriterOptions};

#[tokio::test]
async fn tcp_proxy_drops_connections_injects_delay_and_recovers() -> io::Result<()> {
    timeout(Duration::from_secs(5), async {
        let upstream = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let proxy = TcpProxy::start(upstream.local_addr()?).await?;

        let mut client = TcpStream::connect(proxy.local_addr()).await?;
        let (mut srv, _) = upstream.accept().await?;
        client.write_all(b"pgwal").await?;
        let mut buf = [0u8; 5];
        srv.read_exact(&mut buf).await?;
        assert_eq!(&buf, b"pgwal");

        // Inject outage and verify active tunnel closes cleanly.
        proxy.set_available(false).await?;
        assert_eq!(client.read(&mut [0]).await.unwrap_or(0), 0);
        assert_eq!(srv.read(&mut [0]).await.unwrap_or(0), 0);

        // Restore connectivity + latency stall and verify resumption.
        proxy.set_available(true).await?;
        proxy.set_delay(Duration::from_millis(20)).await?;
        let mut resumed = TcpStream::connect(proxy.local_addr()).await?;
        let (mut srv2, _) = upstream.accept().await?;
        let started = tokio::time::Instant::now();
        resumed.write_all(b"ok").await?;
        let mut ack = [0u8; 2];
        srv2.read_exact(&mut ack).await?;
        assert_eq!(&ack, b"ok");
        assert!(started.elapsed() >= Duration::from_millis(15));

        proxy.shutdown().await?;
        Ok(())
    })
    .await?
}

#[test]
fn bounded_wal_trims_torn_tail_after_crash_and_preserves_sequences() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let options = WriterOptions {
        max_segment_bytes: 128,
        max_payload_bytes: 64,
    };

    {
        let mut writer = Writer::open_bounded(dir.path(), options, 256)?;
        for seq in 0..4u64 {
            let payload = format!("lsn-frame-{seq:04}");
            assert!(matches!(
                writer.append(payload.into_bytes())?,
                AppendOutcome::WrittenNotSynced
            ));
        }
        assert!(matches!(writer.sync()?, AppendOutcome::Durable));
        // Reclaim first segment frames before simulating an abrupt crash.
        writer.reclaim_before(2)?;
        let retained_from = writer.first_sequence_id();
        writer.append(b"durable-tail".to_vec())?;
        assert!(matches!(writer.sync()?, AppendOutcome::Durable));
        drop(writer);

        // Inject torn partial frame at the end of the latest segment to simulate SIGKILL mid-write.
        let mut segs: Vec<_> = fs::read_dir(dir.path())?
            .filter_map(|e| e.ok().map(|entry| entry.path()))
            .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("wal"))
            .collect();
        segs.sort();
        let tail = segs.last().expect("expected active wal segment");
        let mut file = OpenOptions::new().append(true).open(tail)?;
        file.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01])?;
        file.sync_all()?;
        drop(file);

        // Reopen must repair the torn tail and preserve every committed record from retained origin.
        let mut reopened = Writer::open_bounded(dir.path(), options, 256)?;
        assert_eq!(reopened.first_sequence_id(), retained_from);
        let seqs: Vec<u64> = reopened
            .replay()
            .map(|r| r.map(|f| f.sequence_id))
            .collect::<Result<_, _>>()?;
        assert_eq!(seqs, (retained_from..=4).collect::<Vec<_>>());

        let next_seq = reopened.next_sequence_id();
        reopened.append(b"resumed-after-crash".to_vec())?;
        assert!(matches!(reopened.sync()?, AppendOutcome::Durable));
        assert_eq!(reopened.durable_next_sequence_id(), next_seq + 1);
        return Ok(());
    }
}
