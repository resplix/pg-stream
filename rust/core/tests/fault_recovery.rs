use std::{
    fs::{self, OpenOptions},
    io::Write,
};

use tempfile::tempdir;
use wal_rs::{AppendOutcome, Writer, WriterOptions};

#[test]
fn bounded_wal_trims_torn_tail_after_crash_and_preserves_sequences(
) -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let options = WriterOptions {
        max_segment_bytes: 128,
        max_payload_bytes: 64,
    };

    let retained_from = {
        let mut writer = Writer::open_bounded(dir.path(), options, 256)?;
        for seq in 0..4u64 {
            let payload = format!("lsn-frame-{seq:04}");
            assert!(matches!(
                writer.append(payload.into_bytes())?,
                AppendOutcome::WrittenNotSynced
            ));
        }
        assert!(matches!(writer.sync()?, AppendOutcome::Durable));
        writer.reclaim_before(2)?;
        let retained = writer.first_sequence_id();
        writer.append(b"durable-tail".to_vec())?;
        assert!(matches!(writer.sync()?, AppendOutcome::Durable));
        retained
    };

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
    Ok(())
}
