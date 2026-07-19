use hip3_journal::{encode_named, read_frames_from_bytes, read_records_from_path, JournalConfig, JournalWriter};
use hip3_types::{JournalRecord, JournalSource, MarketKey};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct SamplePayload {
    name: String,
    value: u64,
}

fn temp_dir(label: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "hip3-journal-{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).expect("create isolated journal test directory");
    path
}

fn stream_path(root: &std::path::Path, file_name: &str) -> PathBuf {
    let day = std::fs::read_dir(root)
        .expect("read journal root")
        .map(|entry| entry.expect("read journal day entry").path())
        .find(|path| path.is_dir())
        .expect("journal writer creates a day directory");
    day.join(file_name)
}

#[tokio::test]
async fn writer_round_trips_named_messagepack_records() {
    let root = temp_dir("round-trip");
    let record = JournalRecord::new(
        1_700_000_000_123,
        Some(1_700_000_000_000),
        JournalSource::Trades,
        Some(MarketKey::hip3_perp("dex", "COIN")),
        SamplePayload { name: "trade".to_owned(), value: 42 },
    );
    let config = JournalConfig {
        flush_interval: Duration::from_secs(60),
        flush_bytes: usize::MAX,
        ..JournalConfig::default()
    };
    let writer = JournalWriter::open_with_config(&root, config).await.expect("open journal");

    assert!(writer.try_enqueue(record.clone()).expect("enqueue record"));
    writer.flush().await.expect("flush journal");
    let stats = writer.shutdown().await.expect("shutdown journal");
    assert_eq!(stats.enqueued, 1);
    assert_eq!(stats.written, 1);
    assert_eq!(stats.dropped, 0);

    let path = stream_path(&root, "feed-trades.msgpack");
    let records: Vec<JournalRecord<SamplePayload>> = read_records_from_path(path).expect("read journal records");
    assert_eq!(records, vec![record]);
    std::fs::remove_dir_all(root).expect("remove journal test directory");
}

#[tokio::test]
async fn shutdown_drains_all_accepted_frames_before_returning() {
    let root = temp_dir("shutdown-drain");
    let config = JournalConfig {
        queue_capacity: 32,
        flush_interval: Duration::from_secs(60),
        flush_bytes: usize::MAX,
        ..JournalConfig::default()
    };
    let writer = JournalWriter::open_with_config(&root, config).await.expect("open journal");
    let expected: Vec<_> = (0_u64..8)
        .map(|value| {
            JournalRecord::new(
                value,
                None,
                JournalSource::Status,
                None,
                SamplePayload { name: format!("status-{value}"), value },
            )
        })
        .collect();

    for record in &expected {
        assert!(writer.try_enqueue(record.clone()).expect("enqueue accepted frame"));
    }
    let stats = writer.shutdown().await.expect("shutdown drains journal");

    assert_eq!(stats.enqueued, expected.len() as u64);
    assert_eq!(stats.written, expected.len() as u64);
    assert_eq!(stats.dropped, 0);
    assert_eq!(stats.write_errors, 0);
    let path = stream_path(&root, "feed-status.msgpack");
    let records: Vec<JournalRecord<SamplePayload>> = read_records_from_path(path).expect("read drained records");
    assert_eq!(records, expected);
    std::fs::remove_dir_all(root).expect("remove journal test directory");
}

#[tokio::test]
async fn closed_enqueue_is_rejected_and_counted_as_dropped() {
    let root = temp_dir("closed-enqueue");
    let writer = JournalWriter::open_with_config(
        &root,
        JournalConfig {
            flush_interval: Duration::from_secs(60),
            flush_bytes: usize::MAX,
            ..JournalConfig::default()
        },
    )
    .await
    .expect("open journal");
    let queue = writer.queue().clone();
    queue.close();

    let result = writer.try_enqueue(JournalRecord::new(
        1,
        None,
        JournalSource::Status,
        None,
        SamplePayload { name: "closed".to_owned(), value: 1 },
    ));
    assert!(matches!(result, Err(hip3_journal::EnqueueError::Closed)));
    let queued = writer.stats();
    assert_eq!(queued.enqueued, 0);
    assert_eq!(queued.written, 0);
    assert_eq!(queued.dropped, 1);
    assert_eq!(queued.write_errors, 0);
    assert_eq!(queue.stats().dropped, 1);
    assert!(queue.stats().closed);

    let stats = writer.shutdown().await.expect("shutdown closed journal");
    assert_eq!(stats.enqueued, 0);
    assert_eq!(stats.written, 0);
    assert_eq!(stats.dropped, 1);
    assert_eq!(stats.write_errors, 0);
    std::fs::remove_dir_all(root).expect("remove journal test directory");
}

#[tokio::test]
async fn flush_and_sync_make_accepted_frames_readable_before_shutdown() {
    let root = temp_dir("flush-sync");
    let config = JournalConfig {
        flush_interval: Duration::from_secs(60),
        flush_bytes: usize::MAX,
        ..JournalConfig::default()
    };
    let writer = JournalWriter::open_with_config(&root, config).await.expect("open journal");
    let first = JournalRecord::new(
        1,
        None,
        JournalSource::Status,
        None,
        SamplePayload { name: "flush".to_owned(), value: 1 },
    );
    let second = JournalRecord::new(
        2,
        None,
        JournalSource::Status,
        None,
        SamplePayload { name: "sync".to_owned(), value: 2 },
    );
    assert!(writer.try_enqueue(first.clone()).expect("enqueue flush frame"));
    writer.flush().await.expect("flush userspace buffers");
    let path = stream_path(&root, "feed-status.msgpack");
    let after_flush: Vec<JournalRecord<SamplePayload>> =
        read_records_from_path(&path).expect("read flushed frame");
    assert_eq!(after_flush, vec![first.clone()]);

    assert!(writer.try_enqueue(second.clone()).expect("enqueue sync frame"));
    writer.sync().await.expect("sync append file");
    let after_sync: Vec<JournalRecord<SamplePayload>> =
        read_records_from_path(&path).expect("read synced frames");
    assert_eq!(after_sync, vec![first, second]);

    let stats = writer.shutdown().await.expect("shutdown flushed journal");
    assert_eq!(stats.enqueued, 2);
    assert_eq!(stats.written, 2);
    assert_eq!(stats.dropped, 0);
    assert_eq!(stats.write_errors, 0);
    std::fs::remove_dir_all(root).expect("remove journal test directory");
}

#[test]
fn frame_reader_ignores_incomplete_final_header_and_payload() {
    let first = encode_named(&SamplePayload { name: "first".to_owned(), value: 1 }, 1024).expect("encode first");
    let second = encode_named(&SamplePayload { name: "second".to_owned(), value: 2 }, 1024).expect("encode second");
    let mut payload_tail = (first.len() as u32).to_be_bytes().to_vec();
    payload_tail.extend_from_slice(&first);
    payload_tail.extend_from_slice(&(second.len() as u32).to_be_bytes());
    payload_tail.extend_from_slice(&second[..second.len() - 1]);
    let frames = read_frames_from_bytes(&payload_tail).expect("read incomplete payload tail");
    assert_eq!(frames, vec![first.clone()]);

    let mut header_tail = (first.len() as u32).to_be_bytes().to_vec();
    header_tail.extend_from_slice(&first);
    header_tail.extend_from_slice(&[0, 0, 0]);
    let frames = read_frames_from_bytes(&header_tail).expect("read incomplete header tail");
    assert_eq!(frames, vec![first]);
}

#[tokio::test]
async fn bounded_try_enqueue_reports_drops_and_writes_without_waiting() {
    let root = temp_dir("bounded-queue");
    let config = JournalConfig {
        queue_capacity: 1,
        flush_interval: Duration::from_secs(60),
        flush_bytes: usize::MAX,
        ..JournalConfig::default()
    };
    let writer = JournalWriter::open_with_config(&root, config).await.expect("open journal");

    for value in 0..8 {
        let accepted = writer
            .try_enqueue(JournalRecord::new(
                value,
                None,
                JournalSource::Status,
                None,
                SamplePayload { name: format!("status-{value}"), value },
            ))
            .expect("bounded enqueue remains non-blocking");
        assert!(accepted);
    }
    let queued = writer.stats();
    assert_eq!(queued.enqueued, 8);
    assert_eq!(queued.written, 0);
    assert_eq!(queued.dropped, 7);
    assert_eq!(queued.write_errors, 0);

    writer.flush().await.expect("flush bounded journal");
    let stats = writer.shutdown().await.expect("shutdown bounded journal");
    assert_eq!(stats.enqueued, 8);
    assert_eq!(stats.written, 1);
    assert_eq!(stats.dropped, 7);
    assert_eq!(stats.write_errors, 0);
    let path = stream_path(&root, "feed-status.msgpack");
    let records: Vec<JournalRecord<SamplePayload>> =
        read_records_from_path(path).expect("read final overflow survivor");
    assert_eq!(
        records,
        vec![JournalRecord::new(
            7,
            None,
            JournalSource::Status,
            None,
            SamplePayload { name: "status-7".to_owned(), value: 7 },
        )]
    );

    std::fs::remove_dir_all(root).expect("remove journal test directory");
}
