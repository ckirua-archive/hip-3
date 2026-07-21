use hip3_clickhouse::{event_id_for_record, ClickHouseConfig, ClickHouseWriter};
use hip3_journal::StreamId;
use hip3_types::{
    AssetContextData, AssetCtxUpdate, FeedChannel, FeedEvent, Heartbeat, JournalRecord,
    L2BookDiff, L2BookSnapshot, MarketKey, MetadataSymbol, MidsUpdate, Price, Quantity,
    RegistryDiff, RegistrySnapshot, SubscriptionAckStatus, SubscriptionKey, SubscriptionStatus,
    SymbolRegistry, Trade, TradeBatch, TradeSide, WsConnectionStatus, WsStatus,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

#[derive(Clone, Debug)]
struct CapturedRequest {
    target: String,
    query: String,
    body: String,
    status: u16,
}

#[derive(Default)]
struct MockControl {
    fail_first_feed_insert: AtomicBool,
    failures: Mutex<BTreeMap<String, VecDeque<u16>>>,
    checkpoint: Mutex<Option<String>>,
    checkpoint_selects: AtomicU64,
}

impl MockControl {
    fn fail_table(&self, table: &str, statuses: impl IntoIterator<Item = u16>) {
        self.failures
            .lock()
            .expect("mock failure mutex")
            .insert(table.to_owned(), statuses.into_iter().collect());
    }
}

struct MockClickHouse {
    address: String,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    control: Arc<MockControl>,
    task: JoinHandle<()>,
}

impl MockClickHouse {
    async fn start(fail_first_feed_insert: bool) -> Self {
        let control = Arc::new(MockControl::default());
        control
            .fail_first_feed_insert
            .store(fail_first_feed_insert, Ordering::Release);
        Self::start_with_control(control).await
    }

    async fn start_with_control(control: Arc<MockControl>) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("loopback listener");
        let address = listener.local_addr().expect("listener address").to_string();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&requests);
        let request_control = Arc::clone(&control);
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let captured = Arc::clone(&captured);
                let control = Arc::clone(&request_control);
                tokio::spawn(async move {
                    serve_request(stream, captured, control).await;
                });
            }
        });
        Self { address, requests, control, task }
    }

    fn port(&self) -> u16 {
        self.address
            .rsplit_once(':')
            .expect("loopback address has port")
            .1
            .parse()
            .expect("port is numeric")
    }

    async fn stop(self) -> Vec<CapturedRequest> {
        self.task.abort();
        let _ = self.task.await;
        Arc::try_unwrap(self.requests)
            .expect("mock requests have no remaining owners")
            .into_inner()
            .expect("request capture mutex")
    }

    fn checkpoint_selects(&self) -> u64 {
        self.control.checkpoint_selects.load(Ordering::Acquire)
    }
}

async fn serve_request(
    mut stream: TcpStream,
    captured: Arc<Mutex<Vec<CapturedRequest>>>,
    control: Arc<MockControl>,
) {
    let mut bytes = Vec::new();
    let header_end = loop {
        let mut chunk = [0_u8; 4096];
        let read = match stream.read(&mut chunk).await {
            Ok(read) => read,
            Err(_) => return,
        };
        if read == 0 {
            return;
        }
        bytes.extend_from_slice(&chunk[..read]);
        if let Some(end) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
            break end + 4;
        }
    };
    let headers = String::from_utf8_lossy(&bytes[..header_end]).into_owned();
    let content_length = headers
        .lines()
        .find_map(|line| line.strip_prefix("Content-Length:").or_else(|| line.strip_prefix("content-length:")))
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(0);
    while bytes.len() < header_end + content_length {
        let mut chunk = [0_u8; 4096];
        let read = match stream.read(&mut chunk).await {
            Ok(read) => read,
            Err(_) => return,
        };
        if read == 0 {
            return;
        }
        bytes.extend_from_slice(&chunk[..read]);
    }
    let request_head = headers.lines().next().unwrap_or_default();
    let target = request_head.split_whitespace().nth(1).unwrap_or_default().to_owned();
    let query = target
        .split_once("?query=")
        .map_or_else(String::new, |(_, query)| percent_decode(query));
    let body = String::from_utf8_lossy(&bytes[header_end..header_end + content_length]).into_owned();
    let table = query_table(&query);
    let is_select = query.trim_start().starts_with("SELECT");
    let is_insert = query.trim_start().starts_with("INSERT");
    let mut status = 200;
    if is_insert {
        if let Some(table) = table {
            if let Some(failures) = control.failures.lock().expect("mock failure mutex").get_mut(table) {
                if let Some(next) = failures.pop_front() {
                    status = next;
                }
            }
            if table == "feed_events"
                && control
                    .fail_first_feed_insert
                    .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                status = 503;
            }
            if status == 200 && table == "journal_checkpoints" {
                if let Some(line) = body.lines().find(|line| !line.trim().is_empty()) {
                    *control.checkpoint.lock().expect("mock checkpoint mutex") = Some(line.to_owned());
                }
            }
        }
    }
    let response_body = if is_select && query.contains("journal_checkpoints") {
        control.checkpoint_selects.fetch_add(1, Ordering::AcqRel);
        control
            .checkpoint
            .lock()
            .expect("mock checkpoint mutex")
            .clone()
            .unwrap_or_default()
    } else {
        String::new()
    };
    captured.lock().expect("request capture mutex").push(CapturedRequest {
        target,
        query,
        body,
        status,
    });
    let reason = if status == 200 { "OK" } else { "Service Unavailable" };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        response_body.len(),
        response_body
    );
    let _ = stream.write_all(response.as_bytes()).await;
}

fn query_table(query: &str) -> Option<&str> {
    let (_, remainder) = query.split_once("`.")?;
    remainder.strip_prefix('`')?.split('`').next()
}

fn percent_decode(value: &str) -> String {
    let mut output = String::with_capacity(value.len());
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => output.push(' '),
            b'%' if index + 2 < bytes.len() => {
                let high = (bytes[index + 1] as char).to_digit(16);
                let low = (bytes[index + 2] as char).to_digit(16);
                if let (Some(high), Some(low)) = (high, low) {
                    output.push((high * 16 + low) as u8 as char);
                    index += 2;
                } else {
                    output.push('%');
                }
            }
            byte => output.push(byte as char),
        }
        index += 1;
    }
    output
}

fn config(port: u16) -> ClickHouseConfig {
    ClickHouseConfig {
        host: "localhost".to_owned(),
        port,
        user: "fixture-user".to_owned(),
        password: "fixture-password".to_owned(),
        database: "fixture_db".to_owned(),
        queue_capacity: 16,
        batch_size: 1,
        flush_interval: Duration::from_millis(5),
    }
}
fn config_with(port: u16, queue_capacity: usize, batch_size: usize) -> ClickHouseConfig {
    ClickHouseConfig {
        queue_capacity,
        batch_size,
        ..config(port)
    }
}

fn temporary_root(label: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!(
        "hip3-clickhouse-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock")
            .as_nanos()
    ));
    fs::create_dir_all(&root).expect("temporary replay root");
    root
}

fn write_frames(root: &Path, stream: StreamId, payloads: &[Vec<u8>]) {
    let day = root.join("2024-01-01");
    fs::create_dir_all(&day).expect("journal day");
    let mut bytes = Vec::new();
    for payload in payloads {
        bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        bytes.extend_from_slice(payload);
    }
    fs::write(day.join(stream.file_name()), bytes).expect("journal stream");
}

fn projection_records() -> Vec<JournalRecord<FeedEvent>> {
    let registry = SymbolRegistry::complete_universe([
        MetadataSymbol::hype_perp(0, 2),
        MetadataSymbol::hype_spot(107, 2),
    ])
    .expect("fixture registry");
    let mut records = event_records();
    records.extend([
        JournalRecord::from_event(FeedEvent::L2BookDiff(L2BookDiff {
            market: MarketKey::hype_perp(),
            base_sequence: 1,
            sequence: 2,
            bids: Vec::new(),
            asks: Vec::new(),
            received_at_ms: 1_700_000_000_071,
            exchange_ts_ms: Some(1_700_000_000_070),
        })),
        JournalRecord::from_event(FeedEvent::SymbolsSnapshot {
            snapshot: RegistrySnapshot { symbols: registry.snapshot().symbols },
            received_at_ms: 1_700_000_000_081,
        }),
        JournalRecord::from_event(FeedEvent::SymbolsDiff {
            diff: RegistryDiff::default(),
            received_at_ms: 1_700_000_000_091,
        }),
    ]);
    records
}
fn request_rows(requests: &[CapturedRequest], table: &str) -> Vec<serde_json::Value> {
    requests
        .iter()
        .filter(|request| request.status == 200 && request.query.contains(&format!("`{table}`")) && !request.body.is_empty())
        .flat_map(|request| request.body.lines())
        .map(|line| serde_json::from_str(line).expect("JSONEachRow row"))
        .collect()
}

#[tokio::test]
async fn every_normalized_projection_has_raw_rows_and_event_id_joins() {
    let mock = MockClickHouse::start(false).await;
    let writer = ClickHouseWriter::connect(config(mock.port())).await.expect("connect");
    let records = projection_records();
    let expected_ids = records.iter().map(event_id_for_record).collect::<BTreeSet<_>>();
    for record in records {
        assert!(writer.try_enqueue(record));
    }
    let stats = writer.shutdown().await.expect("shutdown drains queue");
    let requests = mock.stop().await;
    assert_eq!(stats.written, 18, "all accepted rows are durable");

    let raw = request_rows(&requests, "feed_events");
    let raw_ids = raw
        .iter()
        .map(|row| row["event_id"].as_str().expect("raw event_id").to_owned())
        .collect::<BTreeSet<_>>();
    assert_eq!(raw.len(), 10);
    assert_eq!(raw_ids, expected_ids);
    let mut typed_ids = BTreeSet::new();
    for (table, expected) in [
        ("mids", 1),
        ("asset_contexts", 1),
        ("trades", 1),
        ("book_snapshots", 2),
        ("subscription_events", 1),
        ("feed_status", 2),
    ] {
        let rows = request_rows(&requests, table);
        assert_eq!(rows.len(), expected, "{table} typed row count");
        for row in rows {
            let event_id = row["event_id"].as_str().expect("typed event_id");
            assert!(raw_ids.contains(event_id), "{table} event_id joins feed_events");
            typed_ids.insert(event_id.to_owned());
        }
    }
    let raw_only_ids = raw
        .iter()
        .filter(|row| {
            row["payload"]
                .as_str()
                .is_some_and(|payload| payload.contains("SymbolsSnapshot") || payload.contains("SymbolsDiff"))
        })
        .map(|row| row["event_id"].as_str().expect("raw-only event_id").to_owned())
        .collect::<BTreeSet<_>>();
    assert_eq!(raw_only_ids.len(), 2, "both symbol events are retained raw-only");
    assert!(raw_only_ids.is_disjoint(&typed_ids), "raw-only events have no typed projections");
}

fn mids_record() -> JournalRecord<FeedEvent> {
    JournalRecord::from_event(FeedEvent::Mids(MidsUpdate {
        market: hip3_types::MarketKey::hype_perp(),
        mid: Price::new(10725, 2),
        exchange_ts_ms: Some(1_700_000_000_000),
        received_at_ms: 1_700_000_000_001,
    }))
}
fn event_records() -> Vec<JournalRecord<FeedEvent>> {
    vec![
        mids_record(),
        JournalRecord::from_event(FeedEvent::AssetCtx(AssetCtxUpdate {
            market: MarketKey::hype_perp(),
            context: AssetContextData::default(),
            exchange_ts_ms: Some(1_700_000_000_010),
            received_at_ms: 1_700_000_000_011,
        })),
        JournalRecord::from_event(FeedEvent::Trades(TradeBatch {
            market: MarketKey::hype_perp(),
            trades: vec![Trade {
                trade_id: Some("trade-1".to_owned()),
                price: Price::new(10725, 2),
                size: Quantity::new(1, 0),
                side: TradeSide::Buy,
                exchange_ts_ms: Some(1_700_000_000_020),
            }],
            exchange_ts_ms: Some(1_700_000_000_020),
            received_at_ms: 1_700_000_000_021,
        })),
        JournalRecord::from_event(FeedEvent::L2BookSnapshot(L2BookSnapshot {
            market: MarketKey::hype_perp(),
            bids: Vec::new(),
            asks: Vec::new(),
            sequence: Some(1),
            exchange_ts_ms: Some(1_700_000_000_030),
            received_at_ms: 1_700_000_000_031,
        })),
        JournalRecord::from_event(FeedEvent::SubscriptionStatus(SubscriptionStatus {
            key: SubscriptionKey::global(FeedChannel::AllMids { dex: None }),
            status: SubscriptionAckStatus::Subscribed,
            received_at_ms: 1_700_000_000_041,
            detail: None,
        })),
        JournalRecord::from_event(FeedEvent::WsStatus(WsStatus {
            status: WsConnectionStatus::Connected,
            received_at_ms: 1_700_000_000_051,
            detail: None,
        })),
        JournalRecord::from_event(FeedEvent::Heartbeat(Heartbeat {
            received_at_ms: 1_700_000_000_061,
            exchange_ts_ms: Some(1_700_000_000_060),
        })),
    ]
}

#[tokio::test]
async fn writer_uses_url_json_each_row_and_shared_event_id_with_retry() {
    let mock = MockClickHouse::start(true).await;
    let writer = ClickHouseWriter::connect(config(mock.port()))
        .await
        .expect("writer should initialize against HTTP mock");
    let registry = SymbolRegistry::complete_universe([
        MetadataSymbol::hype_perp(0, 2),
        MetadataSymbol::hype_spot(107, 2),
    ])
    .expect("fixture registry");
    writer
        .sync_instruments(&registry.snapshot(), 1_700_000_000_002)
        .await
        .expect("instrument insert should succeed");
    let records = event_records();
    let expected_ids = records
        .iter()
        .map(event_id_for_record)
        .collect::<BTreeSet<_>>();
    for record in records {
        assert!(writer.try_enqueue(record));
    }
    let stats = writer.shutdown().await.expect("writer should drain before shutdown");
    let requests = mock.stop().await;

    assert!(stats.written >= 2, "raw and typed rows should eventually succeed: {stats:?}");
    assert!(stats.retried >= 1, "the transient feed insert should be retried: {stats:?}");
    assert!(requests.iter().all(|request| request.target.starts_with("/?query=")));
    let inserts = requests
        .iter()
        .filter(|request| request.query.contains("INSERT INTO"))
        .collect::<Vec<_>>();
    assert!(!inserts.is_empty());
    assert!(inserts.iter().all(|request| request.query.contains("FORMAT JSONEachRow")));
    assert!(inserts.iter().all(|request| request.query.contains("`fixture_db`.")));

    let raw = inserts
        .iter()
        .find(|request| request.query.contains("`feed_events`") && !request.body.is_empty())
        .expect("raw event insert");
    let typed = inserts
        .iter()
        .find(|request| request.query.contains("`mids`") && !request.body.is_empty())
        .expect("typed mids insert");
    let raw_row: serde_json::Value = serde_json::from_str(raw.body.lines().next().expect("raw row"))
        .expect("raw JSONEachRow payload");
    let raw_ids = inserts
        .iter()
        .filter(|request| request.query.contains("`feed_events`") && !request.body.is_empty())
        .flat_map(|request| request.body.lines())
        .map(|line| {
            let row: serde_json::Value = serde_json::from_str(line).expect("raw row JSON");
            row["event_id"].as_str().expect("raw event ID").to_owned()
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(raw_ids, expected_ids);
    assert_eq!(raw_ids.len(), expected_ids.len(), "feed_events row count");
    assert!(raw_ids.iter().all(|event_id| !event_id.is_empty()));

    for (table, expected_rows) in [
        ("mids", 1),
        ("asset_contexts", 1),
        ("trades", 1),
        ("book_snapshots", 1),
        ("subscription_events", 1),
        ("feed_status", 2),
    ] {
        let marker = format!("`{table}`");
        let rows = inserts
            .iter()
            .filter(|request| request.query.contains(&marker) && !request.body.is_empty())
            .flat_map(|request| request.body.lines())
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line).expect("typed row JSON")
            })
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), expected_rows, "{table} row count");
        for row in rows {
            let event_id = row["event_id"].as_str().expect("typed event ID");
            assert!(!event_id.is_empty(), "{table} event_id must be nonempty");
            assert!(raw_ids.contains(event_id), "{table} event_id must match raw row");
        }
    }
    let typed_row: serde_json::Value = serde_json::from_str(typed.body.lines().next().expect("typed row"))
        .expect("typed JSONEachRow payload");
    assert_eq!(raw_row["event_id"], typed_row["event_id"]);
    assert!(!raw_row["event_id"].as_str().expect("raw event id").is_empty());
    assert_eq!(raw_row["received_at_ms"], 1_700_000_000_001_u64);
    assert_eq!(typed_row["instrument_key"], "perp:HYPE");
    assert!(requests.iter().any(|request| request.status == 503));
}

#[tokio::test]
async fn replay_advances_checkpoint_only_after_success_or_dead_letter_and_resumes() {
    let control = Arc::new(MockControl::default());
    let mock = MockClickHouse::start_with_control(Arc::clone(&control)).await;
    let root = temporary_root("replay");
    let valid = mids_record();
    let valid_payload = rmp_serde::to_vec_named(&valid).expect("messagepack record");
    write_frames(&root, StreamId::Mids, &[vec![0xff], valid_payload]);

    let writer = ClickHouseWriter::connect(config_with(mock.port(), 4, 1)).await.expect("connect");
    let outcome = writer
        .replay_journal(&root, StreamId::Mids)
        .await
        .expect("replay completes with durable dead letter");
    assert_eq!(outcome.accepted, 1);
    assert_eq!(outcome.rejected, 1);
    assert!(outcome.checkpoint_advanced);

    let resumed = writer
        .replay_journal(&root, StreamId::Mids)
        .await
        .expect("checkpointed replay resumes");
    assert_eq!(resumed.accepted, 0);
    assert_eq!(resumed.rejected, 0);
    let stats = writer.shutdown().await.expect("shutdown");
    let checkpoint_selects = mock.checkpoint_selects();
    let requests = mock.stop().await;
    fs::remove_dir_all(&root).expect("remove replay root");

    assert_eq!(stats.written, 2, "only the valid raw and typed rows are written");
    assert_eq!(stats.failed, 1, "malformed frame is one failed event");
    assert_eq!(stats.dead_lettered, 1);
    assert_eq!(stats.checkpoints_advanced, 2);
    assert!(checkpoint_selects >= 4, "replay and resume issue checkpoint SELECTs");
    assert_eq!(request_rows(&requests, "feed_events").len(), 1);
    assert_eq!(request_rows(&requests, "mids").len(), 1);
    assert_eq!(request_rows(&requests, "journal_dead_letters").len(), 1);
    let first_dead_letter = requests
        .iter()
        .position(|request| request.status == 200 && request.query.contains("`journal_dead_letters`") && !request.body.is_empty())
        .expect("dead letter request");
    let first_checkpoint = requests
        .iter()
        .position(|request| request.status == 200 && request.query.contains("`journal_checkpoints`") && !request.body.is_empty())
        .expect("checkpoint request");
    assert!(first_checkpoint > first_dead_letter, "dead letter is durable before checkpoint acknowledgement");
    let checkpoints = request_rows(&requests, "journal_checkpoints");
    assert_eq!(checkpoints.len(), 2);
    assert_eq!(checkpoints[0]["stream"], "feed-mids");
    assert_eq!(checkpoints[1]["stream"], "feed-mids");
    assert_ne!(checkpoints[0]["offset"], checkpoints[1]["offset"]);
}

#[tokio::test]
async fn transient_exhaustion_and_permanent_failure_are_dead_lettered_without_unaccounted_events() {
    let control = Arc::new(MockControl::default());
    control.fail_table("mids", [503, 503, 503, 400]);
    let mock = MockClickHouse::start_with_control(Arc::clone(&control)).await;
    let writer = ClickHouseWriter::connect(config(mock.port())).await.expect("connect");
    assert!(writer.try_enqueue(mids_record()));
    assert!(writer.try_enqueue(mids_record()));
    let stats = writer.shutdown().await.expect("shutdown");
    let requests = mock.stop().await;

    assert_eq!(stats.enqueued, 4, "each mids event contributes raw and typed rows");
    assert_eq!(stats.failed, 4, "both events account for raw plus typed rows");
    assert_eq!(stats.dead_lettered, 2, "each failed event has one durable dead letter");
    assert_eq!(stats.retried, 2, "only the 503 attempts are retried");
    assert_eq!(request_rows(&requests, "journal_dead_letters").len(), 2);
    assert_eq!(request_rows(&requests, "feed_events").len(), 2);
    assert_eq!(request_rows(&requests, "mids").len(), 0, "no typed row survives failure: {requests:?}");
}

#[tokio::test]
async fn bounded_queue_reports_dropped_rows_and_shutdown_drains_accepted_rows() {
    let control = Arc::new(MockControl::default());
    control.fail_table("feed_events", std::iter::repeat_n(503, 128));
    let mock = MockClickHouse::start_with_control(Arc::clone(&control)).await;
    let writer = ClickHouseWriter::connect(config_with(mock.port(), 1, 1)).await.expect("connect");
    let mut accepted = 0_u64;
    let mut dropped = 0_u64;
    for _ in 0..32 {
        if writer.try_enqueue(mids_record()) {
            accepted += 1;
        } else {
            dropped += 1;
        }
    }
    assert!(dropped > 0, "bounded channel must reject excess events");
    let stats = writer.shutdown().await.expect("shutdown drains queued events");
    let requests = mock.stop().await;
    assert_eq!(stats.enqueued, accepted * 2);
    assert_eq!(stats.dropped, dropped * 2, "drop accounting is by raw and typed rows");
    assert_eq!(stats.dead_lettered, accepted);
    assert_eq!(request_rows(&requests, "journal_dead_letters").len() as u64, accepted);
}

#[tokio::test]
async fn shutdown_drains_without_checkpoint_or_unaccounted_rows() {
    let mock = MockClickHouse::start(false).await;
    let writer = ClickHouseWriter::connect(config(mock.port())).await.expect("connect");
    assert!(writer.try_enqueue(mids_record()));
    let stats = writer.shutdown().await.expect("shutdown drains accepted event");
    let requests = mock.stop().await;
    assert_eq!(stats.enqueued, 2);
    assert_eq!(stats.written, 2);
    assert_eq!(stats.failed, 0);
    assert_eq!(request_rows(&requests, "feed_events").len(), 1);
    assert_eq!(request_rows(&requests, "mids").len(), 1);
    assert!(request_rows(&requests, "journal_checkpoints").is_empty());
    assert!(request_rows(&requests, "journal_dead_letters").is_empty());
}
