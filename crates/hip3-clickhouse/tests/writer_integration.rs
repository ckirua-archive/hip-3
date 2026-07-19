use hip3_clickhouse::{event_id_for_record, ClickHouseConfig, ClickHouseWriter};
use hip3_types::{
    AssetContextData, AssetCtxUpdate, FeedChannel, FeedEvent, Heartbeat, JournalRecord,
    L2BookSnapshot, MarketKey, MetadataSymbol, MidsUpdate, Price, Quantity, SubscriptionAckStatus,
    SubscriptionKey, SubscriptionStatus, SymbolRegistry, Trade, TradeBatch, TradeSide, WsConnectionStatus,
    WsStatus,
};
use std::collections::BTreeSet;
use std::sync::{
    atomic::{AtomicBool, Ordering},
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

struct MockClickHouse {
    address: String,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    task: JoinHandle<()>,
}

impl MockClickHouse {
    async fn start(fail_first_feed_insert: bool) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("loopback listener");
        let address = listener.local_addr().expect("listener address").to_string();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&requests);
        let fail_first = Arc::new(AtomicBool::new(fail_first_feed_insert));
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let captured = Arc::clone(&captured);
                let fail_first = Arc::clone(&fail_first);
                tokio::spawn(async move {
                    serve_request(stream, captured, fail_first).await;
                });
            }
        });
        Self { address, requests, task }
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
}

async fn serve_request(
    mut stream: TcpStream,
    captured: Arc<Mutex<Vec<CapturedRequest>>>,
    fail_first: Arc<AtomicBool>,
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
    let should_fail = query.contains("INSERT INTO")
        && query.contains("feed_events")
        && fail_first.compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire).is_ok();
    let status = if should_fail { 503 } else { 200 };
    captured.lock().expect("request capture mutex").push(CapturedRequest {
        target,
        query,
        body,
        status,
    });
    let reason = if status == 200 { "OK" } else { "Service Unavailable" };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    let _ = stream.write_all(response.as_bytes()).await;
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
        host: "127.0.0.1".to_owned(),
        port,
        user: "fixture-user".to_owned(),
        password: "fixture-password".to_owned(),
        database: "fixture_db".to_owned(),
        queue_capacity: 16,
        batch_size: 1,
        flush_interval: Duration::from_millis(5),
    }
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
