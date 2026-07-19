use hip3_feed::{
    read_named, write_named, ApplyResult, FeedCore, FeedEventFanout, FeedFrame, FeedRequest,
    FeedRequestEnvelope, FeedResponse, FeedResponseEnvelope, FeedTcpServer,
};
use hip3_types::{
    BookLevel, FeedChannel, FeedEvent, L2BookSnapshot, MarketKey, MetadataSymbol, MidsUpdate,
    Price, Quantity, RegistrySnapshot, SubscriptionKey, SymbolRegistry,
};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::RwLock;
use tokio::time::{timeout, Duration};

fn fixture_snapshot() -> RegistrySnapshot {
    SymbolRegistry::complete_universe([
        MetadataSymbol::primary_perp("HYPE", 159, 2),
        MetadataSymbol::hype_spot(107, 2),
        MetadataSymbol::hip3_perp("xyz", "TSLA", 1, 0, 2),
        MetadataSymbol::hip3_perp("otherdex", "COIN", 2, 0, 2),
    ])
    .expect("fixture registry must be complete")
    .snapshot()
}

fn level(price: i128, size: i128) -> BookLevel {
    BookLevel {
        price: Price::new(price, 2),
        size: Quantity::new(size, 2),
    }
}

fn fixture_core() -> FeedCore {
    let mut core = FeedCore::new(fixture_snapshot()).expect("fixture core must be accepted");
    let hype = MarketKey::hype_perp();
    let hype_spot = MarketKey::hype_spot(107);
    let hip3 = MarketKey::hip3_perp("xyz", "TSLA");

    for (market, mid, exchange_ts_ms, received_at_ms) in [
        (hype.clone(), 123_456, Some(7_000), 7_100),
        (hype_spot, 123_400, Some(7_001), 7_101),
        (hip3, 456_700, Some(7_002), 7_102),
    ] {
        core.apply(FeedEvent::Mids(MidsUpdate {
            market,
            mid: Price::new(mid, 2),
            exchange_ts_ms,
            received_at_ms,
        }))
        .expect("fixture mid must apply");
    }

    core.apply(FeedEvent::L2BookSnapshot(L2BookSnapshot {
        market: hype,
        bids: vec![level(123_400, 5)],
        asks: vec![level(123_500, 4)],
        sequence: Some(7),
        exchange_ts_ms: Some(7_003),
        received_at_ms: 7_103,
    }))
    .expect("fixture book must apply");
    core
}

async fn next_frame(stream: &mut TcpStream) -> FeedFrame {
    timeout(Duration::from_secs(1), read_named::<_, FeedFrame>(stream))
        .await
        .expect("server response should arrive")
        .expect("server stream should remain readable")
        .expect("server should send a complete frame")
}

async fn request(stream: &mut TcpStream, id: u64, request: FeedRequest) -> FeedResponseEnvelope {
    write_named(stream, &FeedRequestEnvelope::new(id, request))
        .await
        .expect("request frame should be written");
    loop {
        match next_frame(stream).await {
            FeedFrame::Response(response) if response.id.0 == id => return response,
            FeedFrame::Response(_) => panic!("server returned an unexpected response ID"),
            FeedFrame::Event(_) => continue,
            FeedFrame::Request(_) => panic!("server must not echo request frames"),
        }
    }
}

#[tokio::test]
async fn tcp_server_serves_correlated_queries_and_nonblocking_subscribed_events() {
    let fanout = FeedEventFanout::new(8);
    let core = Arc::new(RwLock::new(fixture_core()));
    let bound = FeedTcpServer::bind("127.0.0.1:0", Arc::clone(&core), fanout)
        .await
        .expect("ephemeral localhost listener should bind");
    let address = bound.local_addr().expect("bound listener should expose its address");
    let server = bound.server();
    let serve_task = tokio::spawn(bound.serve());
    let mut client = TcpStream::connect(address)
        .await
        .expect("client should connect to ephemeral listener");

    let ping = request(&mut client, 1, FeedRequest::ping()).await;
    assert_eq!(ping.id.0, 1);
    assert!(matches!(ping.response, FeedResponse::Pong));

    let symbols = request(&mut client, 2, FeedRequest::get_symbols()).await;
    assert_eq!(symbols.id.0, 2);
    let symbols = match symbols.response {
        FeedResponse::SymbolsSnapshot { snapshot } => snapshot,
        other => panic!("unexpected symbols response: {other:?}"),
    };
    assert_eq!(symbols.symbols.len(), 4);
    assert!(symbols.symbols.iter().any(|symbol| symbol.key == MarketKey::hype_perp()));
    assert!(symbols.symbols.iter().any(|symbol| symbol.key == MarketKey::hype_spot(107)));
    assert!(symbols
        .symbols
        .iter()
        .any(|symbol| symbol.key == MarketKey::hip3_perp("xyz", "TSLA")));

    let mids = request(&mut client, 3, FeedRequest::get_mids()).await;
    assert_eq!(mids.id.0, 3);
    let mids = match mids.response {
        FeedResponse::Mids { snapshot } => snapshot,
        other => panic!("unexpected mids response: {other:?}"),
    };
    assert_eq!(mids.updates.len(), 3);
    assert_eq!(
        mids.updates
            .iter()
            .find(|update| update.market == MarketKey::hype_perp())
            .expect("HYPE mid should be present")
            .mid,
        Price::new(123_456, 2)
    );
    assert!(mids
        .updates
        .iter()
        .any(|update| update.market == MarketKey::hype_spot(107)));
    assert!(mids
        .updates
        .iter()
        .any(|update| update.market == MarketKey::hip3_perp("xyz", "TSLA")));

    let book = request(&mut client, 4, FeedRequest::get_book(MarketKey::hype_perp())).await;
    assert_eq!(book.id.0, 4);
    let book = match book.response {
        FeedResponse::Book(book) => book.book,
        other => panic!("unexpected book response: {other:?}"),
    };
    assert_eq!(book.market, MarketKey::hype_perp());
    assert_eq!(book.sequence, Some(7));
    assert_eq!(book.bids, vec![level(123_400, 5)]);
    assert_eq!(book.asks, vec![level(123_500, 4)]);

    let stats = request(&mut client, 5, FeedRequest::get_stats()).await;
    let stats = match stats.response {
        FeedResponse::Stats { stats } => stats,
        other => panic!("unexpected stats response: {other:?}"),
    };
    assert_eq!(stats.symbols, 4);
    assert_eq!(stats.active_symbols, 4);
    assert_eq!(stats.events, 4);
    assert_eq!(stats.subscriptions, 0);

    let unsupported = SubscriptionKey::market(
        MarketKey::hip3_perp("xyz", "UNKNOWN"),
        FeedChannel::Trades,
    );
    let invalid = request(&mut client, 6, FeedRequest::subscribe(unsupported)).await;
    assert_eq!(invalid.id.0, 6);
    match invalid.response {
        FeedResponse::Error { error } => {
            assert_eq!(error.code, hip3_feed::FeedErrorCode::UnsupportedMarket);
        }
        other => panic!("unsupported subscription must fail closed: {other:?}"),
    }

    let stats_after_invalid = request(&mut client, 7, FeedRequest::get_stats()).await;
    let stats_after_invalid = match stats_after_invalid.response {
        FeedResponse::Stats { stats } => stats,
        other => panic!("unexpected stats response: {other:?}"),
    };
    assert_eq!(stats_after_invalid.subscriptions, 0);

    let valid = SubscriptionKey::global(FeedChannel::AllMids {
        dex: Some("xyz".to_owned()),
    });
    let subscribed = request(&mut client, 8, FeedRequest::subscribe(valid.clone())).await;
    assert_eq!(subscribed.id.0, 8);
    match subscribed.response {
        FeedResponse::Subscribed { subscription } => assert_eq!(subscription, valid),
        other => panic!("valid subscription must be acknowledged: {other:?}"),
    }

    let stats_after_valid = request(&mut client, 9, FeedRequest::get_stats()).await;
    let stats_after_valid = match stats_after_valid.response {
        FeedResponse::Stats { stats } => stats,
        other => panic!("unexpected stats response: {other:?}"),
    };
    assert_eq!(stats_after_valid.subscriptions, 1);

    let event = FeedEvent::Mids(MidsUpdate {
        market: MarketKey::hip3_perp("xyz", "TSLA"),
        mid: Price::new(456_800, 2),
        exchange_ts_ms: Some(8_000),
        received_at_ms: 8_100,
    });
    let applied = timeout(Duration::from_secs(1), server.ingest(event))
        .await
        .expect("publishing to a subscribed client must not block the server")
        .expect("fixture event should apply");
    assert_eq!(applied, ApplyResult::Applied);

    match next_frame(&mut client).await {
        FeedFrame::Event(FeedEvent::Mids(update)) => {
            assert_eq!(update.market, MarketKey::hip3_perp("xyz", "TSLA"));
            assert_eq!(update.mid, Price::new(456_800, 2));
            assert_eq!(update.received_at_ms, 8_100);
        }
        other => panic!("subscribed client should receive an event frame: {other:?}"),
    }

    let final_stats = request(&mut client, 10, FeedRequest::get_stats()).await;
    let final_stats = match final_stats.response {
        FeedResponse::Stats { stats } => stats,
        other => panic!("unexpected stats response: {other:?}"),
    };
    assert_eq!(final_stats.events, 5);
    assert_eq!(final_stats.subscriptions, 1);
    assert_eq!(final_stats.dropped_events, 0);
    assert_eq!(final_stats.last_event_at_ms, Some(8_100));

    client.shutdown().await.expect("client should close cleanly");
    serve_task.abort();
    let _ = serve_task.await;
}
