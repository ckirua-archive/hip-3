#![forbid(unsafe_code)]

pub mod error;
pub mod metadata;
pub mod core;
pub mod tcp;
pub mod fanout;
pub mod health;
pub mod refresh;
pub mod runtime;
pub mod normalize;
pub mod protocol;
pub mod config;
pub mod metrics;
pub mod ingest;
pub mod orchestrator;
pub mod server;

pub use error::MetadataError;
pub use metadata::{parse_hip3_meta, parse_hype_spot, parse_perp_dexes, parse_primary_meta, BoxInfoFuture, FixtureTransport, HyperliquidInfoClient, InfoRequest, InfoTransport, MetadataClient, MetadataDiscovery, MetadataFixtures, MetadataSnapshot, MetadataSource, PerpDex};
pub use core::{ApplyResult, BookState, FeedCore, FeedCoreError, FeedHealth, MarketTimestamps, DEFAULT_TRADE_CAPACITY};
pub use tcp::{decode, encode_named, encode_named_with_max, read_frame, read_named, write_frame, write_named, FrameError, DEFAULT_MAX_FRAME_LEN};
pub use fanout::*;
pub use health::*;
pub use refresh::*;
pub use runtime::*;
pub use normalize::*;
pub use protocol::*;
pub use config::*;
pub use metrics::*;
pub use ingest::*;
pub use orchestrator::*;
pub use server::*;
