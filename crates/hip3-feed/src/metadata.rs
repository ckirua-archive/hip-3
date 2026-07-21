use crate::error::MetadataError;
use crate::http_body::{read_bounded_text, preview_error_body, DEFAULT_HTTP_ERROR_BODY_PREVIEW_BYTES};
use crate::security::http_max_response_bytes;
use hip3_types::{MetadataSymbol, SymbolRegistry};
use serde_json::{json, Map, Value};
use std::{collections::{BTreeMap, BTreeSet}, future::Future, pin::Pin, sync::Arc, time::Duration};

const METADATA_HTTP_TIMEOUT: Duration = Duration::from_secs(30);

pub type BoxInfoFuture<'a> = Pin<Box<dyn Future<Output = Result<Value, MetadataError>> + Send + 'a>>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InfoRequest {
    PerpDexs,
    PrimaryMetaAndAssetCtxs,
    Hip3MetaAndAssetCtxs { dex: String },
    SpotMetaAndAssetCtxs,
}

impl InfoRequest {
    pub fn method(&self) -> &'static str {
        match self {
            Self::PerpDexs => "perpDexs",
            Self::PrimaryMetaAndAssetCtxs | Self::Hip3MetaAndAssetCtxs { .. } => "metaAndAssetCtxs",
            Self::SpotMetaAndAssetCtxs => "spotMetaAndAssetCtxs",
        }
    }

    pub fn params(&self) -> Value {
        match self {
            Self::PerpDexs => json!({ "type": "perpDexs" }),
            Self::PrimaryMetaAndAssetCtxs => json!({ "type": "metaAndAssetCtxs" }),
            Self::Hip3MetaAndAssetCtxs { dex } => json!({ "type": "metaAndAssetCtxs", "dex": dex }),
            Self::SpotMetaAndAssetCtxs => json!({ "type": "spotMetaAndAssetCtxs" }),
        }
    }
}

pub trait InfoTransport: Send + Sync + 'static {
    fn request<'a>(&'a self, request: InfoRequest) -> BoxInfoFuture<'a>;
}

#[derive(Clone)]
pub struct HyperliquidInfoClient {
    base_url: Arc<str>,
    client: reqwest::Client,
}

impl HyperliquidInfoClient {
    pub fn new(base_url: impl Into<String>) -> Result<Self, MetadataError> {
        let base_url = base_url.into();
        let parsed = reqwest::Url::parse(&base_url).map_err(|e| MetadataError::InvalidBaseUrl(e.to_string()))?;
        if parsed.scheme() != "http" && parsed.scheme() != "https" {
            return Err(MetadataError::InvalidBaseUrl("URL must use HTTP or HTTPS".into()));
        }
        let client = reqwest::Client::builder()
            .timeout(METADATA_HTTP_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| MetadataError::Transport(e.to_string()))?;
        Ok(Self { base_url: Arc::from(base_url), client })
    }

    pub fn with_client(base_url: impl Into<String>, client: reqwest::Client) -> Result<Self, MetadataError> {
        let mut result = Self::new(base_url)?;
        result.client = client;
        Ok(result)
    }

    pub fn base_url(&self) -> &str { &self.base_url }
}

impl InfoTransport for HyperliquidInfoClient {
    fn request<'a>(&'a self, request: InfoRequest) -> BoxInfoFuture<'a> {
        Box::pin(async move {
            let response = self.client.post(self.base_url.as_ref()).timeout(METADATA_HTTP_TIMEOUT).json(&request.params()).send().await
                .map_err(|e| MetadataError::Transport(e.to_string()))?;
            let status = response.status();
            let body = read_bounded_text(response, http_max_response_bytes())
                .await
                .map_err(|e| MetadataError::Transport(e.to_string()))?;
            if !status.is_success() {
                return Err(MetadataError::HttpStatus {
                    status: status.as_u16(),
                    body: preview_error_body(&body, DEFAULT_HTTP_ERROR_BODY_PREVIEW_BYTES),
                });
            }
            serde_json::from_str(&body).map_err(|e| MetadataError::Json { context: request.method().into(), source: e })
        })
    }
}

#[derive(Clone, Debug)]
pub struct MetadataFixtures {
    pub perp_dexs: Value,
    pub primary_meta_and_asset_ctxs: Value,
    pub hip3_meta_and_asset_ctxs: BTreeMap<String, Value>,
    pub spot_meta_and_asset_ctxs: Value,
}

impl MetadataFixtures {
    pub fn new(perp_dexs: Value, primary_meta_and_asset_ctxs: Value, spot_meta_and_asset_ctxs: Value) -> Self {
        Self { perp_dexs, primary_meta_and_asset_ctxs, hip3_meta_and_asset_ctxs: BTreeMap::new(), spot_meta_and_asset_ctxs }
    }

    pub fn with_hip3(mut self, dex: impl Into<String>, value: Value) -> Self {
        self.hip3_meta_and_asset_ctxs.insert(dex.into(), value);
        self
    }

    pub fn transport(self) -> FixtureTransport { FixtureTransport { fixtures: Arc::new(self) } }
}

#[derive(Clone)]
pub struct FixtureTransport { fixtures: Arc<MetadataFixtures> }

impl InfoTransport for FixtureTransport {
    fn request<'a>(&'a self, request: InfoRequest) -> BoxInfoFuture<'a> {
        Box::pin(async move {
            let value = match request {
                InfoRequest::PerpDexs => self.fixtures.perp_dexs.clone(),
                InfoRequest::PrimaryMetaAndAssetCtxs => self.fixtures.primary_meta_and_asset_ctxs.clone(),
                InfoRequest::Hip3MetaAndAssetCtxs { dex } => self.fixtures.hip3_meta_and_asset_ctxs.get(&dex).cloned().ok_or_else(|| MetadataError::MissingResponse(format!("HIP-3 DEX {dex}")))?,
                InfoRequest::SpotMetaAndAssetCtxs => self.fixtures.spot_meta_and_asset_ctxs.clone(),
            };
            Ok(value)
        })
    }
}

#[derive(Clone, Debug)]
pub struct MetadataSource {
    pub perp_dexs: Value,
    pub primary_meta_and_asset_ctxs: Value,
    pub hip3_meta_and_asset_ctxs: BTreeMap<String, Value>,
    pub spot_meta_and_asset_ctxs: Value,
}

#[derive(Clone, Debug)]
pub struct MetadataSnapshot {
    pub registry: SymbolRegistry,
    pub symbols: Vec<MetadataSymbol>,
    pub database_symbols: Vec<MetadataSymbol>,
    pub source: MetadataSource,
}

pub struct MetadataDiscovery<T> { transport: T }

impl MetadataDiscovery<HyperliquidInfoClient> {
    pub fn new(base_url: impl Into<String>) -> Result<Self, MetadataError> { Ok(Self { transport: HyperliquidInfoClient::new(base_url)? }) }
    pub fn with_client(base_url: impl Into<String>, client: reqwest::Client) -> Result<Self, MetadataError> { Ok(Self { transport: HyperliquidInfoClient::with_client(base_url, client)? }) }
}

impl MetadataDiscovery<FixtureTransport> {
    pub fn from_fixtures(fixtures: MetadataFixtures) -> Self { Self { transport: fixtures.transport() } }
}

pub type MetadataClient<T> = MetadataDiscovery<T>;

impl<T: InfoTransport> MetadataDiscovery<T> {
    pub fn from_transport(transport: T) -> Self { Self { transport } }

    pub async fn discover(&self) -> Result<MetadataSnapshot, MetadataError> {
        let perp_dexs_value = self.transport.request(InfoRequest::PerpDexs).await?;
        let dexes = parse_perp_dexes(&perp_dexs_value)?;
        let primary_value = self.transport.request(InfoRequest::PrimaryMetaAndAssetCtxs).await?;
        let spot_value = self.transport.request(InfoRequest::SpotMetaAndAssetCtxs).await?;
        let primary_database_symbols = parse_primary_meta_universe(&primary_value)?;
        let mut symbols = narrow_primary_symbols(&primary_database_symbols)?;
        let spot_database_symbols = parse_spot_universe(&spot_value)?;
        symbols.extend(parse_hype_spot(&spot_value)?);
        let mut database_symbols = primary_database_symbols;
        database_symbols.extend(spot_database_symbols);
        let mut hip3_values = BTreeMap::new();
        for dex in &dexes {
            let value = self.transport.request(InfoRequest::Hip3MetaAndAssetCtxs { dex: dex.name.clone() }).await?;
            let hip3_symbols = parse_hip3_meta(&value, &dex.name, dex.index)?;
            symbols.extend(hip3_symbols.clone());
            database_symbols.extend(hip3_symbols);
            hip3_values.insert(dex.name.clone(), value);
        }
        validate_database_symbols(&database_symbols)?;
        if symbols.is_empty() { return Err(MetadataError::IncompleteSnapshot("metadata contained no supported symbols".into())); }
        let registry = SymbolRegistry::complete_universe(symbols.clone()).map_err(MetadataError::Registry)?;
        Ok(MetadataSnapshot { registry, symbols, database_symbols, source: MetadataSource { perp_dexs: perp_dexs_value, primary_meta_and_asset_ctxs: primary_value, hip3_meta_and_asset_ctxs: hip3_values, spot_meta_and_asset_ctxs: spot_value } })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PerpDex { pub name: String, pub index: u32 }

pub fn parse_perp_dexes(value: &Value) -> Result<Vec<PerpDex>, MetadataError> {
    let array = value.as_array().ok_or_else(|| MetadataError::Malformed("perpDexs must be an array".into()))?;
    let mut seen = BTreeSet::new();
    let mut result = Vec::new();
    for (index, item) in array.iter().enumerate() {
        if item.is_null() { continue; }
        let object = item.as_object().ok_or_else(|| MetadataError::Malformed(format!("perpDexs[{index}] must be an object or null")))?;
        let name = string_field(object, &["name", "dex"])?;
        if name.trim().is_empty() { return Err(MetadataError::Malformed(format!("perpDexs[{index}] has empty DEX name"))); }
        if !seen.insert(name.clone()) { return Err(MetadataError::Malformed(format!("duplicate HIP-3 DEX {name}"))); }
        result.push(PerpDex { name, index: index as u32 });
    }
    if result.is_empty() { return Err(MetadataError::IncompleteSnapshot("perpDexs contained no named HIP-3 DEX".into())); }
    Ok(result)
}
 
pub fn parse_primary_meta(value: &Value) -> Result<Vec<MetadataSymbol>, MetadataError> {
    let all = parse_primary_meta_universe(value)?;
    narrow_primary_symbols(&all)
}

fn parse_primary_meta_universe(value: &Value) -> Result<Vec<MetadataSymbol>, MetadataError> {
    let universe = parse_meta_universe(value, "primary metaAndAssetCtxs")?;
    let mut result = Vec::new();
    for (index, item) in universe.iter().enumerate() {
        let object = item.as_object().ok_or_else(|| MetadataError::Malformed(format!("primary universe[{index}] must be an object")))?;
        let coin = string_field(object, &["name", "coin"])?;
        if coin.trim().is_empty() { return Err(MetadataError::Malformed(format!("primary universe[{index}] has empty coin"))); }
        let size = decimals(object, &["szDecimals", "sizeDecimals"])?;
        result.push(MetadataSymbol { key: hip3_types::MarketKey::primary_perp(coin), dex_index: None, metadata_index: Some(index as u32), spot_universe_index: None, size_decimals: Some(size), price_decimals: optional_decimals(object, &["pxDecimals", "priceDecimals"] )?, tradeable: tradeable(object), delisted: delisted(object) });
    }
    if result.is_empty() { return Err(MetadataError::IncompleteSnapshot("primary metadata is empty".into())); }
    Ok(result)
}

fn narrow_primary_symbols(all: &[MetadataSymbol]) -> Result<Vec<MetadataSymbol>, MetadataError> {
    let result = all.iter().filter(|entry| entry.key.coin == "HYPE").cloned().collect::<Vec<_>>();
    if !result.iter().any(|entry| !entry.delisted) { return Err(MetadataError::IncompleteSnapshot("primary metadata lacks a non-delisted HYPE perp".into())); }
    Ok(result)
}
 
pub fn parse_hip3_meta(value: &Value, dex: &str, dex_index: u32) -> Result<Vec<MetadataSymbol>, MetadataError> {
    if dex.trim().is_empty() { return Err(MetadataError::Malformed("HIP-3 DEX identity is empty".into())); }
    let universe = parse_meta_universe(value, &format!("HIP-3 DEX {dex} metaAndAssetCtxs"))?;
    let mut result = Vec::new();
    let mut seen_coins = BTreeSet::new();
    for (index, item) in universe.iter().enumerate() {
        let object = item.as_object().ok_or_else(|| MetadataError::Malformed(format!("HIP-3 {dex} universe[{index}] must be an object")))?;
        let raw_coin = string_field(object, &["name", "coin"])?;
        let coin = normalize_hip3_coin(raw_coin.as_str(), dex, index)?;
        if !seen_coins.insert(coin.clone()) {
            return Err(MetadataError::Malformed(format!("duplicate HIP-3 market identity {dex}:{coin}")));
        }
        let size = decimals(object, &["szDecimals", "sizeDecimals"])?;
        result.push(MetadataSymbol { key: hip3_types::MarketKey::hip3_perp(dex, coin), dex_index: Some(dex_index), metadata_index: Some(index as u32), spot_universe_index: None, size_decimals: Some(size), price_decimals: optional_decimals(object, &["pxDecimals", "priceDecimals"] )?, tradeable: tradeable(object), delisted: delisted(object) });
    }
    if result.is_empty() { return Err(MetadataError::IncompleteSnapshot(format!("HIP-3 DEX {dex} metadata is empty"))); }
    Ok(result)
}

fn normalize_hip3_coin(raw_coin: &str, dex: &str, index: usize) -> Result<String, MetadataError> {
    if raw_coin.trim().is_empty() {
        return Err(MetadataError::Malformed(format!("HIP-3 {dex} universe[{index}] has empty coin")));
    }
    let mut parts = raw_coin.split(':');
    let first = parts.next().unwrap_or_default();
    let second = parts.next();
    if parts.next().is_some() {
        return Err(MetadataError::Malformed(format!("HIP-3 {dex} universe[{index}] coin {raw_coin:?} has multiple DEX separators")));
    }
    match second {
        None => Ok(first.to_owned()),
        Some(coin) if first.trim().is_empty() || coin.trim().is_empty() => {
            Err(MetadataError::Malformed(format!("HIP-3 {dex} universe[{index}] coin {raw_coin:?} has an empty DEX or coin component")))
        }
        Some(_coin) if first != dex => {
            Err(MetadataError::Malformed(format!("HIP-3 {dex} universe[{index}] coin {raw_coin:?} has DEX prefix {first:?}, expected {dex:?}")))
        }
        Some(coin) => Ok(coin.to_owned()),
    }
}
 
struct ParsedSpot {
    base_token: u32,
    quote_token: u32,
    symbol: MetadataSymbol,
}

fn parse_spot_universe_entries(value: &Value) -> Result<Vec<ParsedSpot>, MetadataError> {
    let root = value.as_array().ok_or_else(|| MetadataError::Malformed("spotMetaAndAssetCtxs must be an array".into()))?;
    if root.len() < 2 { return Err(MetadataError::Malformed("spotMetaAndAssetCtxs must contain metadata and contexts".into())); }
    let contexts = root[1].as_array().ok_or_else(|| MetadataError::Malformed("spot contexts must be an array".into()))?;
    let metadata = root[0].as_object().ok_or_else(|| MetadataError::Malformed("spot metadata must be an object".into()))?;
    let tokens = metadata.get("tokens").and_then(Value::as_array).ok_or_else(|| MetadataError::Malformed("spot metadata tokens must be an array".into()))?;
    let universes = metadata.get("universe").and_then(Value::as_array).ok_or_else(|| MetadataError::Malformed("spot metadata universe must be an array".into()))?;
    if contexts.is_empty() { return Err(MetadataError::IncompleteSnapshot("spot contexts are empty".into())); }
    let mut token_ids = BTreeMap::<u32, String>::new();
    let mut token_objects = BTreeMap::<u32, &Map<String, Value>>::new();
    for (pos, token) in tokens.iter().enumerate() {
        let object = token.as_object().ok_or_else(|| MetadataError::Malformed(format!("spot token[{pos}] must be an object")))?;
        let index = number_field(object, &["index", "tokenIndex"])?;
        let name = string_field(object, &["name", "coin"])?;
        if name.trim().is_empty() { return Err(MetadataError::Malformed(format!("spot token[{pos}] has empty name"))); }
        if token_ids.insert(index, name).is_some() || token_objects.insert(index, object).is_some() {
            return Err(MetadataError::Malformed(format!("duplicate spot token index {index}")));
        }
    }
    let mut seen_universe_indices = BTreeSet::new();
    let mut result = Vec::with_capacity(universes.len());
    for (pos, universe) in universes.iter().enumerate() {
        let object = universe.as_object().ok_or_else(|| MetadataError::Malformed(format!("spot universe[{pos}] must be an object")))?;
        let token_pair = object.get("tokens").and_then(Value::as_array).ok_or_else(|| MetadataError::Malformed(format!("spot universe[{pos}] tokens must be an array")))?;
        if token_pair.len() != 2 { return Err(MetadataError::Malformed(format!("spot universe[{pos}] tokens must contain exactly two indexes"))); }
        let base = number_value(&token_pair[0]).ok_or_else(|| MetadataError::Malformed(format!("spot universe[{pos}] has invalid base token index")))?;
        let quote = number_value(&token_pair[1]).ok_or_else(|| MetadataError::Malformed(format!("spot universe[{pos}] has invalid quote token index")))?;
        if base == 150 && quote == 0 {
            let base_name = token_ids.get(&base).ok_or_else(|| MetadataError::Malformed("HYPE token index 150 is absent from spot tokens".into()))?;
            if base_name != "HYPE" {
                return Err(MetadataError::Malformed(format!("spot token 150 is named {base_name}, not HYPE")));
            }
        }
        let base_object = token_objects.get(&base).ok_or_else(|| MetadataError::Malformed(format!("spot universe[{pos}] references unknown base token {base}")))?;
        token_objects.get(&quote).ok_or_else(|| MetadataError::Malformed(format!("spot universe[{pos}] references unknown quote token {quote}")))?;
        let universe_index = number_field(object, &["index", "universeIndex"])?;
        if !seen_universe_indices.insert(universe_index) { return Err(MetadataError::Malformed(format!("duplicate spot universe index {universe_index}"))); }
        let size_decimals = match object.get("szDecimals").or_else(|| object.get("sizeDecimals")) {
            Some(value) => number_value(value).ok_or_else(|| MetadataError::Malformed(format!("spot universe[{pos}] size decimals are not numeric")))?
                .try_into().map_err(|_| MetadataError::Malformed(format!("spot universe[{pos}] size decimals exceed u8")))?,
            None => optional_decimals(base_object, &["szDecimals", "sizeDecimals"])?
                .ok_or_else(|| MetadataError::Malformed(format!("spot universe[{pos}] size decimals are missing")))?,
        };
        result.push(ParsedSpot {
            base_token: base,
            quote_token: quote,
            symbol: MetadataSymbol {
                key: hip3_types::MarketKey::spot(format!("@{universe_index}")),
                dex_index: None,
                metadata_index: None,
                spot_universe_index: Some(universe_index),
                size_decimals: Some(size_decimals),
                price_decimals: optional_decimals(object, &["pxDecimals", "priceDecimals"] )?,
                tradeable: tradeable(object),
                delisted: delisted(object),
            },
        });
    }
    Ok(result)
}

fn parse_spot_universe(value: &Value) -> Result<Vec<MetadataSymbol>, MetadataError> {
    Ok(parse_spot_universe_entries(value)?.into_iter().map(|entry| entry.symbol).collect())
}

pub fn parse_hype_spot(value: &Value) -> Result<Vec<MetadataSymbol>, MetadataError> {
    parse_spot_universe_entries(value)?
        .into_iter()
        .find(|entry| entry.base_token == 150 && entry.quote_token == 0)
        .map(|entry| vec![entry.symbol])
        .ok_or_else(|| MetadataError::IncompleteSnapshot("spot metadata lacks HYPE/USDC (token indexes 150/0)".into()))
}
 
fn validate_database_symbols(symbols: &[MetadataSymbol]) -> Result<(), MetadataError> {
    let mut keys = BTreeSet::new();
    let mut identities = BTreeSet::new();
    for symbol in symbols {
        let key_name = symbol.key.canonical_name();
        symbol.key.validate().map_err(|error| MetadataError::Malformed(format!("invalid metadata identity {key_name}: {error}")))?;
        if !keys.insert(symbol.key.clone()) {
            return Err(MetadataError::Malformed(format!("duplicate market identity {key_name}")));
        }
        let identity = if symbol.key.is_spot() {
            let index = symbol.spot_universe_index.ok_or_else(|| MetadataError::Malformed(format!("spot identity {key_name} lacks universe index")))?;
            if symbol.key.coin != format!("@{index}") {
                return Err(MetadataError::Malformed(format!("spot identity {key_name} is not canonical for universe index {index}")));
            }
            if symbol.metadata_index.is_some() || index > u32::MAX - 10_000 {
                return Err(MetadataError::Malformed(format!("invalid spot identity {key_name}")));
            }
            (1u8, 0u32, index)
        } else {
            let index = symbol.metadata_index.ok_or_else(|| MetadataError::Malformed(format!("perpetual identity {key_name} lacks metadata index")))?;
            if let Some(dex_index) = symbol.dex_index {
                if dex_index > (u32::MAX - 100_000) / 10_000 || symbol.key.dex.is_empty() {
                    return Err(MetadataError::Malformed(format!("invalid HIP-3 identity {key_name}")));
                }
                (2u8, dex_index, index)
            } else {
                if !symbol.key.dex.is_empty() {
                    return Err(MetadataError::Malformed(format!("invalid primary identity {key_name}")));
                }
                (0u8, 0u32, index)
            }
        };
        if !identities.insert(identity) {
            return Err(MetadataError::Malformed(format!("duplicate metadata identity {key_name}")));
        }
    }
    Ok(())
}

fn parse_meta_universe<'a>(value: &'a Value, context: &str) -> Result<&'a Vec<Value>, MetadataError> {
    let root = value.as_array().ok_or_else(|| MetadataError::Malformed(format!("{context} must be an array")))?;
    if root.len() < 2 { return Err(MetadataError::Malformed(format!("{context} must contain metadata and contexts"))); }
    let universe = root[0].get("universe").and_then(Value::as_array).ok_or_else(|| MetadataError::Malformed(format!("{context} metadata universe must be an array")))?;
    let contexts = root[1].as_array().ok_or_else(|| MetadataError::Malformed(format!("{context} contexts must be an array")))?;
    if contexts.len() != universe.len() { return Err(MetadataError::IncompleteSnapshot(format!("{context} universe/context length mismatch"))); }
    Ok(universe)
}
fn string_field(object: &Map<String, Value>, names: &[&str]) -> Result<String, MetadataError> {
    names.iter().find_map(|name| object.get(*name).and_then(Value::as_str).map(str::to_owned)).ok_or_else(|| MetadataError::Malformed(format!("missing string field {}", names[0])))
}

fn number_field(object: &Map<String, Value>, names: &[&str]) -> Result<u32, MetadataError> {
    names.iter().find_map(|name| object.get(*name).and_then(number_value)).ok_or_else(|| MetadataError::Malformed(format!("missing numeric field {}", names[0])))
}

fn number_value(value: &Value) -> Option<u32> { value.as_u64().and_then(|n| u32::try_from(n).ok()).or_else(|| value.as_str().and_then(|s| s.parse().ok())) }
fn decimals(object: &Map<String, Value>, names: &[&str]) -> Result<u8, MetadataError> { number_field(object, names)?.try_into().map_err(|_| MetadataError::Malformed(format!("{} exceeds u8", names[0]))) }
fn optional_decimals(object: &Map<String, Value>, names: &[&str]) -> Result<Option<u8>, MetadataError> { object.get(names[0]).or_else(|| object.get(names[1])).map(|v| number_value(v).ok_or_else(|| MetadataError::Malformed(format!("{} is not numeric", names[0]))).and_then(|n| n.try_into().map_err(|_| MetadataError::Malformed(format!("{} exceeds u8", names[0]))))).transpose() }
fn delisted(object: &Map<String, Value>) -> bool { object.get("isDelisted").or_else(|| object.get("delisted")).and_then(Value::as_bool).unwrap_or(false) }
fn tradeable(object: &Map<String, Value>) -> bool { object.get("tradeable").or_else(|| object.get("isTradeable")).and_then(Value::as_bool).unwrap_or(true) && !delisted(object) }
