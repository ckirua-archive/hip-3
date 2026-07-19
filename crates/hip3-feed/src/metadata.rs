use crate::error::MetadataError;
use hip3_types::{MetadataSymbol, SymbolRegistry};
use serde_json::{json, Map, Value};
use std::{collections::{BTreeMap, BTreeSet}, future::Future, pin::Pin, sync::Arc};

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
        Ok(Self { base_url: Arc::from(base_url), client: reqwest::Client::new() })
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
            let response = self.client.post(self.base_url.as_ref()).json(&request.params()).send().await
                .map_err(|e| MetadataError::Transport(e.to_string()))?;
            let status = response.status();
            let body = response.text().await.map_err(|e| MetadataError::Transport(e.to_string()))?;
            if !status.is_success() { return Err(MetadataError::HttpStatus { status: status.as_u16(), body }); }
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
        let mut symbols = parse_primary_meta(&primary_value)?;
        symbols.extend(parse_hype_spot(&spot_value)?);
        let mut hip3_values = BTreeMap::new();
        for dex in &dexes {
            let value = self.transport.request(InfoRequest::Hip3MetaAndAssetCtxs { dex: dex.name.clone() }).await?;
            symbols.extend(parse_hip3_meta(&value, &dex.name, dex.index)?);
            hip3_values.insert(dex.name.clone(), value);
        }
        if symbols.is_empty() { return Err(MetadataError::IncompleteSnapshot("metadata contained no supported symbols".into())); }
        let registry = SymbolRegistry::complete_universe(symbols.clone()).map_err(MetadataError::Registry)?;
        Ok(MetadataSnapshot { registry, symbols, source: MetadataSource { perp_dexs: perp_dexs_value, primary_meta_and_asset_ctxs: primary_value, hip3_meta_and_asset_ctxs: hip3_values, spot_meta_and_asset_ctxs: spot_value } })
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
    let universe = parse_meta_universe(value, "primary metaAndAssetCtxs")?;
    let mut result = Vec::new();
    for (index, item) in universe.iter().enumerate() {
        let object = item.as_object().ok_or_else(|| MetadataError::Malformed(format!("primary universe[{index}] must be an object")))?;
        let coin = string_field(object, &["name", "coin"])?;
        if coin != "HYPE" { continue; }
        let size = decimals(object, &["szDecimals", "sizeDecimals"])?;
        let entry = MetadataSymbol { key: hip3_types::MarketKey::primary_perp(coin), dex_index: None, metadata_index: Some(index as u32), spot_universe_index: None, size_decimals: Some(size), price_decimals: optional_decimals(object, &["pxDecimals", "priceDecimals"] )?, tradeable: tradeable(object), delisted: delisted(object) };
        result.push(entry);
    }
    if !result.iter().any(|e| !e.delisted) { return Err(MetadataError::IncompleteSnapshot("primary metadata lacks a non-delisted HYPE perp".into())); }
    Ok(result)
}
 
pub fn parse_hip3_meta(value: &Value, dex: &str, dex_index: u32) -> Result<Vec<MetadataSymbol>, MetadataError> {
    if dex.trim().is_empty() { return Err(MetadataError::Malformed("HIP-3 DEX identity is empty".into())); }
    let universe = parse_meta_universe(value, &format!("HIP-3 DEX {dex} metaAndAssetCtxs"))?;
    let mut result = Vec::new();
    for (index, item) in universe.iter().enumerate() {
        let object = item.as_object().ok_or_else(|| MetadataError::Malformed(format!("HIP-3 {dex} universe[{index}] must be an object")))?;
        let coin = string_field(object, &["name", "coin"])?;
        if coin.trim().is_empty() { return Err(MetadataError::Malformed(format!("HIP-3 {dex} universe[{index}] has empty coin"))); }
        let size = decimals(object, &["szDecimals", "sizeDecimals"])?;
        result.push(MetadataSymbol { key: hip3_types::MarketKey::hip3_perp(dex, coin), dex_index: Some(dex_index), metadata_index: Some(index as u32), spot_universe_index: None, size_decimals: Some(size), price_decimals: optional_decimals(object, &["pxDecimals", "priceDecimals"] )?, tradeable: tradeable(object), delisted: delisted(object) });
    }
    if result.is_empty() { return Err(MetadataError::IncompleteSnapshot(format!("HIP-3 DEX {dex} metadata is empty"))); }
    Ok(result)
}
 
pub fn parse_hype_spot(value: &Value) -> Result<Vec<MetadataSymbol>, MetadataError> {
    let root = value.as_array().ok_or_else(|| MetadataError::Malformed("spotMetaAndAssetCtxs must be an array".into()))?;
    if root.len() < 2 { return Err(MetadataError::Malformed("spotMetaAndAssetCtxs must contain metadata and contexts".into())); }
    if !root[1].is_array() { return Err(MetadataError::Malformed("spot contexts must be an array".into())); }
    let metadata = root[0].as_object().ok_or_else(|| MetadataError::Malformed("spot metadata must be an object".into()))?;
    let tokens = metadata.get("tokens").and_then(Value::as_array).ok_or_else(|| MetadataError::Malformed("spot metadata tokens must be an array".into()))?;
    let universes = metadata.get("universe").and_then(Value::as_array).ok_or_else(|| MetadataError::Malformed("spot metadata universe must be an array".into()))?;
    let mut token_ids = BTreeMap::<u32, String>::new();
    for (pos, token) in tokens.iter().enumerate() {
        let object = token.as_object().ok_or_else(|| MetadataError::Malformed(format!("spot token[{pos}] must be an object")))?;
        let index = number_field(object, &["index", "tokenIndex"])?;
        let name = string_field(object, &["name", "coin"])?;
        if token_ids.insert(index, name).is_some() { return Err(MetadataError::Malformed(format!("duplicate spot token index {index}"))); }
    }
    for (pos, universe) in universes.iter().enumerate() {
        let object = universe.as_object().ok_or_else(|| MetadataError::Malformed(format!("spot universe[{pos}] must be an object")))?;
        let token_pair = object.get("tokens").and_then(Value::as_array).ok_or_else(|| MetadataError::Malformed(format!("spot universe[{pos}] tokens must be an array")))?;
        if token_pair.len() != 2 { continue; }
        let base = number_value(&token_pair[0]).ok_or_else(|| MetadataError::Malformed(format!("spot universe[{pos}] has invalid base token index")))?;
        let quote = number_value(&token_pair[1]).ok_or_else(|| MetadataError::Malformed(format!("spot universe[{pos}] has invalid quote token index")))?;
        if base != 150 || quote != 0 { continue; }
        let explicit_index = number_field(object, &["index", "universeIndex"])?;
        let base_name = token_ids.get(&base).ok_or_else(|| MetadataError::Malformed("HYPE token index 150 is absent from spot tokens".into()))?;
        if base_name != "HYPE" { return Err(MetadataError::Malformed(format!("spot token 150 is named {base_name}, not HYPE"))); }
        let sz = object.get("szDecimals").or_else(|| object.get("sizeDecimals")).and_then(number_value).or_else(|| tokens.iter().find_map(|token| token.as_object().and_then(|o| { if number_field(o, &["index", "tokenIndex"]).ok() == Some(base) { optional_decimals(o, &["szDecimals", "sizeDecimals"]).ok().flatten().map(u32::from) } else { None }}))).ok_or_else(|| MetadataError::Malformed("HYPE spot size decimals are missing".into()))?;
        let coin = format!("@{explicit_index}");
        return Ok(vec![MetadataSymbol { key: hip3_types::MarketKey::spot(coin), dex_index: None, metadata_index: None, spot_universe_index: Some(explicit_index), size_decimals: Some(sz as u8), price_decimals: optional_decimals(object, &["pxDecimals", "priceDecimals"] )?, tradeable: tradeable(object), delisted: delisted(object) }]);
    }
    Err(MetadataError::IncompleteSnapshot("spot metadata lacks HYPE/USDC (token indexes 150/0)".into()))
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
