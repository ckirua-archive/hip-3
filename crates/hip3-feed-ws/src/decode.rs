//! Lossless decoding of Hyperliquid public websocket messages.
//!
//! The exchange represents prices, sizes, and some identifiers as JSON strings.  The
//! decoder deliberately keeps those values as strings instead of converting them to
//! floating point numbers.  Numeric JSON values are accepted as well (and rendered
//! back to their JSON lexical representation) to make test and proxy feeds useful.

use hip3_types::MarketKey;
use serde::{de::DeserializeOwned, Deserialize, Deserializer};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use thiserror::Error;

/// A decoded websocket envelope.  `channel` is retained verbatim so callers can
/// route messages without having to reconstruct the wire envelope.
#[derive(Clone, Debug, PartialEq)]
pub struct DecodedFrame {
    pub channel: String,
    pub data: DecodedPayload,
}

/// Typed payloads supported by the public Hyperliquid feed.
#[derive(Clone, Debug, PartialEq)]
pub enum DecodedPayload {
    SubscriptionResponse(SubscriptionResponse),
    AllMids(AllMidsPayload),
    AllDexsAssetCtxs(AllDexsAssetCtxsPayload),
    L2Book(L2BookPayload),
    Trades(TradesPayload),
    ActiveAssetCtx(Box<ActiveAssetCtxPayload>),
    /// A valid envelope for a channel this crate does not interpret yet.
    Unknown(Value),
}

/// Compatibility alias for runtimes that call decoded envelopes inbound events.
pub type DecodedInbound = DecodedFrame;
pub type DecodedEvent = DecodedPayload;

/// Errors never discard malformed input: recognized channels carry their channel
/// name in `Malformed`, while malformed envelopes use `MissingChannel` or
/// `InvalidJson`.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum DecodeError {
    #[error("invalid websocket JSON: {0}")]
    InvalidJson(String),
    #[error("websocket message is not a JSON object")]
    InvalidEnvelope,
    #[error("websocket message has no channel")]
    MissingChannel,
    #[error("malformed {channel} payload: {reason}")]
    Malformed { channel: String, reason: String },
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct SubscriptionResponse {
    #[serde(default)]
    pub method: Option<String>,
    #[serde(default)]
    pub subscription: Option<Value>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub success: Option<bool>,
    #[serde(default)]
    pub ok: Option<bool>,
    #[serde(default)]
    pub error: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct AllMidsPayload {
    #[serde(deserialize_with = "deserialize_string_map")]
    pub mids: BTreeMap<String, String>,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    pub time: Option<u64>,
    #[serde(default)]
    pub dex: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct AllDexsAssetCtxsPayload {
    pub entries: Vec<DexAssetCtx>,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    pub time: Option<u64>,
}

/// One dex's context array in an `allDexsAssetCtxs` update.
#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct DexAssetCtx {
    #[serde(default)]
    pub dex: Option<String>,
    #[serde(alias = "assetCtxs")]
    pub ctxs: Vec<AssetContext>,
}

/// Common asset context fields are typed, and unknown fields are retained in
/// `extra` for forward compatibility.
#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct AssetContext {
    #[serde(rename = "dayNtlVlm", alias = "day_ntl_vlm", default, deserialize_with = "deserialize_optional_string")]
    pub day_ntl_vlm: Option<String>,
    #[serde(rename = "funding", default, deserialize_with = "deserialize_optional_string")]
    pub funding: Option<String>,
    #[serde(rename = "impactPxs", alias = "impact_pxs", default, deserialize_with = "deserialize_optional_string_vec")]
    pub impact_pxs: Option<Vec<String>>,
    #[serde(rename = "markPx", alias = "mark_px", default, deserialize_with = "deserialize_optional_string")]
    pub mark_px: Option<String>,
    #[serde(rename = "midPx", alias = "mid_px", default, deserialize_with = "deserialize_optional_string")]
    pub mid_px: Option<String>,
    #[serde(rename = "oraclePx", alias = "oracle_px", default, deserialize_with = "deserialize_optional_string")]
    pub oracle_px: Option<String>,
    #[serde(rename = "openInterest", alias = "open_interest", default, deserialize_with = "deserialize_optional_string")]
    pub open_interest: Option<String>,
    #[serde(rename = "prevDayPx", alias = "prev_day_px", default, deserialize_with = "deserialize_optional_string")]
    pub prev_day_px: Option<String>,
    #[serde(rename = "premium", default, deserialize_with = "deserialize_optional_string")]
    pub premium: Option<String>,
    #[serde(rename = "dayBaseVlm", alias = "day_base_vlm", default, deserialize_with = "deserialize_optional_string")]
    pub day_base_vlm: Option<String>,
    #[serde(rename = "basis", default, deserialize_with = "deserialize_optional_string")]
    pub basis: Option<String>,
    #[serde(rename = "lastUpdate", alias = "last_update", default, deserialize_with = "deserialize_optional_u64")]
    pub last_update: Option<u64>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct L2BookPayload {
    pub coin: String,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    pub time: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    pub sequence: Option<u64>,
    /// Index zero is bids and index one is asks, as on the wire.
    pub levels: Vec<Vec<L2BookLevel>>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct L2BookLevel {
    #[serde(deserialize_with = "deserialize_wire_string")]
    pub px: String,
    #[serde(deserialize_with = "deserialize_wire_string")]
    pub sz: String,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    pub n: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct TradesPayload {
    pub trades: Vec<TradePayload>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct TradePayload {
    pub coin: String,
    #[serde(deserialize_with = "deserialize_wire_string")]
    pub px: String,
    #[serde(deserialize_with = "deserialize_wire_string")]
    pub sz: String,
    #[serde(default)]
    pub side: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    pub time: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_optional_string")]
    pub hash: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_string")]
    pub tid: Option<String>,
    #[serde(default)]
    pub users: Option<Value>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct ActiveAssetCtxPayload {
    pub coin: String,
    pub ctx: AssetContext,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    pub time: Option<u64>,
}

/// Decode one complete text websocket frame.
pub fn decode_frame(text: &str) -> Result<DecodedFrame, DecodeError> {
    let value: Value = serde_json::from_str(text).map_err(|error| DecodeError::InvalidJson(error.to_string()))?;
    let object = value.as_object().ok_or(DecodeError::InvalidEnvelope)?;
    let channel = object
        .get("channel")
        .and_then(Value::as_str)
        .ok_or(DecodeError::MissingChannel)?
        .to_owned();
    let data = object.get("data").cloned().ok_or_else(|| malformed(&channel, "missing data"))?;
    let payload = match channel.as_str() {
        "subscriptionResponse" => parse_subscription_response(&channel, data),
        "allMids" => parse::<AllMidsPayload>(&channel, data),
        "allDexsAssetCtxs" => parse_all_dexs(&channel, data),
        "l2Book" => parse::<L2BookPayload>(&channel, data),
        "trades" => parse_trades(&channel, data),
        "activeAssetCtx" => parse_active(&channel, data),
        _ => Ok(DecodedPayload::Unknown(data)),
    }?;
    Ok(DecodedFrame { channel, data: payload })
}

/// Alias useful to runtimes that call websocket payloads messages.
pub fn decode_message(text: &str) -> Result<DecodedFrame, DecodeError> { decode_frame(text) }

fn parse_subscription_response(channel: &str, data: Value) -> Result<DecodedPayload, DecodeError> {
    let mut response = serde_json::from_value::<SubscriptionResponse>(data)
        .map_err(|error| malformed(channel, error.to_string()))?;
    if let Some(subscription) = response.subscription.take() {
        response.subscription = Some(canonicalize_subscription(subscription).map_err(|reason| malformed(channel, reason))?);
    }
    Ok(DecodedPayload::SubscriptionResponse(response))
}

/// Validate and reduce the echoed subscription to the canonical wire shape.
///
/// Hyperliquid may add `dex` to market acknowledgements, including a null value
/// for the global/default DEX.  `l2Book` acknowledgements also echo the optional
/// `nSigFigs`, `mantissa`, and `fast` subscription fields.  The normalizer
/// intentionally rejects unknown fields, so accepted additive fields are checked
/// here and then removed after their identity has been verified.
pub(crate) fn canonicalize_subscription(value: Value) -> Result<Value, String> {
    let mut object = value
        .as_object()
        .cloned()
        .ok_or_else(|| "subscription is not an object".to_owned())?;
    let kind = object
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| "subscription has no type".to_owned())?
        .to_owned();
    match kind.as_str() {
        "allMids" => {
            reject_unknown_fields(&object, &["type", "dex"], "allMids")?;
            match object.remove("dex") {
                None | Some(Value::Null) => Ok(json_object([("type", Value::String(kind))])),
                Some(Value::String(dex)) if valid_dex(&dex) => Ok(json_object([
                    ("type", Value::String(kind)),
                    ("dex", Value::String(dex)),
                ])),
                Some(_) => Err("allMids DEX is malformed".to_owned()),
            }
        }
        "allDexsAssetCtxs" => {
            reject_unknown_fields(&object, &["type"], "allDexsAssetCtxs")?;
            Ok(json_object([("type", Value::String(kind))]))
        }
        "activeAssetCtx" | "l2Book" | "trades" => {
            let allowed = if kind == "l2Book" {
                &["type", "coin", "dex", "nSigFigs", "mantissa", "fast"][..]
            } else {
                &["type", "coin", "dex"][..]
            };
            reject_unknown_fields(&object, allowed, "market")?;
            if kind == "l2Book" {
                validate_l2book_options(&mut object)?;
            }
            let coin = object
                .get("coin")
                .and_then(Value::as_str)
                .ok_or_else(|| "subscription market has no coin".to_owned())?
                .to_owned();
            let dex = match object.remove("dex") {
                None => None,
                Some(Value::Null) => {
                    if coin.contains(':') {
                        return Err("subscription market DEX conflicts with coin".to_owned());
                    }
                    None
                }
                Some(Value::String(dex)) if valid_dex(&dex) => Some(dex),
                Some(_) => return Err("subscription market DEX is malformed".to_owned()),
            };
            let canonical_coin = canonicalize_market_coin(&coin, dex.as_deref(), kind == "activeAssetCtx")?;
            Ok(json_object([
                ("type", Value::String(kind)),
                ("coin", Value::String(canonical_coin)),
            ]))
        }
        _ => Err(format!("unknown subscription type {kind:?}")),
    }
}
fn validate_l2book_options(object: &mut Map<String, Value>) -> Result<(), String> {
    for field in ["nSigFigs", "mantissa"] {
        if let Some(value) = object.remove(field) {
            if !value.is_null() && !value.is_number() {
                return Err(format!("l2Book {field} must be a nullable number"));
            }
        }
    }
    if let Some(value) = object.remove("fast") {
        if !value.is_boolean() {
            return Err("l2Book fast must be a boolean".to_owned());
        }
    }
    Ok(())
}


fn reject_unknown_fields(object: &Map<String, Value>, allowed: &[&str], kind: &str) -> Result<(), String> {
    if object.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err(format!("{kind} subscription has unexpected fields"));
    }
    Ok(())
}

fn valid_dex(dex: &str) -> bool {
    !dex.trim().is_empty() && dex == dex.trim() && !dex.chars().any(char::is_whitespace) && !dex.contains(':')
}

fn canonicalize_market_coin(coin: &str, dex: Option<&str>, active_context: bool) -> Result<String, String> {
    let canonical = match (coin.split_once(':'), dex) {
        (Some((coin_dex, _)), Some(dex)) if coin_dex != dex => {
            return Err("subscription market DEX conflicts with coin".to_owned());
        }
        (Some(_), _) => coin.to_owned(),
        (None, Some(dex)) => format!("{dex}:{coin}"),
        (None, None) => coin.to_owned(),
    };
    validate_market_coin(&canonical, active_context)?;
    Ok(canonical)
}

fn validate_market_coin(coin: &str, active_context: bool) -> Result<(), String> {
    if coin.trim() != coin || coin.is_empty() || coin.chars().any(char::is_whitespace) {
        return Err("subscription market identity is malformed".to_owned());
    }
    let market = match coin.split_once(':') {
        Some((dex, name)) if valid_dex(dex) && !name.is_empty() && !name.contains(':') => {
            MarketKey::hip3_perp(dex.to_owned(), name.to_owned())
        }
        Some(_) => return Err("subscription market identity is ambiguous".to_owned()),
        None if !active_context && coin.starts_with('@') => MarketKey::spot(coin.to_owned()),
        None if !coin.starts_with('@') => MarketKey::primary_perp(coin.to_owned()),
        None => return Err("spot identity is not valid for activeAssetCtx".to_owned()),
    };
    if active_context && !market.is_primary_perp() && !market.is_hip3() {
        return Err("activeAssetCtx requires a perpetual market".to_owned());
    }
    market.validate().map_err(|error| error.to_string())?;
    if market.canonical_name() != coin {
        return Err("subscription market identity is not canonical".to_owned());
    }
    Ok(())
}

fn json_object<const N: usize>(entries: [(&str, Value); N]) -> Value {
    Value::Object(entries.into_iter().map(|(key, value)| (key.to_owned(), value)).collect())
}

fn parse<T>(channel: &str, data: Value) -> Result<DecodedPayload, DecodeError>
where
    T: DeserializeOwned,
    DecodedPayload: From<T>,
{
    serde_json::from_value::<T>(data)
        .map(DecodedPayload::from)
        .map_err(|error| malformed(channel, error.to_string()))
}

fn parse_all_dexs(channel: &str, data: Value) -> Result<DecodedPayload, DecodeError> {
    let (entries, time) = match data {
        Value::Array(_) => (
            serde_json::from_value::<Vec<DexAssetCtx>>(data)
                .map_err(|error| malformed(channel, error.to_string()))?,
            None,
        ),
        Value::Object(mut object) => {
            let time = object
                .remove("time")
                .map(|value| serde_json::from_value::<Option<u64>>(value).map_err(|error| malformed(channel, error.to_string())))
                .transpose()?
                .flatten();
            let ctxs = object
                .remove("ctxs")
                .and_then(|value| value.as_object().cloned())
                .unwrap_or_else(|| object.clone());
            let entries = ctxs
                .into_iter()
                .map(|(dex, value)| {
                    let ctxs = serde_json::from_value::<Vec<AssetContext>>(value)
                        .map_err(|error| malformed(channel, error.to_string()))?;
                    Ok(DexAssetCtx { dex: (!dex.is_empty()).then_some(dex), ctxs })
                })
                .collect::<Result<Vec<_>, DecodeError>>()?;
            (entries, time)
        }
        _ => return Err(malformed(channel, "expected array or object payload")),
    };
    Ok(DecodedPayload::AllDexsAssetCtxs(AllDexsAssetCtxsPayload { entries, time }))
}

fn parse_active(channel: &str, data: Value) -> Result<DecodedPayload, DecodeError> {
    let payload = serde_json::from_value::<ActiveAssetCtxPayload>(data)
        .map_err(|error| malformed(channel, error.to_string()))?;
    validate_active_identity(channel, &payload.coin)?;
    Ok(DecodedPayload::ActiveAssetCtx(Box::new(payload)))
}

fn validate_active_identity(channel: &str, coin: &str) -> Result<(), DecodeError> {
    if coin.trim() != coin || coin.is_empty() || coin.chars().any(char::is_whitespace) {
        return Err(malformed(channel, "activeAssetCtx coin identity is malformed"));
    }
    match coin.split_once(':') {
        Some((dex, name)) if !dex.is_empty() && !name.is_empty() && !name.contains(':') => Ok(()),
        Some(_) => Err(malformed(channel, "activeAssetCtx coin identity is ambiguous")),
        None if !coin.starts_with('@') => Ok(()),
        None => Err(malformed(channel, "activeAssetCtx requires a perpetual market identity")),
    }
}

fn parse_trades(channel: &str, data: Value) -> Result<DecodedPayload, DecodeError> {
    let trades = serde_json::from_value::<Vec<TradePayload>>(data)
        .map_err(|error| malformed(channel, error.to_string()))?;
    Ok(DecodedPayload::Trades(TradesPayload { trades }))
}



fn malformed(channel: &str, reason: impl Into<String>) -> DecodeError {
    DecodeError::Malformed { channel: channel.to_owned(), reason: reason.into() }
}


impl From<SubscriptionResponse> for DecodedPayload { fn from(value: SubscriptionResponse) -> Self { Self::SubscriptionResponse(value) } }
impl From<AllMidsPayload> for DecodedPayload { fn from(value: AllMidsPayload) -> Self { Self::AllMids(value) } }
impl From<L2BookPayload> for DecodedPayload { fn from(value: L2BookPayload) -> Self { Self::L2Book(value) } }
impl From<ActiveAssetCtxPayload> for DecodedPayload { fn from(value: ActiveAssetCtxPayload) -> Self { Self::ActiveAssetCtx(Box::new(value)) } }

fn deserialize_string_map<'de, D>(deserializer: D) -> Result<BTreeMap<String, String>, D::Error>
where
    D: Deserializer<'de>,
{
    let values = BTreeMap::<String, Value>::deserialize(deserializer)?;
    values
        .into_iter()
        .map(|(key, value)| wire_string(value).map(|value| (key, value)))
        .collect::<Result<BTreeMap<_, _>, _>>()
        .map_err(serde::de::Error::custom)
}

fn deserialize_wire_string<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    wire_string(value).map_err(serde::de::Error::custom)
}

fn deserialize_optional_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    value.map(wire_string).transpose().map_err(serde::de::Error::custom)
}

fn deserialize_optional_string_vec<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<Vec<Value>>::deserialize(deserializer)?;
    value
        .map(|values| values.into_iter().map(wire_string).collect::<Result<Vec<_>, _>>())
        .transpose()
        .map_err(serde::de::Error::custom)
}

fn deserialize_optional_u64<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    value
        .map(|value| match value {
            Value::Number(number) => number.as_u64().ok_or_else(|| "expected an unsigned integer".to_owned()),
            Value::String(string) => string.parse::<u64>().map_err(|_| "expected an unsigned integer string".to_owned()),
            _ => Err("expected an unsigned integer".to_owned()),
        })
        .transpose()
        .map_err(serde::de::Error::custom)
}

fn wire_string(value: Value) -> Result<String, String> {
    match value {
        Value::String(value) => Ok(value),
        Value::Number(value) => Ok(value.to_string()),
        _ => Err("expected a JSON string or number".to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use super::{decode_frame, DecodedPayload};

    #[test]
    fn decodes_current_all_dex_context_object_shape() {
        let frame = decode_frame(
            r#"{"channel":"allDexsAssetCtxs","data":{"ctxs":{"":[{"markPx":"1.0"}],"xyz":[{"markPx":"2.0"}]}}}"#,
        )
        .expect("current allDexsAssetCtxs shape should decode");
        let DecodedPayload::AllDexsAssetCtxs(payload) = frame.data else {
            panic!("expected allDexsAssetCtxs payload");
        };
        assert_eq!(payload.entries.len(), 2);
        assert_eq!(payload.entries[0].dex, None);
        assert_eq!(payload.entries[1].dex.as_deref(), Some("xyz"));
        assert_eq!(payload.entries[1].ctxs.len(), 1);
    }

    #[test]
    fn decodes_official_all_dex_asset_ctxs_array_shape() {
        let frame = decode_frame(
            r#"{"channel":"allDexsAssetCtxs","data":[{"dex":"","assetCtxs":[{"markPx":"1.0"}]}]}"#,
        )
        .expect("official allDexsAssetCtxs shape should decode");
        let DecodedPayload::AllDexsAssetCtxs(payload) = frame.data else {
            panic!("expected allDexsAssetCtxs payload");
        };
        assert_eq!(payload.entries.len(), 1);
        assert_eq!(payload.entries[0].ctxs.len(), 1);
    }

    #[test]
    fn decodes_numeric_trade_identifier() {
        let frame = decode_frame(
            r#"{"channel":"trades","data":[{"coin":"HYPE","px":"100","sz":"1","side":"A","time":1,"tid":1114812386844916}]}"#,
        )
        .expect("numeric trade identifier should decode");
        let DecodedPayload::Trades(payload) = frame.data else {
            panic!("expected trades payload");
        };
        assert_eq!(payload.trades[0].tid.as_deref(), Some("1114812386844916"));
    }

    #[test]
    fn decodes_market_ack_with_consistent_dex_addition() {
        let frame = decode_frame(
            r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"l2Book","coin":"xyz:BTC","dex":"xyz"}}}"#,
        )
        .expect("market acknowledgement should decode");
        let DecodedPayload::SubscriptionResponse(response) = frame.data else {
            panic!("expected subscription response");
        };
        assert_eq!(response.subscription, Some(serde_json::json!({ "type": "l2Book", "coin": "xyz:BTC" })));
    }

    #[test]
    fn decodes_hyna_based_ack_with_official_separate_dex() {
        for channel in ["activeAssetCtx", "l2Book", "trades"] {
            let frame = serde_json::json!({
                "channel": "subscriptionResponse",
                "data": {
                    "method": "subscribe",
                    "subscription": { "type": channel, "coin": "BASED", "dex": "hyna" }
                }
            });
            let decoded = decode_frame(&frame.to_string()).expect("HIP-3 acknowledgement should decode");
            let DecodedPayload::SubscriptionResponse(response) = decoded.data else {
                panic!("expected subscription response");
            };
            assert_eq!(
                response.subscription,
                Some(serde_json::json!({ "type": channel, "coin": "hyna:BASED" }))
            );
        }
    }

    #[test]
    fn decodes_captured_hype_l2book_ack_with_official_options() {
        let frame = decode_frame(
            r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"l2Book","coin":"HYPE","nSigFigs":null,"mantissa":null,"fast":false}}}"#,
        )
        .expect("captured HYPE l2Book acknowledgement should decode");
        let DecodedPayload::SubscriptionResponse(response) = frame.data else {
            panic!("expected subscription response");
        };
        assert_eq!(response.subscription, Some(serde_json::json!({ "type": "l2Book", "coin": "HYPE" })));
        let numeric = decode_frame(
            r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"l2Book","coin":"HYPE","nSigFigs":5,"mantissa":2.5,"fast":true}}}"#,
        )
        .expect("numeric l2Book options should decode");
        let DecodedPayload::SubscriptionResponse(response) = numeric.data else {
            panic!("expected subscription response");
        };
        assert_eq!(response.subscription, Some(serde_json::json!({ "type": "l2Book", "coin": "HYPE" })));
    }

    #[test]
    fn rejects_malformed_l2book_options_and_unknown_fields() {
        for subscription in [
            serde_json::json!({ "type": "l2Book", "coin": "HYPE", "nSigFigs": "5" }),
            serde_json::json!({ "type": "l2Book", "coin": "HYPE", "mantissa": true }),
            serde_json::json!({ "type": "l2Book", "coin": "HYPE", "fast": 0 }),
            serde_json::json!({ "type": "l2Book", "coin": "HYPE", "extra": false }),
        ] {
            let frame = serde_json::json!({
                "channel": "subscriptionResponse",
                "data": { "method": "subscribe", "subscription": subscription },
            });
            assert!(
                decode_frame(&frame.to_string()).is_err(),
                "malformed acknowledgement should be rejected: {frame}"
            );
        }
    }

    #[test]
    fn rejects_conflicting_market_ack_dex() {
        let error = decode_frame(
            r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"l2Book","coin":"xyz:BTC","dex":"other"}}}"#,
        )
        .expect_err("conflicting market identity must be rejected");
        assert!(error.to_string().contains("DEX conflicts with coin"));
    }
}
