use crate::identity::{AssetId, IdentityError, MarketKey, MarketKind, SymbolId};
use crate::fixed::Price;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AssetContextData {
    pub mark_price: Option<Price>,
    pub oracle_price: Option<Price>,
    pub funding: Option<Price>,
}

/// Normalized metadata input. Parsing exchange JSON is intentionally outside this crate.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MetadataSymbol {
    pub key: MarketKey,
    pub dex_index: Option<u32>,
    pub metadata_index: Option<u32>,
    pub spot_universe_index: Option<u32>,
    pub size_decimals: Option<u8>,
    pub price_decimals: Option<u8>,
    pub tradeable: bool,
    pub delisted: bool,
}

impl MetadataSymbol {
    pub fn primary_perp(coin: impl Into<String>, index_in_meta: u32, size_decimals: u8) -> Self {
        Self { key: MarketKey::primary_perp(coin), dex_index: None, metadata_index: Some(index_in_meta), spot_universe_index: None, size_decimals: Some(size_decimals), price_decimals: None, tradeable: true, delisted: false }
    }
    pub fn hype_perp(index_in_meta: u32, size_decimals: u8) -> Self { Self::primary_perp("HYPE", index_in_meta, size_decimals) }
    pub fn spot(coin: impl Into<String>, spot_universe_index: u32, size_decimals: u8) -> Self {
        Self { key: MarketKey::spot(coin), dex_index: None, metadata_index: None, spot_universe_index: Some(spot_universe_index), size_decimals: Some(size_decimals), price_decimals: None, tradeable: true, delisted: false }
    }
    pub fn hype_spot(spot_universe_index: u32, size_decimals: u8) -> Self { Self::spot(format!("@{spot_universe_index}"), spot_universe_index, size_decimals) }
    pub fn hip3_perp(dex: impl Into<String>, coin: impl Into<String>, dex_index: u32, index_in_meta: u32, size_decimals: u8) -> Self {
        Self { key: MarketKey::hip3_perp(dex, coin), dex_index: Some(dex_index), metadata_index: Some(index_in_meta), spot_universe_index: None, size_decimals: Some(size_decimals), price_decimals: None, tradeable: true, delisted: false }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Symbol {
    pub key: MarketKey,
    pub id: SymbolId,
    pub asset_id: AssetId,
    pub dex_index: Option<u32>,
    pub metadata_index: u32,
    pub size_decimals: u8,
    pub price_decimals: Option<u8>,
    pub tradeable: bool,
    pub delisted: bool,
    pub latest_context: Option<AssetContextData>,
}

impl Symbol { pub fn is_active(&self) -> bool { self.tradeable && !self.delisted } }

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RegistrySnapshot {
    pub symbols: Vec<Symbol>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RegistryDiff {
    pub added: Vec<Symbol>,
    pub removed: Vec<Symbol>,
    pub changed: Vec<SymbolChange>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SymbolChange { pub before: Symbol, pub after: Symbol }

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum RegistryError {
    #[error("required HYPE perpetual is missing")]
    MissingHypePerp,
    #[error("required HYPE spot is missing")]
    MissingHypeSpot,
    #[error("invalid metadata identity for {key}: {reason}")]
    InvalidIdentity { key: String, reason: String },
    #[error("duplicate market identity: {0}")]
    DuplicateMarket(MarketKey),
    #[error("duplicate asset ID: {0}")]
    DuplicateAsset(AssetId),
    #[error("duplicate symbol ID: {0}")]
    DuplicateSymbol(SymbolId),
    #[error("asset ID overflow for {0}")]
    AssetOverflow(MarketKey),
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SymbolRegistry { symbols: Vec<Symbol> }

impl SymbolRegistry {
    pub fn new(symbols: Vec<Symbol>) -> Result<Self, RegistryError> {
        let mut registry = Self { symbols };
        registry.symbols.sort_by(|a, b| a.key.cmp(&b.key));
        registry.validate_integrity()?;
        Ok(registry)
    }

    pub fn from_metadata(entries: impl IntoIterator<Item = MetadataSymbol>) -> Result<Self, RegistryError> {
        Self::from_metadata_with_previous(entries, None)
    }

    pub fn from_metadata_with_previous(entries: impl IntoIterator<Item = MetadataSymbol>, previous: Option<&Self>) -> Result<Self, RegistryError> {
        let mut normalized = Vec::new();
        for entry in entries {
            let key_string = entry.key.canonical_name();
            if entry.key.kind == MarketKind::Perp && entry.key.dex.is_empty() && entry.dex_index.is_some() {
                return Err(RegistryError::InvalidIdentity { key: key_string, reason: IdentityError::EmptyDex.to_string() });
            }
            // Delisted markets and unrelated primary/spot instruments are not part of Feed 0.
            if entry.delisted { continue; }
            if entry.key.is_primary_perp() && entry.key.coin != "HYPE" { continue; }
            if entry.key.is_spot() && entry.key.coin != "@107" { continue; }
            entry.key.validate().map_err(|e| RegistryError::InvalidIdentity { key: key_string.clone(), reason: e.to_string() })?;
            let metadata_index = if entry.key.kind == MarketKind::Spot {
                entry.spot_universe_index.ok_or_else(|| RegistryError::InvalidIdentity { key: key_string.clone(), reason: IdentityError::MissingSpotUniverseIndex.to_string() })?
            } else {
                entry.metadata_index.ok_or_else(|| RegistryError::InvalidIdentity { key: key_string.clone(), reason: IdentityError::MissingMetadataIndex.to_string() })?
            };
            if entry.key.is_hip3() && entry.dex_index.is_none() {
                return Err(RegistryError::InvalidIdentity { key: key_string, reason: IdentityError::MissingDexIndex.to_string() });
            }
            let size_decimals = entry.size_decimals.ok_or_else(|| RegistryError::InvalidIdentity { key: key_string.clone(), reason: "size decimals are missing".into() })?;
            let asset_id = if entry.key.kind == MarketKind::Spot {
                AssetId::checked_spot(metadata_index)
            } else if let Some(dex_index) = entry.dex_index {
                AssetId::checked_hip3_perp(dex_index, metadata_index)
            } else { Some(AssetId::primary_perp(metadata_index)) };
            let asset_id = asset_id.ok_or_else(|| RegistryError::AssetOverflow(entry.key.clone()))?;
            let id = previous.and_then(|old| old.lookup(&entry.key).map(|s| s.id)).unwrap_or(SymbolId(0));
            normalized.push((entry, metadata_index, asset_id, id, size_decimals));
        }
        normalized.sort_by(|a, b| a.0.key.cmp(&b.0.key));
        let mut next_id = previous.map(|p| p.symbols.iter().map(|s| s.id.0).max().unwrap_or(0) + 1).unwrap_or(1);
        let symbols = normalized.into_iter().map(|(entry, metadata_index, asset_id, old_id, size_decimals)| {
            let id = if old_id.0 == 0 { let result = SymbolId(next_id); next_id += 1; result } else { old_id };
            Symbol { key: entry.key, id, asset_id, dex_index: entry.dex_index, metadata_index, size_decimals, price_decimals: entry.price_decimals, tradeable: entry.tradeable, delisted: entry.delisted, latest_context: None }
        }).collect();
        let registry = Self::new(symbols)?;
        registry.validate_required_universe()?;
        Ok(registry)
    }

    pub fn complete_universe(entries: impl IntoIterator<Item = MetadataSymbol>) -> Result<Self, RegistryError> { Self::from_metadata(entries) }
    pub fn build_complete_universe(entries: impl IntoIterator<Item = MetadataSymbol>) -> Result<Self, RegistryError> { Self::from_metadata(entries) }

    pub fn snapshot(&self) -> RegistrySnapshot { RegistrySnapshot { symbols: self.symbols.clone() } }
    pub fn symbols(&self) -> &[Symbol] { &self.symbols }
    pub fn len(&self) -> usize { self.symbols.len() }
    pub fn is_empty(&self) -> bool { self.symbols.is_empty() }
    pub fn lookup(&self, key: &MarketKey) -> Option<&Symbol> { self.symbols.binary_search_by(|s| s.key.cmp(key)).ok().map(|i| &self.symbols[i]) }
    pub fn by_asset_id(&self, id: AssetId) -> Option<&Symbol> { self.symbols.iter().find(|s| s.asset_id == id) }
    pub fn lookup_asset(&self, id: AssetId) -> Option<&Symbol> { self.by_asset_id(id) }
    pub fn lookup_coin(&self, kind: MarketKind, dex: &str, coin: &str) -> Option<&Symbol> { self.lookup(&MarketKey::new(kind, dex, coin)) }
    pub fn validate(&self) -> Result<(), RegistryError> { self.validate_integrity().and_then(|_| self.validate_required_universe()) }

    fn validate_integrity(&self) -> Result<(), RegistryError> {
        let mut keys = BTreeSet::new(); let mut assets = BTreeSet::new(); let mut ids = BTreeSet::new();
        for symbol in &self.symbols {
            symbol.key.validate().map_err(|e| RegistryError::InvalidIdentity { key: symbol.key.canonical_name(), reason: e.to_string() })?;
            if !keys.insert(symbol.key.clone()) { return Err(RegistryError::DuplicateMarket(symbol.key.clone())); }
            if !assets.insert(symbol.asset_id) { return Err(RegistryError::DuplicateAsset(symbol.asset_id)); }
            if !ids.insert(symbol.id) { return Err(RegistryError::DuplicateSymbol(symbol.id)); }
            if symbol.key.is_hip3() && symbol.dex_index.is_none() { return Err(RegistryError::InvalidIdentity { key: symbol.key.canonical_name(), reason: IdentityError::MissingDexIndex.to_string() }); }
        }
        Ok(())
    }

    pub fn validate_required_universe(&self) -> Result<(), RegistryError> {
        if self.lookup(&MarketKey::hype_perp()).is_none() { return Err(RegistryError::MissingHypePerp); }
        let spot = self.symbols.iter().find(|s| s.key.kind == MarketKind::Spot && s.key.dex.is_empty() && s.key.coin == "@107");
        if spot.is_none() { return Err(RegistryError::MissingHypeSpot); }
        Ok(())
    }

    pub fn diff(previous: &Self, current: &Self) -> RegistryDiff {
        let old: BTreeMap<_, _> = previous.symbols.iter().map(|s| (&s.key, s)).collect();
        let new: BTreeMap<_, _> = current.symbols.iter().map(|s| (&s.key, s)).collect();
        let mut diff = RegistryDiff::default();
        for (key, symbol) in &new { if let Some(before) = old.get(key) { if *before != *symbol { diff.changed.push(SymbolChange { before: (*before).clone(), after: (*symbol).clone() }); } } else { diff.added.push((*symbol).clone()); } }
        for (key, symbol) in &old { if !new.contains_key(key) { diff.removed.push((*symbol).clone()); } }
        diff.added.sort_by(|a,b| a.key.cmp(&b.key)); diff.removed.sort_by(|a,b| a.key.cmp(&b.key)); diff.changed.sort_by(|a,b| a.after.key.cmp(&b.after.key));
        diff
    }
}
