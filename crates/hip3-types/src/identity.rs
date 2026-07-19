use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum MarketKind {
    #[default]
    Perp,
    Spot,
}

impl fmt::Display for MarketKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self { Self::Perp => "perp", Self::Spot => "spot" })
    }
}

/// Canonical exchange identity. `dex` is empty for primary perps and spot markets.
#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct MarketKey {
    pub kind: MarketKind,
    pub dex: String,
    pub coin: String,
}
impl fmt::Display for MarketKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.kind, self.canonical_name())
    }
}


impl MarketKey {
    pub fn new(kind: MarketKind, dex: impl Into<String>, coin: impl Into<String>) -> Self {
        Self { kind, dex: dex.into(), coin: coin.into() }
    }
    pub fn primary_perp(coin: impl Into<String>) -> Self { Self::new(MarketKind::Perp, "", coin) }
    pub fn hype_perp() -> Self { Self::primary_perp("HYPE") }
    pub fn hip3_perp(dex: impl Into<String>, coin: impl Into<String>) -> Self {
        Self::new(MarketKind::Perp, dex, coin)
    }
    pub fn spot(coin: impl Into<String>) -> Self { Self::new(MarketKind::Spot, "", coin) }
    pub fn hype_spot(spot_universe_index: u32) -> Self { Self::spot(format!("@{spot_universe_index}")) }

    pub fn is_hip3(&self) -> bool { self.kind == MarketKind::Perp && !self.dex.is_empty() }
    pub fn is_primary_perp(&self) -> bool { self.kind == MarketKind::Perp && self.dex.is_empty() }
    pub fn is_spot(&self) -> bool { self.kind == MarketKind::Spot }
    pub fn canonical_name(&self) -> String {
        if self.dex.is_empty() { self.coin.clone() } else { format!("{}:{}", self.dex, self.coin) }
    }

    pub fn validate(&self) -> Result<(), IdentityError> {
        if self.coin.trim().is_empty() { return Err(IdentityError::EmptyCoin); }
        if self.kind == MarketKind::Spot && !self.dex.is_empty() {
            return Err(IdentityError::SpotDex);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AssetId(pub u32);

impl AssetId {
    pub const fn primary_perp(index_in_meta: u32) -> Self { Self(index_in_meta) }
    pub const fn hip3_perp(dex_index: u32, index_in_meta: u32) -> Self {
        Self(100_000 + dex_index * 10_000 + index_in_meta)
    }
    pub const fn spot(spot_universe_index: u32) -> Self { Self(10_000 + spot_universe_index) }
    pub fn checked_hip3_perp(dex_index: u32, index_in_meta: u32) -> Option<Self> {
        100_000u32.checked_add(dex_index.checked_mul(10_000)?)?.checked_add(index_in_meta).map(Self)
    }
    pub fn checked_spot(spot_universe_index: u32) -> Option<Self> { 10_000u32.checked_add(spot_universe_index).map(Self) }
}

impl fmt::Display for AssetId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SymbolId(pub u64);

impl fmt::Display for SymbolId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum IdentityError {
    EmptyCoin,
    EmptyDex,
    SpotDex,
    MissingDexIndex,
    MissingMetadataIndex,
    MissingSpotUniverseIndex,
    InvalidAssetId,
}

impl fmt::Display for IdentityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::EmptyCoin => "coin is empty",
            Self::EmptyDex => "HIP-3 DEX is empty",
            Self::SpotDex => "spot market cannot have a DEX",
            Self::MissingDexIndex => "HIP-3 DEX index is missing",
            Self::MissingMetadataIndex => "metadata index is missing",
            Self::MissingSpotUniverseIndex => "spot universe index is missing",
            Self::InvalidAssetId => "asset ID overflow",
        })
    }
}
impl std::error::Error for IdentityError {}
