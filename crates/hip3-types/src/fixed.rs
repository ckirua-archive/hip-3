use serde::{Deserialize, Serialize};
use std::fmt;

/// A deterministic decimal value represented as an integer and a base-10 scale.
/// The representation is lossless and does not depend on floating point behavior.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct FixedPoint {
    pub value: i128,
    pub scale: u32,
}

impl FixedPoint {
    pub const fn new(value: i128, scale: u32) -> Self { Self { value, scale } }
    pub const fn zero() -> Self { Self { value: 0, scale: 0 } }

    pub fn from_integer(value: i128) -> Self { Self::new(value, 0) }

    pub fn rescale(self, scale: u32) -> Option<Self> {
        if scale == self.scale {
            return Some(self);
        }
        if scale > self.scale {
            let factor = 10_i128.checked_pow(scale - self.scale)?;
            Some(Self::new(self.value.checked_mul(factor)?, scale))
        } else {
            let factor = 10_i128.checked_pow(self.scale - scale)?;
            if self.value % factor != 0 { None } else { Some(Self::new(self.value / factor, scale)) }
        }
    }
}

impl fmt::Display for FixedPoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.scale == 0 { return self.value.fmt(f); }
        let negative = self.value < 0;
        let magnitude = self.value.unsigned_abs();
        let factor = 10_u128.saturating_pow(self.scale);
        let whole = magnitude / factor;
        let fraction = magnitude % factor;
        if negative { write!(f, "-")?; }
        write!(f, "{whole}.{:0width$}", fraction, width = self.scale as usize)
    }
}

/// Explicit aliases make event fields self-documenting while retaining one wire type.
pub type Price = FixedPoint;
pub type Quantity = FixedPoint;
