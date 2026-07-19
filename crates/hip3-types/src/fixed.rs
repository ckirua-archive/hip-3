use serde::{
    de::{self, Deserializer, MapAccess, Visitor},
    Deserialize, Serialize,
};
use std::fmt;

/// A deterministic decimal value represented as an integer and a base-10 scale.
/// The representation is lossless and does not depend on floating point behavior.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct FixedPoint {
    pub value: i128,
    pub scale: u32,
}

impl Serialize for FixedPoint {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for FixedPoint {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(FixedPointVisitor)
    }
}

struct FixedPointVisitor;

impl<'de> Visitor<'de> for FixedPointVisitor {
    type Value = FixedPoint;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a decimal string or a safely representable number")
    }

    fn visit_str<E>(self, value: &str) -> Result<FixedPoint, E>
    where
        E: de::Error,
    {
        parse_decimal(value).map_err(E::custom)
    }

    fn visit_borrowed_str<E>(self, value: &'de str) -> Result<FixedPoint, E>
    where
        E: de::Error,
    {
        self.visit_str(value)
    }

    fn visit_string<E>(self, value: String) -> Result<FixedPoint, E>
    where
        E: de::Error,
    {
        self.visit_str(&value)
    }

    fn visit_i128<E>(self, value: i128) -> Result<FixedPoint, E>
    where
        E: de::Error,
    {
        Ok(FixedPoint::from_integer(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<FixedPoint, E>
    where
        E: de::Error,
    {
        self.visit_i128(value.into())
    }

    fn visit_u128<E>(self, value: u128) -> Result<FixedPoint, E>
    where
        E: de::Error,
    {
        let value =
            i128::try_from(value).map_err(|_| E::custom("unsigned number does not fit in i128"))?;
        self.visit_i128(value)
    }

    fn visit_u64<E>(self, value: u64) -> Result<FixedPoint, E>
    where
        E: de::Error,
    {
        self.visit_u128(value.into())
    }

    fn visit_f64<E>(self, value: f64) -> Result<FixedPoint, E>
    where
        E: de::Error,
    {
        if !value.is_finite() {
            return Err(E::custom("floating-point number must be finite"));
        }
        // Values at this boundary are not safely representable as f64: both
        // i128::MAX + 1 and i128::MIN - 1 round to the same f64 as the bound.
        // Rejecting the boundary avoids accepting an out-of-range integer
        // after its source representation has been rounded.
        if value.abs() >= 2_f64.powi(127) {
            return Err(E::custom("floating-point number does not fit in i128"));
        }
        parse_decimal(&value.to_string()).map_err(E::custom)
    }

    fn visit_map<M>(self, mut map: M) -> Result<FixedPoint, M::Error>
    where
        M: MapAccess<'de>,
    {
        let mut value = None;
        let mut scale = None;
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "value" => {
                    if value.is_some() {
                        return Err(de::Error::duplicate_field("value"));
                    }
                    value = Some(map.next_value::<i128>()?);
                }
                "scale" => {
                    if scale.is_some() {
                        return Err(de::Error::duplicate_field("scale"));
                    }
                    scale = Some(map.next_value::<u32>()?);
                }
                _ => {
                    let _: de::IgnoredAny = map.next_value()?;
                }
            }
        }
        let value = value.ok_or_else(|| de::Error::missing_field("value"))?;
        let scale = scale.ok_or_else(|| de::Error::missing_field("scale"))?;
        Ok(FixedPoint::new(value, scale))
    }
}

fn parse_decimal(input: &str) -> Result<FixedPoint, &'static str> {
    let bytes = input.as_bytes();
    if bytes.is_empty() {
        return Err("decimal string is empty");
    }

    let mut index = 0;
    let negative = match bytes[0] {
        b'-' => {
            index = 1;
            true
        }
        b'+' => {
            index = 1;
            false
        }
        _ => false,
    };
    if index == bytes.len() {
        return Err("decimal string has no digits");
    }

    let exponent_index = bytes[index..]
        .iter()
        .position(|byte| *byte == b'e' || *byte == b'E')
        .map(|offset| index + offset)
        .unwrap_or(bytes.len());
    let mantissa = &bytes[index..exponent_index];
    let mut magnitude = 0_u128;
    let mut fractional_digits = 0_u64;
    let mut digits = 0_u64;
    let mut seen_decimal = false;
    for byte in mantissa {
        if *byte == b'.' {
            if seen_decimal {
                return Err("decimal string has multiple decimal points");
            }
            seen_decimal = true;
            continue;
        }
        if !byte.is_ascii_digit() {
            return Err("invalid character in decimal string");
        }
        magnitude = magnitude
            .checked_mul(10)
            .and_then(|value| value.checked_add(u128::from(*byte - b'0')))
            .ok_or("decimal string overflows")?;
        digits += 1;
        if seen_decimal {
            fractional_digits += 1;
        }
    }
    if digits == 0 {
        return Err("decimal string has no digits");
    }

    let exponent = if exponent_index == bytes.len() {
        0_i64
    } else {
        let exponent_bytes = &bytes[exponent_index + 1..];
        if exponent_bytes.is_empty() {
            return Err("decimal exponent has no digits");
        }
        let mut exponent = 0_i64;
        let mut exponent_negative = false;
        let mut exponent_index = 0;
        if matches!(exponent_bytes[0], b'+' | b'-') {
            exponent_negative = exponent_bytes[0] == b'-';
            exponent_index = 1;
        }
        if exponent_index == exponent_bytes.len() {
            return Err("decimal exponent has no digits");
        }
        for byte in &exponent_bytes[exponent_index..] {
            if !byte.is_ascii_digit() {
                return Err("invalid character in decimal exponent");
            }
            exponent = exponent
                .checked_mul(10)
                .and_then(|value| value.checked_add(i64::from(*byte - b'0')))
                .ok_or("decimal exponent overflows")?;
        }
        if exponent_negative { -exponent } else { exponent }
    };

    let (scale, multiplication) = if exponent >= 0 {
        let exponent = exponent as u64;
        if exponent >= fractional_digits {
            (0, exponent - fractional_digits)
        } else {
            (
                u32::try_from(fractional_digits - exponent)
                    .map_err(|_| "decimal scale overflows")?,
                0,
            )
        }
    } else {
        let scale = fractional_digits
            .checked_add(exponent.unsigned_abs())
            .ok_or("decimal scale overflows")?;
        (u32::try_from(scale).map_err(|_| "decimal scale overflows")?, 0)
    };

    if multiplication > 0 && magnitude != 0 {
        let power = u32::try_from(multiplication).map_err(|_| "decimal number overflows")?;
        magnitude = magnitude
            .checked_mul(10_u128.checked_pow(power).ok_or("decimal number overflows")?)
            .ok_or("decimal number overflows")?;
    }
    let limit = if negative { 1_u128 << 127 } else { i128::MAX as u128 };
    if magnitude > limit {
        return Err("decimal number overflows i128");
    }
    let value = if negative {
        if magnitude == 1_u128 << 127 {
            i128::MIN
        } else {
            -i128::try_from(magnitude).map_err(|_| "decimal number overflows i128")?
        }
    } else {
        i128::try_from(magnitude).map_err(|_| "decimal number overflows i128")?
    };
    Ok(FixedPoint::new(value, scale))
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
        let negative = self.value < 0;
        let digits = self.value.unsigned_abs().to_string();
        if negative {
            f.write_str("-")?;
        }
        if self.scale == 0 {
            return f.write_str(&digits);
        }

        let scale = self.scale as usize;
        if digits.len() > scale {
            let split = digits.len() - scale;
            f.write_str(&digits[..split])?;
            f.write_str(".")?;
            f.write_str(&digits[split..])
        } else {
            f.write_str("0.")?;
            for _ in 0..(scale - digits.len()) {
                f.write_str("0")?;
            }
            f.write_str(&digits)
        }
    }
}

/// Explicit aliases make event fields self-documenting while retaining one wire type.
pub type Price = FixedPoint;
pub type Quantity = FixedPoint;

#[cfg(test)]
mod tests {
    use super::FixedPoint;

    #[test]
    fn decimal_strings_are_exact_and_preserve_scale() {
        let value = FixedPoint::new(10735, 2);
        assert_eq!(serde_json::to_string(&value).unwrap(), "\"107.35\"");
        assert_eq!(
            serde_json::from_str::<FixedPoint>("\"107.3500\"").unwrap(),
            FixedPoint::new(1_073_500, 4)
        );
        assert_eq!(
            serde_json::from_str::<FixedPoint>("\"-0.05\"").unwrap(),
            FixedPoint::new(-5, 2)
        );
        assert_eq!(
            serde_json::from_str::<FixedPoint>("\"42\"").unwrap(),
            FixedPoint::from_integer(42)
        );
    }

    #[test]
    fn numeric_forms_and_legacy_map_are_supported_safely() {
        assert_eq!(
            serde_json::from_str::<FixedPoint>("123").unwrap(),
            FixedPoint::from_integer(123)
        );
        assert_eq!(
            serde_json::from_str::<FixedPoint>("1.25").unwrap(),
            FixedPoint::new(125, 2)
        );
        assert_eq!(
            serde_json::from_str::<FixedPoint>(r#"{"value":10735,"scale":2}"#).unwrap(),
            FixedPoint::new(10735, 2)
        );
        assert!(serde_json::from_str::<FixedPoint>(
            "170141183460469231731687303715884105728"
        )
        .is_err());
    }

    #[test]
    fn message_pack_uses_decimal_string_not_i128() {
        let value = FixedPoint::new(10735, 2);
        let encoded = rmp_serde::to_vec(&value).unwrap();
        assert_eq!(encoded[0], 0xa6);
        assert_eq!(rmp_serde::from_slice::<FixedPoint>(&encoded).unwrap(), value);
    }
}
