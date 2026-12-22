use serde::Deserialize;
use std::fmt;

pub const PRICE_DECIMALS: u32 = 2; // Örn: "45062.70" -> 4_506_270 (1 tick = 0.01)
pub const QTY_DECIMALS: u32 = 3;   // Örn: "5.914"    -> 5_914     (1 lot  = 0.001)

#[derive(Debug, Deserialize)]
pub struct RawDepthUpdate {
    #[serde(rename = "e")]
    pub event_type: String,
    #[serde(rename = "E")]
    pub event_time: u64,
    #[serde(rename = "T")]
    pub transaction_time: u64,
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "U")]
    pub first_update_id: u64,
    #[serde(rename = "u")]
    pub final_update_id: u64,
    #[serde(rename = "pu")]
    pub prev_final_update_id: u64,
    #[serde(rename = "b")]
    pub bids: Vec<[String; 2]>,
    #[serde(rename = "a")]
    pub asks: Vec<[String; 2]>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PriceLevel {
    pub price: i64,
    pub qty: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ParseFixedError {
    EmptyInput,
    InvalidFormat,
    TooManyDecimals,
    Overflow,
}

impl fmt::Display for ParseFixedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "Boş sayı metni geldi"),
            Self::InvalidFormat => write!(f, "Geçersiz sayı biçimi (negatif veya rakam dışı karakter)"),
            Self::TooManyDecimals => write!(f, "Beklenenden fazla ondalık basamak var"),
            Self::Overflow => write!(f, "Sayı i64 sınırını aştı (taşma)"),
        }
    }
}

impl std::error::Error for ParseFixedError {}

pub fn parse_fixed_point(input: &str, decimals: u32) -> Result<i64, ParseFixedError> {
    if input.is_empty() {
        return Err(ParseFixedError::EmptyInput);
    }

    let (int_part, frac_part) = match input.split_once('.') {
        Some((i, f)) => (i, f),
        None => (input, ""),
    };

    if int_part.is_empty()
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(ParseFixedError::InvalidFormat);
    }

    let frac_len = frac_part.len() as u32;
    if frac_len > decimals {
        return Err(ParseFixedError::TooManyDecimals);
    }

    let int_val = int_part
        .parse::<i64>()
        .map_err(|_| ParseFixedError::Overflow)?;
    let scale = 10_i64
        .checked_pow(decimals)
        .ok_or(ParseFixedError::Overflow)?;
    let scaled_int = int_val
        .checked_mul(scale)
        .ok_or(ParseFixedError::Overflow)?;

    let frac_val = if frac_part.is_empty() {
        0
    } else {
        let raw_frac = frac_part
            .parse::<i64>()
            .map_err(|_| ParseFixedError::Overflow)?;
        let pad_factor = 10_i64
            .checked_pow(decimals - frac_len)
            .ok_or(ParseFixedError::Overflow)?;
        raw_frac
            .checked_mul(pad_factor)
            .ok_or(ParseFixedError::Overflow)?
    };

    scaled_int
        .checked_add(frac_val)
        .ok_or(ParseFixedError::Overflow)
}

pub fn parse_level(
    raw: &[String; 2],
    price_decimals: u32,
    qty_decimals: u32,
) -> Result<PriceLevel, ParseFixedError> {
    let price = parse_fixed_point(&raw[0], price_decimals)?;
    let qty = parse_fixed_point(&raw[1], qty_decimals)?;
    Ok(PriceLevel { price, qty })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_fixed_point_valid_cases() {
        assert_eq!(parse_fixed_point("95123.45", 2), Ok(9_512_345));
        assert_eq!(parse_fixed_point("45062.7", 2), Ok(4_506_270));
        assert_eq!(parse_fixed_point("1000", 2), Ok(100_000));
        assert_eq!(parse_fixed_point("5.914", 3), Ok(5_914));
        assert_eq!(parse_fixed_point("0.000", 3), Ok(0));
    }

    #[test]
    fn parse_fixed_point_error_cases() {
        assert_eq!(parse_fixed_point("", 2), Err(ParseFixedError::EmptyInput));
        assert_eq!(parse_fixed_point("-10.50", 2), Err(ParseFixedError::InvalidFormat));
        assert_eq!(parse_fixed_point("12.34.56", 2), Err(ParseFixedError::InvalidFormat));
        assert_eq!(parse_fixed_point("95123.456", 2), Err(ParseFixedError::TooManyDecimals));
        assert_eq!(
            parse_fixed_point("99999999999999999999.00", 2),
            Err(ParseFixedError::Overflow)
        );
    }

    #[test]
    fn deserialize_sample_binance_packet() -> Result<(), Box<dyn std::error::Error>> {
        let json = r#"{
            "e": "depthUpdate",
            "E": 1797905079229,
            "T": 1797905079227,
            "s": "BTCUSDT",
            "U": 12512040262981,
            "u": 12512040272711,
            "pu": 12512040262890,
            "b": [["45062.60", "3.513"]],
            "a": [["45062.70", "5.914"]]
        }"#;

        let packet: RawDepthUpdate = serde_json::from_str(json)?;
        assert_eq!(packet.event_type, "depthUpdate");
        assert_eq!(packet.final_update_id, 12512040272711);
        assert_eq!(packet.prev_final_update_id, 12512040262890);
        assert_eq!(packet.bids.len(), 1);
        assert_eq!(packet.asks.len(), 1);
        Ok(())
    }
}
