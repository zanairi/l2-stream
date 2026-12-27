use serde::Deserialize;
use std::fmt;

pub const PRICE_DECIMALS: u32 = 2; // e.g. "45062.70" -> 4_506_270 (1 tick = 0.01)
pub const QTY_DECIMALS: u32 = 3; // e.g. "5.914"    -> 5_914     (1 lot  = 0.001)
pub const EXPECTED_EVENT_TYPE: &str = "depthUpdate";
pub const EXPECTED_SYMBOL: &str = "BTCUSDT";

#[derive(Debug, Deserialize)]
pub struct RawDepthUpdate {
    #[serde(rename = "e")]
    pub event_type: String,
    #[serde(rename = "E")]
    pub event_time: u64,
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

impl RawDepthUpdate {
    pub fn has_expected_header(&self) -> bool {
        self.event_type == EXPECTED_EVENT_TYPE && self.symbol == EXPECTED_SYMBOL
    }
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
    NonPositivePrice,
}

impl fmt::Display for ParseFixedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "empty number"),
            Self::InvalidFormat => {
                write!(f, "invalid number format (negative or non-digit character)")
            }
            Self::TooManyDecimals => write!(f, "more decimal places than expected"),
            Self::Overflow => write!(f, "number does not fit in an i64"),
            Self::NonPositivePrice => write!(f, "price must be greater than zero"),
        }
    }
}

impl std::error::Error for ParseFixedError {}

pub fn parse_fixed_point(input: &str, decimals: u32) -> Result<i64, ParseFixedError> {
    if input.is_empty() {
        return Err(ParseFixedError::EmptyInput);
    }

    let (int_part, raw_frac_part) = match input.split_once('.') {
        Some((i, f)) => {
            if f.is_empty() {
                return Err(ParseFixedError::InvalidFormat);
            }
            (i, f)
        }
        None => (input, ""),
    };

    if int_part.is_empty()
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !raw_frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(ParseFixedError::InvalidFormat);
    }

    let dec_usize = decimals as usize;
    let frac_part = if raw_frac_part.len() > dec_usize {
        let (kept, extra) = raw_frac_part.split_at(dec_usize);
        if !extra.bytes().all(|b| b == b'0') {
            return Err(ParseFixedError::TooManyDecimals);
        }
        kept
    } else {
        raw_frac_part
    };

    let frac_len = frac_part.len() as u32;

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
    if price <= 0 {
        return Err(ParseFixedError::NonPositivePrice);
    }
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
        assert_eq!(
            parse_fixed_point("-10.50", 2),
            Err(ParseFixedError::InvalidFormat)
        );
        assert_eq!(
            parse_fixed_point("12.34.56", 2),
            Err(ParseFixedError::InvalidFormat)
        );
        assert_eq!(
            parse_fixed_point("95123.456", 2),
            Err(ParseFixedError::TooManyDecimals)
        );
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
        assert_eq!(packet.first_update_id, 12512040262981);
        assert_eq!(packet.event_time, 1797905079229);
        // Checking lengths is not enough: with "b" and "a" swapped, each side still has one row.
        assert_eq!(packet.bids, [["45062.60", "3.513"]]);
        assert_eq!(packet.asks, [["45062.70", "5.914"]]);
        assert!(packet.has_expected_header());

        let wrong_event = RawDepthUpdate {
            event_type: "bookTicker".to_string(),
            ..packet
        };
        assert!(!wrong_event.has_expected_header());
        Ok(())
    }

    #[test]
    fn parse_fixed_point_dot_edges_and_trailing_zeros() {
        assert_eq!(
            parse_fixed_point("123.", 2),
            Err(ParseFixedError::InvalidFormat)
        );
        assert_eq!(
            parse_fixed_point(".5", 2),
            Err(ParseFixedError::InvalidFormat)
        );
        assert_eq!(
            parse_fixed_point(".", 2),
            Err(ParseFixedError::InvalidFormat)
        );
        assert_eq!(parse_fixed_point("0.0000", 3), Ok(0));
        assert_eq!(parse_fixed_point("45062.700000", 2), Ok(4_506_270));
        assert_eq!(
            parse_fixed_point("0.00001234", 3),
            Err(ParseFixedError::TooManyDecimals)
        );
        assert_eq!(
            parse_fixed_point("45062.701", 2),
            Err(ParseFixedError::TooManyDecimals)
        );
    }

    #[test]
    fn parse_fixed_point_i64_max_fraction_addition_boundary() {
        // i64::MAX = 9_223_372_036_854_775_807
        assert_eq!(parse_fixed_point("92233720368547758.07", 2), Ok(i64::MAX));
        assert_eq!(
            parse_fixed_point("92233720368547758.08", 2),
            Err(ParseFixedError::Overflow)
        );
    }

    #[test]
    fn parse_level_rejects_zero_price_but_allows_zero_qty() {
        assert_eq!(
            parse_level(&["0.00".to_string(), "1.000".to_string()], 2, 3),
            Err(ParseFixedError::NonPositivePrice)
        );
        assert_eq!(
            parse_level(&["0".to_string(), "0".to_string()], 2, 3),
            Err(ParseFixedError::NonPositivePrice)
        );
        assert_eq!(
            parse_level(&["45000.00".to_string(), "0.0000".to_string()], 2, 3),
            Ok(PriceLevel {
                price: 4_500_000,
                qty: 0,
            })
        );
    }
}
