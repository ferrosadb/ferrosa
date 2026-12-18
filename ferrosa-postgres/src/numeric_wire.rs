// Copyright (C) 2026, Ferrosa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! PostgreSQL's binary `numeric` format (`numeric_send`, OID 1700).
//!
//! Correctness: the bytes equal PostgreSQL's `numeric_send` for the same value
//! and display scale (pinned by tests taken from PostgreSQL 16).
//! Last revised: 2026-12-11
//! Last changed: Created (t_fc9f020a); binary numeric results were refused.
//!
//! The layout is a header of four 16-bit big-endian fields, `ndigits`,
//! `weight`, `sign` and `dscale`, then `ndigits` base-10000 digits. `weight` is
//! the power of 10000 of the first digit; leading and trailing zero digits are
//! not sent. `dscale` is the number of decimal places to display.

use num_bigint::{BigInt, Sign};

const POSITIVE: u16 = 0x0000;
const NEGATIVE: u16 = 0x4000;
const NAN: u16 = 0xC000;
const PLUS_INFINITY: u16 = 0xD000;
const MINUS_INFINITY: u16 = 0xF000;
/// PostgreSQL sends this display scale with an infinity.
const INFINITY_DSCALE: u16 = 0x0020;

/// `unscaled * 10^-scale`, displayed with `max(scale, 0)` decimal places.
///
/// # Errors
///
/// A value whose digit count or weight does not fit PostgreSQL's 16-bit
/// header fields.
pub(crate) fn encode(unscaled: &BigInt, scale: i32) -> Result<Vec<u8>, String> {
    let dscale = u16::try_from(scale.max(0))
        .map_err(|_| format!("numeric scale {scale} exceeds PostgreSQL's display scale"))?;
    let (sign, magnitude) = unscaled.clone().into_parts();
    let mut decimal = magnitude.to_string();
    // A negative scale is trailing zeros of the integer part.
    if scale < 0 {
        decimal.push_str(&"0".repeat(scale.unsigned_abs() as usize));
    }
    let frac_len = scale.max(0) as usize;
    if decimal.len() <= frac_len {
        decimal.insert_str(0, &"0".repeat(frac_len + 1 - decimal.len()));
    }
    let (int_part, frac_part) = decimal.split_at(decimal.len() - frac_len);
    let groups = base_10000_groups(int_part, frac_part);
    let int_groups = int_part.len().div_ceil(4) as i64;
    let first = groups.iter().position(|g| *g != 0);
    let last = groups.iter().rposition(|g| *g != 0);
    let (digits, weight) = match (first, last) {
        (Some(first), Some(last)) => (&groups[first..=last], int_groups - 1 - first as i64),
        _ => (&groups[..0], 0),
    };
    let ndigits = i16::try_from(digits.len())
        .map_err(|_| format!("numeric has {} base-10000 digits", digits.len()))?;
    let weight = i16::try_from(weight).map_err(|_| format!("numeric weight {weight}"))?;
    let sign = match (sign, digits.is_empty()) {
        (Sign::Minus, false) => NEGATIVE,
        _ => POSITIVE,
    };
    let mut out = header(ndigits, weight, sign, dscale);
    for digit in digits {
        out.extend_from_slice(&digit.to_be_bytes());
    }
    Ok(out)
}

/// NaN or an infinity, as PostgreSQL 14+ sends them.
pub(crate) fn encode_special(value: f64) -> Option<Vec<u8>> {
    if value.is_nan() {
        return Some(header(0, 0, NAN, 0));
    }
    if value.is_infinite() {
        let sign = if value > 0.0 {
            PLUS_INFINITY
        } else {
            MINUS_INFINITY
        };
        return Some(header(0, 0, sign, INFINITY_DSCALE));
    }
    None
}

fn header(ndigits: i16, weight: i16, sign: u16, dscale: u16) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + 2 * ndigits.max(0) as usize);
    out.extend_from_slice(&ndigits.to_be_bytes());
    out.extend_from_slice(&weight.to_be_bytes());
    out.extend_from_slice(&sign.to_be_bytes());
    out.extend_from_slice(&dscale.to_be_bytes());
    out
}

/// The integer part left-padded and the fraction right-padded to whole groups
/// of four decimal digits, each group a base-10000 digit.
fn base_10000_groups(int_part: &str, frac_part: &str) -> Vec<i16> {
    let int_pad = (4 - int_part.len() % 4) % 4;
    let frac_pad = (4 - frac_part.len() % 4) % 4;
    let padded: Vec<u8> = std::iter::repeat_n(b'0', int_pad)
        .chain(int_part.bytes())
        .chain(frac_part.bytes())
        .chain(std::iter::repeat_n(b'0', frac_pad))
        .collect();
    padded
        .chunks(4)
        .map(|group| {
            group
                .iter()
                .fold(0i16, |acc, digit| acc * 10 + i16::from(digit - b'0'))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn sent(unscaled: &str, scale: i32) -> String {
        hex(&encode(&unscaled.parse::<BigInt>().unwrap(), scale).unwrap())
    }

    /// Expected bytes: PostgreSQL 16 `numeric_send`.
    #[test]
    fn matches_postgresql_numeric_send() {
        assert_eq!(sent("0", 0), "0000000000000000");
        assert_eq!(sent("15", 1), "000200000000000100011388");
        assert_eq!(sent("150", 2), "000200000000000200011388");
        assert_eq!(sent("-12345678", 3), "0003000140000003000109291a7c");
        assert_eq!(sent("10000", 0), "00010001000000000001");
        assert_eq!(sent("1", 4), "0001ffff000000040001");
        assert_eq!(sent("123", 8), "0001fffe00000008007b");
        assert_eq!(sent("-5", 1), "0001ffff400000011388");
        assert_eq!(sent("1", 20), "0001fffb000000140001");
        assert_eq!(sent("1", -20), "00010005000000000001");
        assert_eq!(
            sent("123456789012345678901234567890", 0),
            "0008000700000000000c0d801ed204d2162e23340d801ed2"
        );
    }

    #[test]
    fn special_values_match_postgresql() {
        assert_eq!(hex(&encode_special(f64::NAN).unwrap()), "00000000c0000000");
        assert_eq!(
            hex(&encode_special(f64::INFINITY).unwrap()),
            "00000000d0000020"
        );
        assert_eq!(
            hex(&encode_special(f64::NEG_INFINITY).unwrap()),
            "00000000f0000020"
        );
        assert!(encode_special(1.5).is_none());
    }
}
