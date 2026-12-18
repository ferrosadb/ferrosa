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

//! CRC32C over pieces: the checksum of a concatenation from the checksums of
//! its parts, without reading the parts again (decision D7).
//!
//! `crc32c(a ++ b) = combine(crc32c(a), crc32c(b), len(b))`, where
//! `combine(c1, c2, n) = c1 · x^(8n) mod P  ⊕  c2` over GF(2). The multiply is
//! a carry-less multiply followed by a table reduction; `x^(8n)` comes from four
//! precomputed tables of `x^(8 · b · 256^k)`, built at compile time from the
//! powers `x^(2^k)`. So one combine costs at most three multiplies for any
//! `n < 2^32`, and none for the table lookup when `n < 256`. It never uses the
//! 32×32 matrix-squaring construction, which costs about a microsecond a call.
//!
//! The CRC registers are in the reflected bit order CRC32C is defined in. The
//! arithmetic here runs in the normal order (bit `i` is the coefficient of
//! `x^i`); `reverse_bits` converts, and is one instruction on aarch64.

/// CRC32C generator in normal bit order, without the `x^32` term.
const POLY: u32 = 0x1EDC_6F41;

/// Product of two polynomials of degree below 32, bit by bit. Compile-time only.
const fn clmul_slow(a: u32, b: u32) -> u64 {
    let mut product = 0u64;
    let mut i = 0;
    while i < 32 {
        if (a >> i) & 1 == 1 {
            product ^= (b as u64) << i;
        }
        i += 1;
    }
    product
}

/// `p mod P` for `p` of degree below 64, bit by bit. Compile-time only.
const fn reduce_slow(p: u64) -> u32 {
    let generator = (POLY as u64) | (1 << 32);
    let mut r = p;
    let mut bit = 63;
    while bit >= 32 {
        if (r >> bit) & 1 == 1 {
            r ^= generator << (bit - 32);
        }
        bit -= 1;
    }
    r as u32
}

const fn mulmod_slow(a: u32, b: u32) -> u32 {
    reduce_slow(clmul_slow(a, b))
}

/// `REDUCE[k][b] = b · x^(32 + 8k) mod P`: folds byte `k` of a product's high
/// word back below `x^32`.
const REDUCE: [[u32; 256]; 4] = {
    let mut table = [[0u32; 256]; 4];
    let mut k = 0;
    while k < 4 {
        let mut b = 0;
        while b < 256 {
            table[k][b] = reduce_slow((b as u64) << (32 + 8 * k));
            b += 1;
        }
        k += 1;
    }
    table
};

/// `X2K[k] = x^(2^k) mod P`, by repeated squaring from `x`.
const X2K: [u32; 40] = {
    let mut table = [0u32; 40];
    table[0] = 2; // x
    let mut k = 1;
    while k < 40 {
        table[k] = mulmod_slow(table[k - 1], table[k - 1]);
        k += 1;
    }
    table
};

/// `POW8[k][b] = x^(8 · b · 256^k) mod P`, so `x^(8n)` is the product of one
/// entry per byte of `n`. Row `k` steps by `x^(8 · 256^k) = X2K[3 + 8k]`.
const POW8: [[u32; 256]; 4] = {
    let mut table = [[0u32; 256]; 4];
    let mut k = 0;
    while k < 4 {
        let step = X2K[3 + 8 * k];
        table[k][0] = 1;
        let mut b = 1;
        while b < 256 {
            table[k][b] = mulmod_slow(table[k][b - 1], step);
            b += 1;
        }
        k += 1;
    }
    table
};

/// Reduces a product of degree below 63 modulo `P` with four table lookups.
#[inline]
fn reduce(p: u64) -> u32 {
    let hi = (p >> 32) as u32;
    (p as u32)
        ^ REDUCE[0][(hi & 0xFF) as usize]
        ^ REDUCE[1][((hi >> 8) & 0xFF) as usize]
        ^ REDUCE[2][((hi >> 16) & 0xFF) as usize]
        ^ REDUCE[3][(hi >> 24) as usize]
}

/// CRC32C generator in the reflected order the register uses.
const POLY_REFLECTED: u32 = POLY.reverse_bits();

/// `BYTE_TABLE[b]`: the reflected register after shifting byte `b` through it,
/// for the few bytes too short to be worth a hardware call.
const BYTE_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut b = 0;
    while b < 256 {
        let mut r = b as u32;
        let mut bit = 0;
        while bit < 8 {
            r = if r & 1 == 1 {
                (r >> 1) ^ POLY_REFLECTED
            } else {
                r >> 1
            };
            bit += 1;
        }
        table[b] = r;
        b += 1;
    }
    table
};

/// `crc32c_append(crc, bytes)` by table, for a few bytes (a length varint,
/// a check byte): no call into the hardware path and its alignment split.
#[inline]
fn crc32c_small(crc: u32, bytes: &[u8]) -> u32 {
    let mut r = !crc;
    for &b in bytes {
        r = BYTE_TABLE[((r ^ u32::from(b)) & 0xFF) as usize] ^ (r >> 8);
    }
    !r
}

/// Multiplication by one fixed polynomial, with its nibble products ready.
#[derive(Clone, Copy)]
pub(crate) struct Multiplier {
    nibbles: [u64; 16],
}

impl Multiplier {
    /// Prepares to multiply by `m` (normal bit order).
    pub(crate) fn new(m: u32) -> Self {
        let mut nibbles = [0u64; 16];
        let mut i = 1;
        while i < 16 {
            nibbles[i] = (nibbles[i >> 1] << 1) ^ if i & 1 == 1 { u64::from(m) } else { 0 };
            i += 1;
        }
        Self { nibbles }
    }

    /// `a · m mod P` (normal bit order): eight lookups, then the reduction.
    #[inline]
    pub(crate) fn apply(&self, a: u32) -> u32 {
        let mut product = 0u64;
        let mut shift = 0;
        while shift < 32 {
            product ^= self.nibbles[((a >> shift) & 0xF) as usize] << shift;
            shift += 4;
        }
        reduce(product)
    }
}

/// `x^(8n) mod P` in normal bit order: one lookup per non-zero byte of `n`.
#[inline]
pub(crate) fn x_pow_8n(n: u32) -> u32 {
    let mut r = POW8[0][(n & 0xFF) as usize];
    let mut k = 1;
    while k < 4 {
        let b = ((n >> (8 * k)) & 0xFF) as usize;
        if b != 0 {
            r = Multiplier::new(POW8[k][b]).apply(r);
        }
        k += 1;
    }
    r
}

/// The CRC32C of `a ++ b` from `crc32c(a)`, `crc32c(b)` and `len(b)`.
pub fn crc32c_combine(crc_a: u32, crc_b: u32, len_b: u32) -> u32 {
    Multiplier::new(x_pow_8n(len_b))
        .apply(crc_a.reverse_bits())
        .reverse_bits()
        ^ crc_b
}

/// Entries remembered per section build: lengths repeat (a workload writes
/// rows of one shape), so the multiplier for a length is built once.
const CACHE_SLOTS: usize = 32;

/// Accumulates the CRC32C of a sequence of pieces from their checksums.
///
/// Holds the running checksum in normal bit order, so each piece costs one
/// multiply, one XOR and one bit reversal of the piece's checksum.
pub(crate) struct CrcAccumulator {
    acc: u32,
    cache: [(u32, Multiplier); CACHE_SLOTS],
}

impl CrcAccumulator {
    /// Starts from the checksum of the bytes already covered.
    pub(crate) fn new(crc_so_far: u32) -> Self {
        // Length 0 is never pushed (every piece has bytes), so it marks an
        // empty cache slot; `x^0 = 1` keeps the slot's multiplier valid anyway.
        Self {
            acc: crc_so_far.reverse_bits(),
            cache: [(0, Multiplier::new(1)); CACHE_SLOTS],
        }
    }

    /// Appends a piece of `len` bytes whose CRC32C is `crc`.
    #[inline]
    pub(crate) fn push(&mut self, crc: u32, len: u32) {
        let slot = &mut self.cache[len as usize % CACHE_SLOTS];
        if slot.0 != len {
            *slot = (len, Multiplier::new(x_pow_8n(len)));
        }
        self.acc = slot.1.apply(self.acc) ^ crc.reverse_bits();
    }

    /// Appends bytes the caller holds, without the combine.
    pub(crate) fn push_bytes(&mut self, bytes: &[u8]) {
        self.acc = crc32c::crc32c_append(self.acc.reverse_bits(), bytes).reverse_bits();
    }

    /// The CRC32C of everything pushed.
    pub(crate) fn finish(&self) -> u32 {
        self.acc.reverse_bits()
    }
}

/// The CRC32C and check byte of one entry, from one pass over its body.
///
/// `len_bytes` is the entry's length varint, `check` sits between it and the
/// body. Returns `(check, crc32c(len_bytes ++ [check] ++ body))`. One hardware
/// call reads the body, chained from the length's checksum, which gives
/// `crc(l ++ b)` and so the check byte; the check byte's insertion is one
/// multiply by `x^(8 · len(body))`, by linearity:
/// `crc(l ++ c ++ b) = crc(l ++ b) ⊕ (crc(l) ⊕ crc(l ++ c)) · x^(8|b|)`.
/// The length varint and check byte go through a byte table: a hardware call
/// for one or two bytes cost more than the table (t_30f20075, `entry_crc`
/// bench: 22.6 ns to 17.2 ns at a 174-byte body, against 13.5 ns for the bare
/// hardware pass).
pub(crate) fn entry_check_and_crc(len_bytes: &[u8], body: &[u8]) -> (u8, u32) {
    let body_len = u32::try_from(body.len()).expect("entry body length is bounded by u32");
    let mul = Multiplier::new(x_pow_8n(body_len));
    let crc_len = crc32c_small(0, len_bytes);
    let crc_len_body = crc32c::crc32c_append(crc_len, body);
    let check = (crc_len_body & 0xFF) as u8;
    let crc_len_check = crc32c_small(crc_len, &[check]);
    let delta = mul
        .apply((crc_len ^ crc_len_check).reverse_bits())
        .reverse_bits();
    (check, crc_len_body ^ delta)
}

/// The candidate ways to checksum an entry, side by side for
/// `benches/commitlog_append.rs` (t_30f20075). Every one returns exactly
/// the engine's `entry_check_and_crc` `(check, crc)`; a proptest pins that.
#[doc(hidden)]
pub mod entry_crc_variants {
    use super::{x_pow_8n, Multiplier};

    /// The engine's path, `entry_check_and_crc`:
    /// table for the head bytes, one chained hardware pass, one multiply.
    pub fn current(len_bytes: &[u8], body: &[u8]) -> (u8, u32) {
        super::entry_check_and_crc(len_bytes, body)
    }

    /// The path before t_30f20075: `crc(body)` and `crc(len)` by separate
    /// hardware calls, then two multiplies by a multiplier built per call.
    pub fn combine(len_bytes: &[u8], body: &[u8]) -> (u8, u32) {
        let mul = Multiplier::new(x_pow_8n(body_len(body)));
        let crc_body = crc32c::crc32c(body);
        let crc_len = crc32c::crc32c(len_bytes);
        let crc_len_body = mul.apply(crc_len.reverse_bits()).reverse_bits() ^ crc_body;
        let check = (crc_len_body & 0xFF) as u8;
        let crc_len_check = crc32c::crc32c_append(crc_len, &[check]);
        let delta = mul
            .apply((crc_len ^ crc_len_check).reverse_bits())
            .reverse_bits();
        (check, crc_len_body ^ delta)
    }

    /// Two hardware passes over the body, no multiply.
    pub fn two_pass(len_bytes: &[u8], body: &[u8]) -> (u8, u32) {
        let crc_len = crc32c::crc32c(len_bytes);
        let check = (crc32c::crc32c_append(crc_len, body) & 0xFF) as u8;
        let head = crc32c::crc32c_append(crc_len, &[check]);
        (check, crc32c::crc32c_append(head, body))
    }

    /// Option (b): `crc(len ++ body)` by hardware chaining, so only the
    /// check byte's insertion needs a multiply (one, by a multiplier built
    /// for this length).
    pub fn chain(len_bytes: &[u8], body: &[u8]) -> (u8, u32) {
        chain_with(len_bytes, body, &Multiplier::new(x_pow_8n(body_len(body))))
    }

    /// Options (a) and (b): as [`chain`], with the multiplier for the length
    /// cached per thread (32 slots by length, as `CrcAccumulator` does).
    pub fn chain_cached(len_bytes: &[u8], body: &[u8]) -> (u8, u32) {
        let n = body_len(body);
        MULTIPLIERS.with_borrow_mut(|cache| {
            let slot = &mut cache[n as usize % super::CACHE_SLOTS];
            if slot.0 != n {
                *slot = (n, Multiplier::new(x_pow_8n(n)));
            }
            chain_with(len_bytes, body, &slot.1)
        })
    }

    /// As [`chain`], multiplying by `x^(8n)` without building the nibble
    /// table: one bit per step, branch-free.
    pub fn chain_bitwise(len_bytes: &[u8], body: &[u8]) -> (u8, u32) {
        let crc_len = crc32c::crc32c(len_bytes);
        let crc_len_body = crc32c::crc32c_append(crc_len, body);
        let check = (crc_len_body & 0xFF) as u8;
        let crc_len_check = crc32c::crc32c_append(crc_len, &[check]);
        let m = x_pow_8n(body_len(body));
        let a = (crc_len ^ crc_len_check).reverse_bits();
        let mut product = 0u64;
        for i in 0..32 {
            product ^= (u64::from(m) << i) & 0u64.wrapping_sub(u64::from((a >> i) & 1));
        }
        (check, crc_len_body ^ super::reduce(product).reverse_bits())
    }

    /// The engine's path with the multiplier cached per thread as in
    /// [`chain_cached`].
    pub fn table_cached(len_bytes: &[u8], body: &[u8]) -> (u8, u32) {
        let n = body_len(body);
        MULTIPLIERS.with_borrow_mut(|cache| {
            let slot = &mut cache[n as usize % super::CACHE_SLOTS];
            if slot.0 != n {
                *slot = (n, Multiplier::new(x_pow_8n(n)));
            }
            let crc_len = super::crc32c_small(0, len_bytes);
            let crc_len_body = crc32c::crc32c_append(crc_len, body);
            let check = (crc_len_body & 0xFF) as u8;
            let crc_len_check = super::crc32c_small(crc_len, &[check]);
            let delta = slot
                .1
                .apply((crc_len ^ crc_len_check).reverse_bits())
                .reverse_bits();
            (check, crc_len_body ^ delta)
        })
    }

    thread_local! {
        static MULTIPLIERS: std::cell::RefCell<[(u32, Multiplier); super::CACHE_SLOTS]> =
            std::cell::RefCell::new([(0, Multiplier::new(1)); super::CACHE_SLOTS]);
    }

    fn body_len(body: &[u8]) -> u32 {
        u32::try_from(body.len()).expect("entry body length is bounded by u32")
    }

    fn chain_with(len_bytes: &[u8], body: &[u8], mul: &Multiplier) -> (u8, u32) {
        let crc_len = crc32c::crc32c(len_bytes);
        let crc_len_body = crc32c::crc32c_append(crc_len, body);
        let check = (crc_len_body & 0xFF) as u8;
        let crc_len_check = crc32c::crc32c_append(crc_len, &[check]);
        let delta = mul
            .apply((crc_len ^ crc_len_check).reverse_bits())
            .reverse_bits();
        (check, crc_len_body ^ delta)
    }
}

#[cfg(test)]
mod tests {
    // test code: proptest's `TestCaseError` never runs on a request path, so
    // the register-return limit (forge task t_6e068600) does not apply.
    #![allow(clippy::result_large_err)]
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn x2k_starts_at_x_and_squares() {
        assert_eq!(X2K[0], 2);
        assert_eq!(X2K[1], 4);
        assert_eq!(X2K[4], 1 << 16);
        assert_eq!(
            X2K[5],
            reduce_slow(1 << 32),
            "x^32 reduces to the generator"
        );
        assert_eq!(X2K[5], POLY);
    }

    #[test]
    fn the_fast_multiply_agrees_with_the_bitwise_one() {
        let samples = [0u32, 1, 2, 0xFFFF_FFFF, POLY, 0x8000_0001, 0xDEAD_BEEF];
        for &a in &samples {
            for &b in &samples {
                assert_eq!(
                    Multiplier::new(b).apply(a),
                    mulmod_slow(a, b),
                    "{a:#x}·{b:#x}"
                );
            }
        }
    }

    #[test]
    fn combine_of_known_vectors() {
        let a = b"123456789";
        assert_eq!(crc32c::crc32c(a), 0xE306_9283, "the CRC32C check value");
        let (l, r) = a.split_at(4);
        assert_eq!(
            crc32c_combine(crc32c::crc32c(l), crc32c::crc32c(r), r.len() as u32),
            0xE306_9283
        );
        assert_eq!(
            crc32c_combine(crc32c::crc32c(a), crc32c::crc32c(&[]), 0),
            0xE306_9283
        );
    }

    proptest! {
        #[test]
        fn combine_is_the_crc_of_the_concatenation(
            a in proptest::collection::vec(any::<u8>(), 0..600),
            b in proptest::collection::vec(any::<u8>(), 0..2000),
        ) {
            let mut joined = a.clone();
            joined.extend_from_slice(&b);
            prop_assert_eq!(
                crc32c_combine(crc32c::crc32c(&a), crc32c::crc32c(&b), b.len() as u32),
                crc32c::crc32c(&joined)
            );
        }

        #[test]
        fn x_pow_8n_matches_repeated_multiplication_by_x8(n in 0u32..5000) {
            let x8 = X2K[3];
            let mut expected = 1u32;
            for _ in 0..n {
                expected = mulmod_slow(expected, x8);
            }
            prop_assert_eq!(x_pow_8n(n), expected);
        }

        #[test]
        fn x_pow_8n_is_multiplicative_over_the_whole_range(m in any::<u32>(), n in any::<u32>()) {
            prop_assume!(m.checked_add(n).is_some());
            prop_assert_eq!(
                x_pow_8n(m + n),
                mulmod_slow(x_pow_8n(m), x_pow_8n(n))
            );
        }

        #[test]
        fn the_accumulator_is_the_crc_of_every_piece_in_order(
            prefix in proptest::collection::vec(any::<u8>(), 0..40),
            pieces in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 1..300), 0..40),
            suffix in proptest::collection::vec(any::<u8>(), 0..40),
        ) {
            let mut acc = CrcAccumulator::new(crc32c::crc32c(&prefix));
            let mut joined = prefix.clone();
            for piece in &pieces {
                acc.push(crc32c::crc32c(piece), piece.len() as u32);
                joined.extend_from_slice(piece);
            }
            acc.push_bytes(&suffix);
            joined.extend_from_slice(&suffix);
            prop_assert_eq!(acc.finish(), crc32c::crc32c(&joined));
        }

        #[test]
        fn the_entry_crc_is_the_crc_of_its_bytes_and_the_check_is_over_length_and_body(
            len_bytes in proptest::collection::vec(any::<u8>(), 1..4),
            body in proptest::collection::vec(any::<u8>(), 0..700),
        ) {
            let (check, crc) = entry_check_and_crc(&len_bytes, &body);
            let mut len_body = len_bytes.clone();
            len_body.extend_from_slice(&body);
            prop_assert_eq!(check, (crc32c::crc32c(&len_body) & 0xFF) as u8);
            let mut whole = len_bytes.clone();
            whole.push(check);
            whole.extend_from_slice(&body);
            prop_assert_eq!(crc, crc32c::crc32c(&whole));
            use entry_crc_variants as v;
            let variants = [
                v::combine, v::two_pass, v::chain, v::chain_cached, v::chain_bitwise,
                v::table_cached,
            ];
            for variant in variants {
                prop_assert_eq!(variant(&len_bytes, &body), (check, crc));
            }
        }
    }
}
