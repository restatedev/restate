// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Fixed-width base62 text for identifiers.
//!
//! The module has two independent facilities.
//!
//! **Legacy ID helpers** ([`base62_encode_fixed_width_u64`], [`base62_encode_fixed_width_u128`],
//! [`base62_max_length_for_type`]) write the text of the existing resource IDs. They use the
//! *alternative* alphabet `0-9a-zA-Z` and encode the integer after a numeric `to_be()` swap, so
//! the text does not sort like the number. The swap depends on the host's byte order (a byte
//! reversal on little-endian hosts, a no-op on big-endian ones); every target we build for is
//! little-endian. Their output is part of the ID format: do not change it.
//!
//! **Ordered chunk codec** ([`ordered_base62_len`], [`encode_ordered_base62`],
//! [`decode_ordered_base62`]) turns a chunk of 1 to 16 bytes into fixed-width text that sorts like
//! the bytes. The chunk is read as a big-endian unsigned integer, written in the *standard*
//! alphabet `0-9A-Za-z`, and left-padded with `0`:
//!
//! ```text
//!  chunk (5 bytes)         value        text (7 characters)
//!  00 00 00 00 3d   ->     61       ->  "000000z"
//!  00 00 00 00 3e   ->     62       ->  "0000010"
//!  ff ff ff ff ff   ->     2^40 - 1 ->  "JMAIjoV"
//! ```
//!
//! For chunks of one size, raw-byte order equals ASCII string order. Big-endian bytes compare like
//! their values. Equal-width numerals also compare like their values, digit by digit from the most
//! significant one. And the alphabet is in ASCII order (`0` < `9` < `A` < `Z` < `a` < `z`), so
//! comparing characters compares digits. Without the padding, `"10"` (62) would sort before `"z"`
//! (61). Concatenated fixed-width chunks keep the property, so a key built from several chunks
//! sorts the same as bytes and as text. This is case-sensitive bytewise collation, not
//! locale-aware sorting.

use std::{mem::size_of, num::NonZeroU128};

use crate::errors::IdDecodeError;

const BITS_PER_BASE62_CHAR: usize = 6;
const BITS_PER_BYTE: usize = 8;

const BASE: u64 = 62;
const BASE_TO_2: u64 = BASE * BASE;
const BASE_TO_3: u64 = BASE_TO_2 * BASE;
const BASE_TO_4: u64 = BASE_TO_3 * BASE;
const BASE_TO_5: u64 = BASE_TO_4 * BASE;
const BASE_TO_6: u64 = BASE_TO_5 * BASE;
const BASE_TO_7: u64 = BASE_TO_6 * BASE;
const BASE_TO_8: u64 = BASE_TO_7 * BASE;
const BASE_TO_9: u64 = BASE_TO_8 * BASE;
const BASE_TO_10: u128 = (BASE_TO_9 * BASE) as u128;
const BASE_TO_11: u128 = BASE_TO_10 * BASE as u128;
const BASE_TO_12: u128 = BASE_TO_11 * BASE as u128;
const BASE_TO_13: u128 = BASE_TO_12 * BASE as u128;
const BASE_TO_14: u128 = BASE_TO_13 * BASE as u128;
const BASE_TO_15: u128 = BASE_TO_14 * BASE as u128;
const BASE_TO_16: u128 = BASE_TO_15 * BASE as u128;
const BASE_TO_17: u128 = BASE_TO_16 * BASE as u128;
const BASE_TO_18: u128 = BASE_TO_17 * BASE as u128;
const BASE_TO_19: u128 = BASE_TO_18 * BASE as u128;
const BASE_TO_20: u128 = BASE_TO_19 * BASE as u128;
const BASE_TO_21: u128 = BASE_TO_20 * BASE as u128;

fn digit_count(n: u128) -> usize {
    const THRESHOLDS: [u128; 23] = [
        0,
        BASE as u128 - 1,
        BASE_TO_2 as u128 - 1,
        BASE_TO_3 as u128 - 1,
        BASE_TO_4 as u128 - 1,
        BASE_TO_5 as u128 - 1,
        BASE_TO_6 as u128 - 1,
        BASE_TO_7 as u128 - 1,
        BASE_TO_8 as u128 - 1,
        BASE_TO_9 as u128 - 1,
        BASE_TO_10 - 1,
        BASE_TO_11 - 1,
        BASE_TO_12 - 1,
        BASE_TO_13 - 1,
        BASE_TO_14 - 1,
        BASE_TO_15 - 1,
        BASE_TO_16 - 1,
        BASE_TO_17 - 1,
        BASE_TO_18 - 1,
        BASE_TO_19 - 1,
        BASE_TO_20 - 1,
        BASE_TO_21 - 1,
        u128::MAX, // sentinel, u128 cannot be larger than this value
    ];

    let Some(n) = NonZeroU128::new(n) else {
        return 1;
    };
    // We want to find floor(log62(n)) + 1 = floor(log2(n) / log2(62)) + 1
    // First, approximate log2(n) with ilog2 = floor(log2(n)), underestimating by 0 <= err < 1
    let ilog2 = n.ilog2() as usize;

    // Next, we find floor(ilog2/log2(62)) + 1, which is exactly equal to floor(ilog2 * 43/256) + 1 for all ilog2 in [0, 127]
    // The result is an underestimate by up to 1, purely because ilog2 is an underestimate
    let estimate = ((ilog2 * 43) >> 8) + 1;

    // SAFETY: estimate is in [1,22] since ilog2 is in [0,127] and (127*43)>>8 + 1 = 22
    let threshold = unsafe { *THRESHOLDS.get_unchecked(estimate) };
    let bump = (n.get() > threshold) as usize;
    estimate + bump
}

/// Encodes a u64 into base62 string, this function offsets the string with
/// enough bytes (assuming the input buffer is zeroed with b'0') to ensure the string is of fixed length 11.
pub fn base62_encode_fixed_width_u64(i: u64, out: &mut [u8]) -> usize {
    const MAX_LENGTH: usize = base62_max_length_for_type::<u64>();

    let i = i.to_be();

    let digits = digit_count(i.into());
    let offset = MAX_LENGTH - digits;

    let digits2 = base62::encode_alternative_bytes(i, &mut out[offset..offset + digits])
        .expect("a u64 must fit into 11 digits");
    debug_assert_eq!(digits, digits2);

    MAX_LENGTH
}

/// Encodes a u128 into base62 string, this function offsets the string with
/// enough bytes (assuming the input buffer is zeroed) to ensure the string is of fixed length 22.
pub fn base62_encode_fixed_width_u128(i: u128, out: &mut [u8]) -> usize {
    const MAX_LENGTH: usize = base62_max_length_for_type::<u128>();

    let i = i.to_be();
    let digits = digit_count(i);
    let offset = MAX_LENGTH - digits;

    let digits2 = base62::encode_alternative_bytes(i, &mut out[offset..offset + digits])
        .expect("a u128 must fit into 22 digits");
    debug_assert_eq!(digits, digits2);

    MAX_LENGTH
}

/// Calculate the max number of chars needed to encode this type as base62
pub const fn base62_max_length_for_type<T>() -> usize {
    (size_of::<T>() * BITS_PER_BYTE).div_ceil(BITS_PER_BASE62_CHAR)
}

/// Number of characters [`encode_ordered_base62`] writes for a chunk of `bytes` bytes.
///
/// The width is exact: the smallest `w` with `62^w >= 256^bytes`, so every chunk fits and none
/// wastes a character. For example 5 → 7, 8 → 11, 12 → 17, 14 → 19 and 16 → 22.
/// [`base62_max_length_for_type`]'s `ceil(bits / 6)` is not such a bound: it gives 16 for 12 bytes.
///
/// # Panics
///
/// If `bytes` is not in `1..=16`. In a const context this is a compile error.
pub const fn ordered_base62_len(bytes: usize) -> usize {
    assert!(
        1 <= bytes && bytes <= 16,
        "ordered base62 supports chunks of 1..=16 bytes"
    );
    // The width is the digit count of the largest chunk, 256^bytes - 1, since
    // 62^w >= 256^bytes <=> 62^w > 256^bytes - 1. The shift avoids overflowing at 16 bytes.
    let mut rest = u128::MAX >> (128 - 8 * bytes);
    let mut width = 1;
    while rest >= BASE as u128 {
        rest /= BASE as u128;
        width += 1;
    }
    width
}

/// Writes `bytes` into `out` as fixed-width base62 text that sorts like the bytes.
///
/// The chunk is read as a big-endian unsigned integer, written in the standard alphabet
/// `0-9A-Za-z`, and left-padded with `0` to exactly [`ordered_base62_len`]`(N)` characters, so
/// every byte of `out` is overwritten. `N` must be in `1..=16`: other sizes do not compile.
/// Does not allocate.
///
/// # Panics
///
/// If `out.len() != ordered_base62_len(N)`.
///
/// # Example
///
/// ```
/// use restate_types::base62_util::{
///     decode_ordered_base62, encode_ordered_base62, ordered_base62_len,
/// };
///
/// let mut text = [0; ordered_base62_len(5)];
/// encode_ordered_base62(&[0, 0, 0, 0, 62], &mut text);
/// assert_eq!(&text, b"0000010");
/// assert_eq!(decode_ordered_base62::<5>(&text), Ok([0, 0, 0, 0, 62]));
/// ```
///
/// Unsupported chunk sizes are rejected at compile time:
///
/// ```compile_fail,E0080
/// # use restate_types::base62_util::encode_ordered_base62;
/// encode_ordered_base62(&[0; 17], &mut [0; 23]);
/// ```
pub fn encode_ordered_base62<const N: usize>(bytes: &[u8; N], out: &mut [u8]) {
    // A const block, so an unsupported `N` fails the build instead of panicking.
    let width = const { ordered_base62_len(N) };
    assert_eq!(out.len(), width, "output length for {N}-byte chunks");

    // Right-align the chunk: its big-endian value, with no host-endian swap.
    let mut be_bytes = [0; 16];
    be_bytes[16 - N..].copy_from_slice(bytes);
    let value = u128::from_be_bytes(be_bytes);

    // Pad all of `out`, then overwrite the tail with the digits: a fixed-length fill is cheaper
    // than one sized by the digit count.
    out.fill(b'0');
    let digits = &mut out[width - digit_count(value)..];
    let written =
        base62::encode_bytes(value, digits).expect("an N-byte chunk fits its ordered width");
    debug_assert_eq!(written, digits.len());
}

/// Reads text written by [`encode_ordered_base62`] back into its `N`-byte chunk.
///
/// Accepts exactly the encoder's outputs, so decoding then encoding returns the same text.
/// `N` must be in `1..=16`: other sizes do not compile. Does not allocate.
///
/// # Errors
///
/// - [`IdDecodeError::Length`] if `text` is not exactly [`ordered_base62_len`]`(N)` bytes long,
///   which rejects missing and extra padding.
/// - [`IdDecodeError::Codec`] if `text` contains a byte outside `0-9A-Za-z`.
/// - [`IdDecodeError::Format`] if the value is `256^N` or more, so it does not fit in `N` bytes.
///
/// Text with both of the last two faults may report either.
pub fn decode_ordered_base62<const N: usize>(text: &[u8]) -> Result<[u8; N], IdDecodeError> {
    let width = const { ordered_base62_len(N) };
    if text.len() != width {
        return Err(IdDecodeError::Length);
    }
    let value = base62::decode(text).map_err(|err| match err {
        base62::DecodeError::ArithmeticOverflow => IdDecodeError::Format,
        base62::DecodeError::InvalidBase62Byte(..) | base62::DecodeError::EmptyInput => {
            IdDecodeError::Codec
        }
    })?;
    if value > const { u128::MAX >> (128 - 8 * N) } {
        return Err(IdDecodeError::Format);
    }

    let mut bytes = [0; N];
    bytes.copy_from_slice(&value.to_be_bytes()[16 - N..]);
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use rand::rngs::SmallRng;
    use rand::{RngExt, SeedableRng};

    use super::*;

    /// Calls `$check::<N>()` for every supported chunk size `N`.
    macro_rules! for_each_chunk_size {
        ($check:ident) => {
            $check::<1>();
            $check::<2>();
            $check::<3>();
            $check::<4>();
            $check::<5>();
            $check::<6>();
            $check::<7>();
            $check::<8>();
            $check::<9>();
            $check::<10>();
            $check::<11>();
            $check::<12>();
            $check::<13>();
            $check::<14>();
            $check::<15>();
            $check::<16>();
        };
    }

    /// The largest `N`-byte value, `256^N - 1`.
    fn max_value<const N: usize>() -> u128 {
        u128::MAX >> (128 - 8 * N)
    }

    fn to_value<const N: usize>(chunk: &[u8; N]) -> u128 {
        chunk.iter().fold(0, |acc, &b| acc << 8 | u128::from(b))
    }

    fn to_chunk<const N: usize>(value: u128) -> [u8; N] {
        value.to_be_bytes()[16 - N..].try_into().unwrap()
    }

    /// Oracle: plain digit-by-digit conversion that shares no code with the `base62` crate.
    fn reference_text(mut value: u128, width: usize) -> Vec<u8> {
        const STANDARD_ALPHABET: &[u8; 62] =
            b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
        let mut text = vec![b'0'; width];
        for digit in text.iter_mut().rev() {
            *digit = STANDARD_ALPHABET[(value % 62) as usize];
            value /= 62;
        }
        assert_eq!(value, 0, "value needs more than {width} digits");
        text
    }

    fn encode<const N: usize>(chunk: &[u8; N]) -> Vec<u8> {
        // Start from non-digits, so that unwritten padding shows up.
        let mut text = vec![b'#'; ordered_base62_len(N)];
        encode_ordered_base62(chunk, &mut text);
        text
    }

    /// Boundary values, then seeded random chunks of varying magnitude with shared prefixes.
    fn corpus<const N: usize>() -> Vec<[u8; N]> {
        let max = max_value::<N>();
        let mut values = vec![0, max - 1, max];
        // Around 62^k (`z`/`10`), 10·62^k (`9`/`A`) and 36·62^k (`Z`/`a`), at every digit.
        let mut power = Some(1u128);
        while let Some(p) = power.filter(|p| *p <= max) {
            for step in [1, 10, 36] {
                if let Some(v) = p.checked_mul(step) {
                    values.extend([v - 1, v, v.saturating_add(1)]);
                }
            }
            power = p.checked_mul(62);
        }
        values.retain(|v| *v <= max);
        let mut chunks: Vec<[u8; N]> = values.into_iter().map(to_chunk).collect();

        let mut rng = SmallRng::seed_from_u64(N as u64);
        for _ in 0..64 {
            let mut base = [0; N];
            let leading_zeros = rng.random_range(0..N);
            rng.fill(&mut base[leading_zeros..]);
            chunks.push(base);
            for _ in 0..4 {
                let mut sibling = base;
                let shared_prefix = rng.random_range(0..N);
                rng.fill(&mut sibling[shared_prefix..]);
                chunks.push(sibling);
            }
        }
        chunks
    }

    /// Every chunk size round-trips, matches the oracle, and sorts the same as text and as bytes.
    #[test]
    fn ordered_round_trip_and_order() {
        fn check<const N: usize>() {
            let width = ordered_base62_len(N);
            // Exact width: the largest chunk fits (checked by the oracle) and needs every digit.
            assert!(62u128.pow(width as u32 - 1) <= max_value::<N>(), "N={N}");

            let mut chunks = corpus::<N>();
            let mut texts = Vec::with_capacity(chunks.len());
            for chunk in &chunks {
                let text = encode(chunk);
                assert_eq!(
                    text,
                    reference_text(to_value(chunk), width),
                    "N={N} {chunk:x?}"
                );
                assert_eq!(decode_ordered_base62(&text), Ok(*chunk), "N={N}");
                texts.push(text);
            }

            // Sorted independently, the texts must come out in the bytes' order.
            chunks.sort_unstable();
            chunks.dedup();
            texts.sort_unstable();
            texts.dedup();
            let encoded_in_byte_order: Vec<_> = chunks.iter().map(encode).collect();
            assert_eq!(texts, encoded_in_byte_order, "N={N}");
        }

        assert_eq!(
            (1..=16).map(ordered_base62_len).collect::<Vec<_>>(),
            [2, 3, 5, 6, 7, 9, 10, 11, 13, 14, 15, 17, 18, 19, 21, 22]
        );
        for_each_chunk_size!(check);
    }

    /// Decoding accepts only the encoder's exact outputs.
    #[test]
    fn ordered_decode_rejects_non_canonical_text() {
        fn check<const N: usize>() {
            use IdDecodeError::{Codec, Format, Length};

            let width = ordered_base62_len(N);
            let decode = decode_ordered_base62::<N>;
            let zero = vec![b'0'; width];
            let valid = encode(&[0xa5; N]);
            assert_eq!(decode(&zero), Ok([0; N]));

            // Wrong length: missing or extra padding, truncated, empty.
            let mut extra_padding = vec![b'0'];
            extra_padding.extend(&valid);
            assert_eq!(decode(&zero[1..]), Err(Length), "N={N}");
            assert_eq!(decode(&extra_padding), Err(Length), "N={N}");
            assert_eq!(decode(&valid[..width - 1]), Err(Length), "N={N}");
            assert_eq!(decode(b""), Err(Length), "N={N}");

            // A byte outside `0-9A-Za-z`, including the ASCII neighbours of each range.
            for bad in *b"/:@[`{-_ \x80\xff" {
                for pos in [0, width - 1] {
                    let mut text = valid.clone();
                    text[pos] = bad;
                    assert_eq!(decode(&text), Err(Codec), "N={N} {bad:#x} at {pos}");
                }
            }

            // Too large for N bytes: one past the largest chunk, and the largest `width` digits.
            let one_past_max = match N {
                // 2^128, computed outside Rust since it does not fit in a u128.
                16 => b"7n42DGM5Tflk9n8mt7Fhc8".to_vec(),
                _ => reference_text(max_value::<N>() + 1, width),
            };
            assert_eq!(decode(&one_past_max), Err(Format), "N={N}");
            assert_eq!(decode(&vec![b'z'; width]), Err(Format), "N={N}");
            let max = reference_text(max_value::<N>(), width);
            assert_eq!(decode(&max), Ok([0xff; N]), "N={N}");
        }
        for_each_chunk_size!(check);
    }

    /// Pins the ordered codec's text, and proves the legacy helpers' output is unchanged.
    #[test]
    fn golden_vectors() {
        fn counting<const N: usize>() -> [u8; N] {
            std::array::from_fn(|i| i as u8 + 1)
        }

        // Ordered codec. Expected text computed independently of this crate.
        assert_eq!(encode(&[0, 0, 0, 0, 61]), b"000000z");
        assert_eq!(encode(&[0, 0, 0, 0, 62]), b"0000010");
        assert_eq!(encode(&[0xff; 5]), b"JMAIjoV");
        assert_eq!(encode(&counting::<8>()), b"05McJmDgrvc");
        assert_eq!(encode(&counting::<14>()), b"06unQzRgcCeMrLX9IxK");
        assert_eq!(encode(&counting::<16>()), b"01tuWckR0Qgud2DqqiTysq");
        assert_eq!(encode(&[0xff; 16]), b"7n42DGM5Tflk9n8mt7Fhc7");

        // Legacy helpers: the alternative alphabet over the `to_be()`-swapped integer, written
        // into a buffer pre-filled with `0`. `to_be()` swaps bytes only on little-endian hosts, so
        // the legacy text depends on the host's byte order. These vectors pin the little-endian
        // text that every target we build for produces; a big-endian host would fail them.
        let legacy_u64: [(u64, &[u8; 11]); 5] = [
            (0, b"00000000000"),
            (1, b"05k1wlNFHb2"),
            (62, b"5k1wlNFHb20"),
            (0x0102_0304_0506_0708, b"0GJfy0GGPIZ"),
            (u64::MAX, b"lYGhA16ahyf"),
        ];
        for (value, expected) in legacy_u64 {
            let mut buf = [b'0'; 11];
            assert_eq!(base62_encode_fixed_width_u64(value, &mut buf), 11);
            assert_eq!(&buf, expected, "{value:#x}");
        }
        let legacy_u128: [(u128, &[u8; 22]); 5] = [
            (0, b"0000000000000000000000"),
            (1, b"01SZwviYzes2mjOamuMJWw"),
            (62, b"1SZwviYzes2mjOamuMJWw0"),
            (
                0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10,
                b"0uiKXbWmXpGW2WV00yx41r",
            ),
            (u128::MAX, b"7N42dgm5tFLK9N8MT7fHC7"),
        ];
        for (value, expected) in legacy_u128 {
            let mut buf = [b'0'; 22];
            assert_eq!(base62_encode_fixed_width_u128(value, &mut buf), 22);
            assert_eq!(&buf, expected, "{value:#x}");
        }
        assert_eq!(base62_max_length_for_type::<u8>(), 2);
        assert_eq!(base62_max_length_for_type::<u32>(), 6);
        assert_eq!(base62_max_length_for_type::<u64>(), 11);
        assert_eq!(base62_max_length_for_type::<u128>(), 22);
    }
}
