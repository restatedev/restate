// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Write;
use std::hint::black_box;

use criterion::measurement::WallTime;
use criterion::{BenchmarkGroup, BenchmarkId, Criterion, criterion_group, criterion_main};
use rand::rngs::SmallRng;
use rand::{RngExt, SeedableRng};

use restate_types::base62_util::{
    base62_encode_fixed_width_u64, base62_encode_fixed_width_u128, decode_ordered_base62,
    encode_ordered_base62, ordered_base62_len,
};
use restate_types::errors::IdDecodeError;
use restate_types::identifiers::AwakeableIdentifier;
use restate_types::identifiers::InvocationId;
use restate_types::identifiers::ResourceId;

pub fn id_encoding(c: &mut Criterion) {
    c.bench_function("invocation-id-display", |b| {
        let mut buf = String::with_capacity(InvocationId::str_encoded_len());
        b.iter_batched(
            InvocationId::mock_random,
            |id| {
                buf.clear();
                write!(&mut buf, "{id}")
            },
            criterion::BatchSize::SmallInput,
        );
    })
    .bench_function("invocation-id-to_string", |b| {
        b.iter_batched(
            InvocationId::mock_random,
            |id| id.to_string(),
            criterion::BatchSize::SmallInput,
        );
    })
    .bench_function("awakeable-id-to_string", |b| {
        b.iter_batched(
            || {
                let invocation_id = InvocationId::mock_random();
                let entry_index = rand::random();

                AwakeableIdentifier::new(invocation_id, entry_index)
            },
            |id| id.to_string(),
            criterion::BatchSize::SmallInput,
        );
    });
}

/// Inputs per corpus. A power of two, so `% CORPUS_LEN` on the cursor compiles to a mask.
const CORPUS_LEN: usize = 1024;

/// A deterministic corpus of `N`-byte chunks, built outside the timed loops.
///
/// Boundary values first (zero, the maximum, around 62^k, 10·62^k and 36·62^k), then seeded random
/// chunks. One in four random chunks has leading zero bytes, so digit counts vary.
struct Corpus<const N: usize> {
    chunks: Vec<[u8; N]>,
    /// The chunks as big-endian integers, for the upstream and legacy encoders.
    values: Vec<u128>,
    /// The chunks' ordered text, `ordered_base62_len(N)` bytes each, back to back.
    texts: Vec<u8>,
}

impl<const N: usize> Corpus<N> {
    const WIDTH: usize = ordered_base62_len(N);

    fn new() -> Self {
        let max = u128::MAX >> (128 - 8 * N);
        let mut values = vec![0, max];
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

        let mut rng = SmallRng::seed_from_u64(0x62 + N as u64);
        while values.len() < CORPUS_LEN {
            let mut chunk = [0; 16];
            let leading_zeros = match rng.random_range(0..4) {
                0 => rng.random_range(1..=N),
                _ => 0,
            };
            rng.fill(&mut chunk[16 - N + leading_zeros..]);
            values.push(u128::from_be_bytes(chunk));
        }

        let chunks: Vec<[u8; N]> = values
            .iter()
            .map(|v| v.to_be_bytes()[16 - N..].try_into().unwrap())
            .collect();
        let mut texts = vec![0; Self::WIDTH * CORPUS_LEN];
        for (i, chunk) in chunks.iter().enumerate() {
            encode_ordered_base62(chunk, &mut texts[i * Self::WIDTH..][..Self::WIDTH]);
        }
        Self {
            chunks,
            values,
            texts,
        }
    }

    fn text(&self, i: usize) -> &[u8] {
        &self.texts[i * Self::WIDTH..][..Self::WIDTH]
    }

    fn ordered_encode(&self, group: &mut BenchmarkGroup<'_, WallTime>) {
        group.bench_function(BenchmarkId::from_parameter(N), |b| {
            let mut buf = [0; 22];
            let out = &mut buf[..Self::WIDTH];
            let mut i = 0;
            b.iter(|| {
                encode_ordered_base62(black_box(&self.chunks[i]), out);
                black_box(&*out);
                i = (i + 1) % CORPUS_LEN;
            })
        });
    }

    fn ordered_decode(&self, group: &mut BenchmarkGroup<'_, WallTime>) {
        group.bench_function(BenchmarkId::from_parameter(N), |b| {
            let mut i = 0;
            b.iter(|| {
                let text = black_box(self.text(i));
                i = (i + 1) % CORPUS_LEN;
                decode_ordered_base62::<N>(text)
            })
        });
    }

    /// Decoding malformed text: a missing character, a byte outside the alphabet, and a value
    /// too large for `N` bytes. The inputs are corrupted copies of the corpus.
    fn ordered_decode_reject(&self, group: &mut BenchmarkGroup<'_, WallTime>) {
        use IdDecodeError::{Codec, Format, Length};

        let width = Self::WIDTH;
        let corrupt = |at: usize, byte: u8| {
            let mut texts = self.texts.clone();
            for text in texts.chunks_exact_mut(width) {
                text[at] = byte;
            }
            texts
        };
        let cases = [
            ("length", self.texts.clone(), width - 1, Length),
            ("invalid-char", corrupt(width - 1, b'-'), width, Codec),
            ("overflow", corrupt(0, b'z'), width, Format),
        ];
        for (name, texts, len, error) in cases {
            let text = |i: usize| &texts[i * width..][..len];
            for i in 0..CORPUS_LEN {
                assert_eq!(decode_ordered_base62::<N>(text(i)), Err(error.clone()));
            }
            group.bench_function(BenchmarkId::new(name, N), |b| {
                let mut i = 0;
                b.iter(|| {
                    let text = black_box(text(i));
                    i = (i + 1) % CORPUS_LEN;
                    decode_ordered_base62::<N>(text)
                })
            });
        }
    }

    fn upstream_encode(&self, group: &mut BenchmarkGroup<'_, WallTime>) {
        group.bench_function(BenchmarkId::from_parameter(N), |b| {
            let mut buf = [0; 22];
            let mut i = 0;
            b.iter(|| {
                let written = base62::encode_bytes(black_box(self.values[i]), &mut buf);
                black_box(&buf);
                i = (i + 1) % CORPUS_LEN;
                written
            })
        });
    }

    fn upstream_decode(&self, group: &mut BenchmarkGroup<'_, WallTime>) {
        group.bench_function(BenchmarkId::from_parameter(N), |b| {
            let mut i = 0;
            b.iter(|| {
                let text = black_box(self.text(i));
                i = (i + 1) % CORPUS_LEN;
                base62::decode(text)
            })
        });
    }
}

/// Runs `benches` in one Criterion group named `name`.
fn bench_group(
    c: &mut Criterion,
    name: &str,
    benches: impl FnOnce(&mut BenchmarkGroup<'_, WallTime>),
) {
    let mut group = c.benchmark_group(name);
    benches(&mut group);
    group.finish();
}

/// Fixed-width base62 codecs on the same values: the ordered codec (standard alphabet, padded,
/// range-checked) on valid and malformed text, upstream `base62` alone (no padding, length or
/// range checks), and the legacy ID helpers (alternative alphabet over the `to_be()`-swapped
/// integer).
pub fn base62_codecs(c: &mut Criterion) {
    let (c5, c8, c14, c16) = (
        Corpus::<5>::new(),
        Corpus::<8>::new(),
        Corpus::<14>::new(),
        Corpus::<16>::new(),
    );

    bench_group(c, "base62-ordered-encode", |g| {
        c5.ordered_encode(g);
        c8.ordered_encode(g);
        c14.ordered_encode(g);
        c16.ordered_encode(g);
    });
    bench_group(c, "base62-ordered-decode", |g| {
        c5.ordered_decode(g);
        c8.ordered_decode(g);
        c14.ordered_decode(g);
        c16.ordered_decode(g);
    });
    bench_group(c, "base62-ordered-decode-reject", |g| {
        c5.ordered_decode_reject(g);
        c8.ordered_decode_reject(g);
        c14.ordered_decode_reject(g);
        c16.ordered_decode_reject(g);
    });
    bench_group(c, "base62-upstream-encode-excl-pad-range", |g| {
        c5.upstream_encode(g);
        c8.upstream_encode(g);
        c14.upstream_encode(g);
        c16.upstream_encode(g);
    });
    bench_group(c, "base62-upstream-decode-excl-pad-range", |g| {
        c5.upstream_decode(g);
        c8.upstream_decode(g);
        c14.upstream_decode(g);
        c16.upstream_decode(g);
    });

    // The legacy helpers only write the digits, so each call first resets the padding to `0`.
    let mut group = c.benchmark_group("base62-legacy-encode-fixed-width");
    group.bench_function("u64-incl-zero-fill", |b| {
        let values: Vec<u64> = c8.values.iter().map(|v| *v as u64).collect();
        let mut buf = [b'0'; 11];
        let mut i = 0;
        b.iter(|| {
            buf.fill(b'0');
            let value = black_box(values[i]);
            black_box(base62_encode_fixed_width_u64(value, &mut buf));
            black_box(&buf);
            i = (i + 1) % CORPUS_LEN;
        })
    });
    group.bench_function("u128-incl-zero-fill", |b| {
        let mut buf = [b'0'; 22];
        let mut i = 0;
        b.iter(|| {
            buf.fill(b'0');
            let value = black_box(c16.values[i]);
            black_box(base62_encode_fixed_width_u128(value, &mut buf));
            black_box(&buf);
            i = (i + 1) % CORPUS_LEN;
        })
    });
    group.finish();
}

criterion_group!(
    name=benches;
    config = Criterion::default();
    targets=id_encoding, base62_codecs
);

criterion_main!(benches);
