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
use restate_types::blob::{BlobId, incarnation_fingerprint};
use restate_types::errors::IdDecodeError;
use restate_types::identifiers::AwakeableIdentifier;
use restate_types::identifiers::InvocationId;
use restate_types::identifiers::ResourceId;
use restate_types::identifiers::{BaseEntryId, CanonicalEntryId, InvocationUuid};
use restate_types::logs::Lsn;
use restate_types::time::MillisSinceEpoch;
use restate_types::vqueues::Seq;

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

/// 2026-12-01T00:00:00Z, a realistic record time.
const BLOB_BASE_TIME_MS: u64 = 1_796_083_200_000;

/// Distinct invocation incarnations: seeded partition keys, uuids and creation sequences.
fn incarnation_corpus(rng: &mut SmallRng) -> Vec<CanonicalEntryId> {
    (0..CORPUS_LEN)
        .map(|_| {
            let invocation_id =
                InvocationId::from_parts(rng.random(), InvocationUuid::from_u128(rng.random()));
            BaseEntryId::from(&invocation_id).canonicalize(Seq::new(rng.random_range(0..1 << 40)))
        })
        .collect()
}

/// Varied journal blob ids: strands of 16 entries, each the journal of one incarnation written
/// within one second, with advancing LSNs.
fn blob_id_corpus() -> Vec<BlobId> {
    let mut rng = SmallRng::seed_from_u64(0xb10b);
    let incarnations = incarnation_corpus(&mut rng);
    (0..CORPUS_LEN)
        .map(|i| {
            let strand = i / 16;
            let time = BLOB_BASE_TIME_MS + strand as u64 * 1_000 + rng.random_range(0..1_000);
            BlobId::for_journal_entry(
                &incarnations[strand],
                (i % 16) as u32,
                MillisSinceEpoch::new(time),
                Lsn::new(1_000_000 + 3 * i as u64),
            )
        })
        .collect()
}

/// The complete BlobId codecs, over a varied corpus: text (allocation-free `Display` into a reused
/// `String` or a fixed buffer, allocating `to_string`, `FromStr`) and raw bytes (a copy out, a
/// validated decode into an owned or a borrowed id).
pub fn blob_id(c: &mut Criterion) {
    let ids = blob_id_corpus();
    let texts: Vec<String> = ids.iter().map(|id| id.to_string()).collect();
    let bytes: Vec<u8> = ids.iter().flat_map(|id| *id.as_bytes()).collect();
    const RAW: usize = BlobId::RAW_BYTES_LEN;
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(texts[i].parse::<BlobId>(), Ok(*id));
        assert_eq!(BlobId::try_from(&bytes[i * RAW..][..RAW]), Ok(*id));
    }

    let mut group = c.benchmark_group("blob-id");
    group.bench_function("display-reused-string", |b| {
        let mut buf = String::with_capacity(BlobId::str_encoded_len());
        let mut i = 0;
        b.iter(|| {
            buf.clear();
            write!(&mut buf, "{}", black_box(&ids[i])).unwrap();
            black_box(&buf);
            i = (i + 1) % CORPUS_LEN;
        })
    });
    group.bench_function("display-fixed-buffer", |b| {
        let mut buf = [0; 43];
        let mut i = 0;
        b.iter(|| {
            let mut out = &mut buf[..];
            std::io::Write::write_fmt(&mut out, format_args!("{}", black_box(&ids[i]))).unwrap();
            black_box(&buf);
            i = (i + 1) % CORPUS_LEN;
        })
    });
    group.bench_function("to_string", |b| {
        let mut i = 0;
        b.iter(|| {
            let text = black_box(&ids[i]).to_string();
            i = (i + 1) % CORPUS_LEN;
            text
        })
    });
    group.bench_function("from_str", |b| {
        let mut i = 0;
        b.iter(|| {
            let text = black_box(texts[i].as_str());
            i = (i + 1) % CORPUS_LEN;
            text.parse::<BlobId>()
        })
    });
    group.bench_function("to_bytes", |b| {
        let mut i = 0;
        b.iter(|| {
            let raw = *black_box(&ids[i]).as_bytes();
            i = (i + 1) % CORPUS_LEN;
            raw
        })
    });
    group.bench_function("from_bytes", |b| {
        let mut i = 0;
        b.iter(|| {
            let raw = black_box(&bytes[i * RAW..][..RAW]);
            i = (i + 1) % CORPUS_LEN;
            BlobId::try_from(raw)
        })
    });
    group.bench_function("from_bytes-borrowed", |b| {
        let mut i = 0;
        b.iter(|| {
            let raw = black_box(&bytes[i * RAW..][..RAW]);
            i = (i + 1) % CORPUS_LEN;
            BlobId::try_from_bytes(raw)
        })
    });
    group.finish();
}

/// Journal blob id generation: the incarnation fingerprint alone, and the complete id for one
/// incarnation across many journal indexes or for distinct incarnations.
pub fn blob_id_generation(c: &mut Criterion) {
    let mut rng = SmallRng::seed_from_u64(0xf1);
    let incarnations = incarnation_corpus(&mut rng);
    let inputs: Vec<(u32, MillisSinceEpoch, Lsn)> = (0..CORPUS_LEN)
        .map(|i| {
            (
                i as u32,
                MillisSinceEpoch::new(BLOB_BASE_TIME_MS + 10 * i as u64),
                Lsn::new(1_000_000 + i as u64),
            )
        })
        .collect();

    let mut group = c.benchmark_group("blob-id-generation");
    group.bench_function("fingerprint", |b| {
        let mut i = 0;
        b.iter(|| {
            let fingerprint = incarnation_fingerprint(black_box(&incarnations[i]));
            i = (i + 1) % CORPUS_LEN;
            fingerprint
        })
    });
    for (name, same_incarnation) in [
        ("journal-id/same-incarnation", true),
        ("journal-id/distinct-incarnations", false),
    ] {
        group.bench_function(name, |b| {
            let mut i = 0;
            b.iter(|| {
                let incarnation = &incarnations[if same_incarnation { 0 } else { i }];
                let (index, time, lsn) = inputs[i];
                let id = BlobId::for_journal_entry(
                    black_box(incarnation),
                    black_box(index),
                    black_box(time),
                    black_box(lsn),
                );
                i = (i + 1) % CORPUS_LEN;
                id
            })
        });
    }
    group.finish();
}

criterion_group!(
    name=benches;
    config = Criterion::default();
    targets=id_encoding, base62_codecs, blob_id, blob_id_generation
);

criterion_main!(benches);
