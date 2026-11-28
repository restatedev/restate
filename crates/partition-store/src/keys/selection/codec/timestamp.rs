// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Translates Unix-millisecond predicates into each timestamp's physical domain.
//!
//! A millisecond of a descending `UniqueTimestamp` spans every logical counter of
//! the hybrid logical clock (HLC) in that millisecond. A `RoughTimestamp` represents only whole seconds, so a
//! fractional-second equality has no match. Bounds are clipped to the stored
//! type's domain and rounded inward, preserving the logical predicate exactly.
//! IN lists become unions of inclusive encoded intervals, preserving membership
//! gaps between distinct candidates.

use std::cmp::Reverse;
use std::ops::Bound::{self, Excluded, Included, Unbounded};

use restate_clock::time::MillisSinceEpoch;
use restate_clock::{RoughTimestamp, UniqueTimestamp};
use restate_storage_query_api::selection::ValuePredicate;

use crate::keys::OrderedFieldCodec;
use crate::keys::codecs::{
    RestateEpochMillisCodec, ReverseUniqueTimestampCodec, RoughTimestampCodec,
};
use crate::keys::predicate::{EncodedValuePredicate, EncodedValueRanges};

use super::{FieldPredicateCodec, PreparedFieldPredicate};

impl FieldPredicateCodec for ReverseUniqueTimestampCodec {
    type Literal = MillisSinceEpoch;

    fn prepare_value(
        predicate: &ValuePredicate<MillisSinceEpoch>,
        literals: &mut Vec<u8>,
    ) -> crate::Result<PreparedFieldPredicate> {
        Ok(prepare_timestamp_predicate::<Self>(
            predicate,
            literals,
            encoded_range,
        ))
    }
}

impl FieldPredicateCodec for RoughTimestampCodec {
    type Literal = MillisSinceEpoch;

    fn prepare_value(
        predicate: &ValuePredicate<MillisSinceEpoch>,
        literals: &mut Vec<u8>,
    ) -> crate::Result<PreparedFieldPredicate> {
        Ok(prepare_timestamp_predicate::<Self>(
            predicate,
            literals,
            rough_range,
        ))
    }
}

impl FieldPredicateCodec for RestateEpochMillisCodec {
    type Literal = MillisSinceEpoch;

    fn prepare_value(
        predicate: &ValuePredicate<MillisSinceEpoch>,
        literals: &mut Vec<u8>,
    ) -> crate::Result<PreparedFieldPredicate> {
        Ok(prepare_timestamp_predicate::<Self>(
            predicate,
            literals,
            restate_millis_range,
        ))
    }
}

/// The buckets that may hold a time matching `predicate`, for a field codec `C`
/// that keys each time by its bucket, such as its hour, as `entry_by_created/1`
/// does. `buckets` gives the first and last bucket, in `C`'s byte order, that
/// can hold a time of an interval. Unlike the other translations this one
/// widens: a bucket holds the whole hour, so an interval's end hours are
/// included even where the interval covers only part of them, and the time
/// itself stays to be checked.
pub(crate) fn prepare_time_buckets<C: OrderedFieldCodec>(
    predicate: &ValuePredicate<MillisSinceEpoch>,
    literals: &mut Vec<u8>,
    buckets: impl Fn(Bound<&MillisSinceEpoch>, Bound<&MillisSinceEpoch>) -> Option<(C::Value, C::Value)>,
) -> PreparedFieldPredicate {
    prepare_timestamp_predicate::<C>(predicate, literals, buckets)
}

/// The hours of a logical millisecond interval, newest first: the hour of each
/// end, computed like the index computes an entry's, with times outside a
/// `RoughTimestamp`'s range clamped to its ends as the index clamps them.
pub(crate) fn hour_bucket_range(
    lower: Bound<&MillisSinceEpoch>,
    upper: Bound<&MillisSinceEpoch>,
) -> Option<(Reverse<RoughTimestamp>, Reverse<RoughTimestamp>)> {
    let first = match lower {
        Included(millis) => millis.as_u64(),
        Excluded(millis) => millis.as_u64().checked_add(1)?,
        Unbounded => 0,
    };
    let last = match upper {
        Included(millis) => millis.as_u64(),
        Excluded(millis) => millis.as_u64().checked_sub(1)?,
        Unbounded => u64::MAX,
    };
    if first > last {
        return None;
    }
    let hour = |millis| {
        RoughTimestamp::from_unix_millis_clamped(MillisSinceEpoch::new(millis)).floor_to_hour()
    };
    // Descending: the newest hour sorts first.
    Some((Reverse(hour(last)), Reverse(hour(first))))
}

fn prepare_timestamp_predicate<C: OrderedFieldCodec>(
    predicate: &ValuePredicate<MillisSinceEpoch>,
    literals: &mut Vec<u8>,
    encoded_range: impl Fn(
        Bound<&MillisSinceEpoch>,
        Bound<&MillisSinceEpoch>,
    ) -> Option<(C::Value, C::Value)>,
) -> PreparedFieldPredicate {
    let empty = |literals: &mut Vec<u8>| {
        PreparedFieldPredicate::Value(EncodedValuePredicate::new::<C>(
            &ValuePredicate::In(Vec::new()),
            literals,
        ))
    };
    let range = match predicate {
        ValuePredicate::Equal(millis) => encoded_range(Included(millis), Included(millis)),
        ValuePredicate::Range { lower, upper } => encoded_range(lower.as_ref(), upper.as_ref()),
        ValuePredicate::In(values) => {
            let ranges = values
                .iter()
                .filter_map(|millis| encoded_range(Included(millis), Included(millis)));
            return EncodedValueRanges::new::<C>(ranges, literals)
                .map(PreparedFieldPredicate::Ranges)
                .unwrap_or_else(|| empty(literals));
        }
    };
    match range {
        Some((lower, upper)) => PreparedFieldPredicate::Value(EncodedValuePredicate::new::<C>(
            &ValuePredicate::Range {
                lower: Included(lower),
                upper: Included(upper),
            },
            literals,
        )),
        None => empty(literals),
    }
}

/// Converts millisecond predicates to whole-second bounds without widening them.
/// A fractional-second equality is empty; ranges round inward after clipping.
fn rough_range(
    lower: Bound<&MillisSinceEpoch>,
    upper: Bound<&MillisSinceEpoch>,
) -> Option<(RoughTimestamp, RoughTimestamp)> {
    let min = RoughTimestamp::RESTATE_EPOCH.as_unix_millis().as_u64();
    let max = RoughTimestamp::MAX.as_unix_millis().as_u64();
    let first = match lower {
        Included(millis) => millis.as_u64(),
        Excluded(millis) => millis.as_u64().checked_add(1)?,
        Unbounded => min,
    }
    .max(min);
    let last = match upper {
        Included(millis) => millis.as_u64(),
        Excluded(millis) => millis.as_u64().checked_sub(1)?,
        Unbounded => max,
    }
    .min(max);
    if first > last {
        return None;
    }
    let first = (first - min).div_ceil(1_000);
    let last = (last - min) / 1_000;
    (first <= last).then(|| {
        (
            RoughTimestamp::new(first as u32),
            RoughTimestamp::new(last as u32),
        )
    })
}

/// The raw restate-epoch milliseconds whose decoded `RoughTimestamp` (floored to
/// seconds, saturated at its maximum) lies in a logical interval. Bounds round
/// inward to whole seconds first, so fractional equality is empty; second `s`
/// covers raw `[1000·s, 1000·s + 999]`, and the maximum second covers the whole
/// saturated tail.
fn restate_millis_range(
    lower: Bound<&MillisSinceEpoch>,
    upper: Bound<&MillisSinceEpoch>,
) -> Option<(u64, u64)> {
    let (first, last) = rough_range(lower, upper)?;
    let upper = if last == RoughTimestamp::MAX {
        u64::MAX
    } else {
        u64::from(last.as_u32()) * 1_000 + 999
    };
    Some((u64::from(first.as_u32()) * 1_000, upper))
}

/// Converts a logical millisecond interval into inclusive, descending HLC bounds.
/// Equality includes every logical counter in that millisecond. Clipping before
/// conversion handles timestamps outside HLC's epoch/domain without overflow.
fn encoded_range(
    lower: Bound<&MillisSinceEpoch>,
    upper: Bound<&MillisSinceEpoch>,
) -> Option<(Reverse<UniqueTimestamp>, Reverse<UniqueTimestamp>)> {
    let min = UniqueTimestamp::MIN.to_unix_millis().as_u64();
    let max = UniqueTimestamp::MAX.to_unix_millis().as_u64();
    let first = match lower {
        Included(millis) => millis.as_u64(),
        Excluded(millis) => millis.as_u64().checked_add(1)?,
        Unbounded => min,
    }
    .max(min);
    let last = match upper {
        Included(millis) => millis.as_u64(),
        Excluded(millis) => millis.as_u64().checked_sub(1)?,
        Unbounded => max,
    }
    .min(max);
    if first > last {
        return None;
    }
    let start = UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(first))
        .expect("millisecond bounds were clipped to the HLC domain")
        .as_u64();
    let end = if last == max {
        UniqueTimestamp::MAX.as_u64()
    } else {
        UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(last + 1))
            .expect("next millisecond is within the HLC domain")
            .as_u64()
            - 1
    };
    Some((
        Reverse(UniqueTimestamp::try_from(end).expect("upper HLC bound is within the domain")),
        Reverse(UniqueTimestamp::try_from(start).expect("lower HLC bound is within the domain")),
    ))
}

#[cfg(test)]
mod tests {
    use std::ops::RangeBounds;

    use crate::keys::FieldCodec;

    use super::*;

    #[test]
    fn rough_timestamp_predicates_preserve_millisecond_boundaries() {
        let min = RoughTimestamp::RESTATE_EPOCH.as_unix_millis().as_u64();
        let max = RoughTimestamp::MAX.as_unix_millis().as_u64();
        let timestamps = [
            RoughTimestamp::RESTATE_EPOCH,
            RoughTimestamp::new(1),
            RoughTimestamp::new(2),
            RoughTimestamp::new(u32::MAX - 2),
            RoughTimestamp::MAX,
        ];
        let mut predicates = vec![ValuePredicate::In(Vec::new())];
        let mut bounds = vec![Unbounded];
        for ms in [
            0,
            min - 1,
            min,
            min + 1,
            min + 999,
            min + 1000,
            min + 1001,
            max - 1,
            max,
            max + 1,
            u64::MAX,
        ] {
            let value = MillisSinceEpoch::new(ms);
            bounds.extend([Included(value), Excluded(value)]);
            predicates.push(ValuePredicate::Equal(value));
            predicates.push(ValuePredicate::In(vec![
                value,
                MillisSinceEpoch::new(min + 1000),
                value,
            ]));
        }
        for lower in &bounds {
            for upper in &bounds {
                predicates.push(ValuePredicate::Range {
                    lower: *lower,
                    upper: *upper,
                });
            }
        }
        for (case, predicate) in predicates.into_iter().enumerate() {
            let mut literals = Vec::new();
            let prepared = RoughTimestampCodec::prepare_value(&predicate, &mut literals).unwrap();
            for timestamp in timestamps {
                let millis = timestamp.as_unix_millis();
                let expected = match &predicate {
                    ValuePredicate::Equal(value) => millis == *value,
                    ValuePredicate::In(values) => values.contains(&millis),
                    ValuePredicate::Range { lower, upper } => (*lower, *upper).contains(&millis),
                };
                let mut encoded = Vec::new();
                RoughTimestampCodec::encode_field(&timestamp, &mut encoded);
                assert_eq!(
                    prepared.matches(&literals, &encoded).unwrap(),
                    expected,
                    "predicate {case}, {timestamp:?}"
                );
            }
        }
    }

    #[test]
    fn millisecond_predicates_match_logical_time_across_counters_and_domain_edges() {
        let min = UniqueTimestamp::MIN.to_unix_millis().as_u64();
        let max = UniqueTimestamp::MAX.to_unix_millis().as_u64();
        let mut timestamps = Vec::new();
        for ms in [min, min + 1, min + 2, min + 3, max - 1, max] {
            let first = UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(ms)).unwrap();
            let last = if ms == max {
                UniqueTimestamp::MAX
            } else {
                UniqueTimestamp::try_from(
                    UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(ms + 1))
                        .unwrap()
                        .as_u64()
                        - 1,
                )
                .unwrap()
            };
            timestamps.extend([
                first,
                UniqueTimestamp::try_from(first.as_u64() + 1).unwrap(),
                last,
            ]);
        }
        let mut predicates = vec![
            ValuePredicate::In(Vec::new()),
            ValuePredicate::Range {
                lower: Unbounded,
                upper: Unbounded,
            },
            ValuePredicate::Range {
                lower: Included(MillisSinceEpoch::new(min + 3)),
                upper: Included(MillisSinceEpoch::new(min)),
            },
        ];
        for ms in [
            0,
            min - 1,
            min,
            min + 1,
            min + 2,
            min + 3,
            max,
            max + 1,
            u64::MAX,
        ] {
            let value = MillisSinceEpoch::new(ms);
            predicates.extend([
                ValuePredicate::Equal(value),
                ValuePredicate::In(vec![value, MillisSinceEpoch::new(min + 1), value]),
                ValuePredicate::Range {
                    lower: Included(value),
                    upper: Unbounded,
                },
                ValuePredicate::Range {
                    lower: Excluded(value),
                    upper: Unbounded,
                },
                ValuePredicate::Range {
                    lower: Unbounded,
                    upper: Included(value),
                },
                ValuePredicate::Range {
                    lower: Unbounded,
                    upper: Excluded(value),
                },
                ValuePredicate::Range {
                    lower: Included(value),
                    upper: Excluded(value),
                },
            ]);
        }
        for (index, predicate) in predicates.iter().enumerate() {
            let mut literals = Vec::new();
            let prepared =
                ReverseUniqueTimestampCodec::prepare_value(predicate, &mut literals).unwrap();
            for timestamp in &timestamps {
                let millis = timestamp.to_unix_millis();
                let expected = match predicate {
                    ValuePredicate::Equal(value) => millis == *value,
                    ValuePredicate::In(values) => values.contains(&millis),
                    ValuePredicate::Range { lower, upper } => (*lower, *upper).contains(&millis),
                };
                let mut encoded = Vec::new();
                ReverseUniqueTimestampCodec::encode_field(&Reverse(*timestamp), &mut encoded);
                assert_eq!(
                    prepared.matches(&literals, &encoded).unwrap(),
                    expected,
                    "predicate {index}, timestamp {timestamp:?}"
                );
            }
        }
    }
}
