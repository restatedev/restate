// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use super::{Lsn, SequenceNumber};

/// A range of log offsets: from `start` up to, but not including, `end`.
///
/// Log bounds come in two kinds. A trim point and a read's `to` name the *last*
/// offset of something (inclusive); a tail names the *first* offset after it
/// (exclusive). Mixing them by hand needs `prev()`, which is wrong at the bottom
/// of a log: [`LogletOffset`](super::LogletOffset)'s `prev()` stops at `OLDEST`,
/// so the last offset of an empty log comes out as 1 instead of 0. Turn each
/// bound into a range where it enters, and combine ranges instead:
///
/// ```text
/// offset     1  2  3  4  5  6  7
/// trimmed    x  x
/// stored           r  r  r
/// readable         [--------)      trim point 2, tail 6: 3..6
/// request       [-----]            2 to 4, inclusive:    2..5
/// read             [-----)         intersection:         3..5, last() = Some(4)
/// ```
///
/// `start` is never below `OLDEST`. A non-empty range therefore ends above
/// `OLDEST`, and [`Self::last`] is exact for every offset type.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OffsetRange<Offset = Lsn> {
    start: Offset,
    end: Offset,
}

impl<Offset: SequenceNumber> OffsetRange<Offset> {
    /// The offsets from `start` up to, but not including, `end`. A `start` below
    /// `OLDEST` is raised to `OLDEST`. The range is empty if `start >= end`.
    pub fn new(start: Offset, end: Offset) -> Self {
        Self {
            start: start.max(Offset::OLDEST),
            end,
        }
    }

    /// The offsets from `first` to `last`, both included.
    ///
    /// For `last == MAX`, the range stops before `MAX`. No read can return `MAX`
    /// anyway: tails are exclusive, and the highest tail is `MAX`.
    pub fn from_inclusive(first: Offset, last: Offset) -> Self {
        Self::new(first, last.next())
    }

    /// The first offset in the range, if it is not empty.
    pub const fn start(&self) -> Offset {
        self.start
    }

    /// The first offset after the range.
    pub const fn end(&self) -> Offset {
        self.end
    }

    pub fn is_empty(&self) -> bool {
        self.start >= self.end
    }

    /// The number of offsets in the range.
    pub fn len(&self) -> u64 {
        if self.is_empty() {
            return 0;
        }
        let (start, end): (u64, u64) = (self.start.into(), self.end.into());
        end - start
    }

    /// The last offset in the range, or `None` if it is empty.
    pub fn last(&self) -> Option<Offset> {
        // Not empty: end > start >= OLDEST, so end.prev() never stops at OLDEST.
        (!self.is_empty()).then(|| self.end.prev())
    }

    /// The offsets in both ranges.
    pub fn intersect(&self, other: Self) -> Self {
        Self {
            start: self.start.max(other.start),
            end: self.end.min(other.end),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logs::LogletOffset;

    fn offsets<O: SequenceNumber>(range: OffsetRange<O>) -> Vec<u64> {
        let (start, end): (u64, u64) = (range.start().into(), range.end().into());
        (start..end).collect()
    }

    /// Checks every operation against plain sets of offsets over a small domain.
    fn check_against_sets<O: SequenceNumber>(offset: impl Fn(u32) -> O) {
        let domain = || (0..=5).flat_map(|start| (0..=5).map(move |end| (start, end)));
        for (start, end) in domain() {
            let range = OffsetRange::new(offset(start), offset(end));
            let expected: Vec<u64> = (u64::from(start.max(1))..u64::from(end)).collect();
            assert_eq!(offsets(range), expected, "{start}..{end}");
            assert_eq!(range.is_empty(), expected.is_empty());
            assert_eq!(range.len(), expected.len() as u64);
            assert_eq!(
                range.last().map(Into::<u64>::into),
                expected.last().copied()
            );

            let inclusive = OffsetRange::from_inclusive(offset(start), offset(end));
            let expected_inclusive: Vec<u64> = (u64::from(start.max(1))..=u64::from(end)).collect();
            assert_eq!(offsets(inclusive), expected_inclusive, "{start}..={end}");

            for (other_start, other_end) in domain() {
                let other = OffsetRange::new(offset(other_start), offset(other_end));
                let both: Vec<u64> = expected
                    .iter()
                    .copied()
                    .filter(|o| offsets(other).contains(o))
                    .collect();
                assert_eq!(offsets(range.intersect(other)), both);
            }
        }

        // `MAX` itself is never part of a range.
        let to_max = OffsetRange::from_inclusive(offset(3), O::MAX);
        assert_eq!((to_max.end(), to_max.last()), (O::MAX, Some(O::MAX.prev())));
    }

    #[test]
    fn offset_range_matches_sets() {
        // LogletOffset::prev() stops at OLDEST, Lsn::prev() goes down to INVALID.
        check_against_sets(LogletOffset::new);
        check_against_sets(|offset| Lsn::new(u64::from(offset)));
    }
}
