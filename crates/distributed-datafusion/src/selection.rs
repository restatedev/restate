// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Adapts shared candidate domains to query planning and partition-key scans.

use std::ops::Bound;
use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::PhysicalExpr;

use restate_partition_store::index::PartitionKeyFilter;
pub(crate) use restate_storage_query_api::selection::domain::Domain;
#[cfg(test)]
pub(crate) use restate_storage_query_api::selection::domain::analyze;
use restate_types::sharding::KeyRange;

/// Lowers logical partition-key intervals to inclusive ranges within one scan.
pub(crate) fn key_ranges(
    domain: &Domain<u64>,
    within: KeyRange,
) -> impl Iterator<Item = KeyRange> + '_ {
    domain.ranges().filter_map(move |(lower, upper)| {
        let start = match lower {
            Bound::Unbounded => 0,
            Bound::Included(v) => *v,
            Bound::Excluded(v) => v.checked_add(1)?,
        }
        .max(within.start());
        let end = match upper {
            Bound::Unbounded => u64::MAX,
            Bound::Included(v) => *v,
            Bound::Excluded(v) => v.checked_sub(1)?,
        }
        .min(within.end());
        (start <= end).then(|| KeyRange::new(start, end))
    })
}

/// The partition keys an index read admits for a source whose predicate allows
/// `domain`, its candidate shard keys: every key where it names none.
pub(crate) fn partition_key_filter(domain: &Domain<u64>) -> PartitionKeyFilter {
    if domain.is_all() {
        PartitionKeyFilter::ALL
    } else {
        PartitionKeyFilter::new(key_ranges(domain, KeyRange::FULL))
    }
}

/// Cover a candidate domain with the single interval supported by a backend.
pub(crate) fn key_range(domain: &Domain<u64>) -> Option<KeyRange> {
    let mut ranges = key_ranges(domain, KeyRange::FULL);
    ranges
        .next()
        .map(|first| KeyRange::new(first.start(), ranges.last().unwrap_or(first).end()))
}

/// Lowers the filters a scan is offered to the scan's columns. A standalone
/// literal `TRUE`, which DataFusion leaves on the scan after turning
/// `id = (SELECT ...)` into a join, admits every row and is dropped: a scan
/// with a predicate keeps its own read rather than reading by the keys a
/// join's dynamic filter names.
pub(crate) fn physical_filters(
    filters: &[Expr],
    schema: &Schema,
) -> datafusion::common::Result<Vec<Arc<dyn PhysicalExpr>>> {
    filters
        .iter()
        .filter(|filter| !matches!(filter, Expr::Literal(ScalarValue::Boolean(Some(true)), _)))
        .map(|filter| {
            let filter = datafusion::physical_expr::planner::logical2physical(filter, schema);
            datafusion::physical_expr::utils::reassign_expr_columns(filter, schema)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use datafusion::logical_expr::Operator;

    use super::*;

    #[test]
    fn partition_ranges_preserve_bounds_and_scan_scope() {
        for (domain, within, expected) in [
            (
                Domain::all(),
                KeyRange::new(2, 5),
                vec![KeyRange::new(2, 5)],
            ),
            (Domain::empty(), KeyRange::FULL, vec![]),
            (
                Domain::values([0, 2, 2, 4, u64::MAX]),
                KeyRange::new(2, 5),
                vec![KeyRange::new(2, 2), KeyRange::new(4, 4)],
            ),
            (
                Domain::comparison(Operator::Gt, u64::MAX),
                KeyRange::FULL,
                vec![],
            ),
            (Domain::comparison(Operator::Lt, 0), KeyRange::FULL, vec![]),
            (
                Domain::comparison(Operator::Gt, 2)
                    .intersect(Domain::comparison(Operator::LtEq, 5)),
                KeyRange::FULL,
                vec![KeyRange::new(3, 5)],
            ),
            (
                Domain::comparison(Operator::LtEq, 4).union(Domain::comparison(Operator::GtEq, 3)),
                KeyRange::new(2, 5),
                vec![KeyRange::new(2, 5)],
            ),
            (
                Domain::values([0, u64::MAX]),
                KeyRange::FULL,
                vec![KeyRange::new(0, 0), KeyRange::new(u64::MAX, u64::MAX)],
            ),
        ] {
            assert_eq!(key_ranges(&domain, within).collect::<Vec<_>>(), expected);
        }
    }

    #[test]
    fn only_a_standalone_true_filter_is_dropped() {
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::logical_expr::{col, lit};

        let schema = Schema::new(vec![Field::new("a", DataType::Boolean, true)]);
        let filters = [
            lit(true),
            lit(false),
            lit(ScalarValue::Boolean(None)),
            col("a").and(lit(true)),
            col("a"),
        ];
        let lowered = physical_filters(&filters, &schema).unwrap();
        assert_eq!(
            lowered.iter().map(ToString::to_string).collect::<Vec<_>>(),
            ["false", "NULL", "a@0 AND true", "a@0"]
        );
    }
}
