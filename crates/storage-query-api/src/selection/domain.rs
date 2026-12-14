// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Conservative candidate domains derived from Boolean predicates.
//!
//! An analyzed domain is a superset of values that can satisfy a predicate.
//! Unsupported expressions select everything; the original predicate remains a
//! residual. Sources supply column semantics and are responsible for preserving
//! SQL comparison and NULL semantics when constructing domains. Physical scan
//! ranges and candidate shard keys are derived by consumers.

use std::cmp::Ordering;
use std::ops::Bound;
use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use datafusion::physical_plan::PhysicalExpr;
use datafusion::physical_plan::expressions::{
    BinaryExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, Literal, NotExpr,
};

use super::ValuePredicate;

use super::comparison_domain;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Span<T> {
    lower: Bound<T>,
    upper: Bound<T>,
}

/// Sorted, disjoint intervals. An empty domain selects no candidates.
///
/// `Ord` defines the native set representation, not SQL comparison semantics or
/// physical byte order. Adapters must prove ordered conversion or translate a
/// predicate into finite native values before constructing a domain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Domain<T>(Vec<Span<T>>);

/// Preserves the matching values of an already typed storage predicate.
impl<T: Ord + Clone> From<ValuePredicate<T>> for Domain<T> {
    fn from(predicate: ValuePredicate<T>) -> Self {
        match predicate {
            ValuePredicate::Equal(value) => Self::comparison(Operator::Eq, value),
            ValuePredicate::In(values) => Self::values(values),
            ValuePredicate::Range { lower, upper } => {
                let span = Span { lower, upper };
                if span.valid() {
                    Self(vec![span])
                } else {
                    Self::empty()
                }
            }
        }
    }
}

impl<T: Ord + Clone> From<&ValuePredicate<T>> for Domain<T> {
    fn from(predicate: &ValuePredicate<T>) -> Self {
        match predicate {
            ValuePredicate::Equal(value) => Self::comparison(Operator::Eq, value.clone()),
            ValuePredicate::In(values) => Self::values(values.iter().cloned()),
            ValuePredicate::Range { lower, upper } => ValuePredicate::Range {
                lower: lower.clone(),
                upper: upper.clone(),
            }
            .into(),
        }
    }
}

fn lower_cmp<T: Ord>(a: &Bound<T>, b: &Bound<T>) -> Ordering {
    match (a, b) {
        (Bound::Unbounded, Bound::Unbounded) => Ordering::Equal,
        (Bound::Unbounded, _) => Ordering::Less,
        (_, Bound::Unbounded) => Ordering::Greater,
        (Bound::Included(a), Bound::Excluded(b)) => a.cmp(b).then(Ordering::Less),
        (Bound::Excluded(a), Bound::Included(b)) => a.cmp(b).then(Ordering::Greater),
        (Bound::Included(a), Bound::Included(b)) | (Bound::Excluded(a), Bound::Excluded(b)) => {
            a.cmp(b)
        }
    }
}

fn upper_cmp<T: Ord>(a: &Bound<T>, b: &Bound<T>) -> Ordering {
    match (a, b) {
        (Bound::Unbounded, Bound::Unbounded) => Ordering::Equal,
        (Bound::Unbounded, _) => Ordering::Greater,
        (_, Bound::Unbounded) => Ordering::Less,
        (Bound::Included(a), Bound::Excluded(b)) => a.cmp(b).then(Ordering::Greater),
        (Bound::Excluded(a), Bound::Included(b)) => a.cmp(b).then(Ordering::Less),
        (Bound::Included(a), Bound::Included(b)) | (Bound::Excluded(a), Bound::Excluded(b)) => {
            a.cmp(b)
        }
    }
}

impl<T: Ord> Span<T> {
    fn valid(&self) -> bool {
        match (&self.lower, &self.upper) {
            (Bound::Unbounded, _) | (_, Bound::Unbounded) => true,
            (Bound::Included(a), Bound::Included(b)) => a <= b,
            (Bound::Included(a) | Bound::Excluded(a), Bound::Included(b) | Bound::Excluded(b)) => {
                a < b
            }
        }
    }

    fn contains(&self, value: &T) -> bool {
        let lower = match &self.lower {
            Bound::Unbounded => true,
            Bound::Included(v) => value >= v,
            Bound::Excluded(v) => value > v,
        };
        lower
            && match &self.upper {
                Bound::Unbounded => true,
                Bound::Included(v) => value <= v,
                Bound::Excluded(v) => value < v,
            }
    }
}

impl<T: Ord + Clone> Domain<T> {
    /// Selects every value.
    pub fn all() -> Self {
        Self(vec![Span {
            lower: Bound::Unbounded,
            upper: Bound::Unbounded,
        }])
    }

    /// Selects no values.
    pub fn empty() -> Self {
        Self(vec![])
    }

    /// Whether this domain contains no intervals and therefore no candidates.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Selects a finite set, sorting and deduplicating its values.
    pub fn values(values: impl IntoIterator<Item = T>) -> Self {
        Self(
            values
                .into_iter()
                .map(|value| Span {
                    lower: Bound::Included(value.clone()),
                    upper: Bound::Included(value),
                })
                .collect(),
        )
        .normalize()
    }

    /// Selects everything except the listed values. Order and duplicates do not
    /// matter; an empty list selects everything.
    ///
    /// For example:
    /// - `excluding_values([2, 5])` selects every value other than `2` and `5`.
    ///   Intersecting it with `Domain::values([1, 2, 3])` leaves just `1` and `3`.
    /// - `excluding_values([Some("alpha")])` still selects `None`. To exclude NULL
    ///   too, use `excluding_values([None, Some("alpha")])`.
    ///
    /// SQL adapters must account for SQL's NULL rules. For example,
    /// `handler NOT IN ('alpha', NULL)` is never TRUE, so it needs [`Self::empty`],
    /// rather than a domain excluding just those two values.
    ///
    /// Only exclude values proved to be forbidden. If analysis says a predicate
    /// *might* match `1` or `2`, negating it cannot safely exclude both: the predicate
    /// may actually match only `1`. Likewise, excluding one record ID does not
    /// justify excluding its entire partition.
    pub fn excluding_values(values: impl IntoIterator<Item = T>) -> Self {
        let mut values: Vec<_> = values.into_iter().collect();
        values.sort_unstable();
        values.dedup();

        let mut spans = Vec::with_capacity(values.len() + 1);
        let mut lower = Bound::Unbounded;
        for value in values {
            spans.push(Span {
                lower,
                upper: Bound::Excluded(value.clone()),
            });
            lower = Bound::Excluded(value);
        }
        spans.push(Span {
            lower,
            upper: Bound::Unbounded,
        });
        Self(spans)
    }

    /// Constructs an equality or ordered comparison using `T`'s ordering.
    ///
    /// Other operators select everything. Callers must first establish that
    /// conversion and ordering preserve the source column's SQL semantics.
    pub fn comparison(op: Operator, value: T) -> Self {
        let (lower, upper) = match op {
            Operator::Eq => (Bound::Included(value.clone()), Bound::Included(value)),
            Operator::Gt => (Bound::Excluded(value), Bound::Unbounded),
            Operator::GtEq => (Bound::Included(value), Bound::Unbounded),
            Operator::Lt => (Bound::Unbounded, Bound::Excluded(value)),
            Operator::LtEq => (Bound::Unbounded, Bound::Included(value)),
            _ => return Self::all(),
        };
        Self(vec![Span { lower, upper }])
    }

    /// Whether this domain has no constraints.
    pub fn is_all(&self) -> bool {
        matches!(
            self.0.as_slice(),
            [Span {
                lower: Bound::Unbounded,
                upper: Bound::Unbounded
            }]
        )
    }

    /// Whether a value belongs to any interval.
    pub fn contains(&self, value: &T) -> bool {
        self.0.iter().any(|span| span.contains(value))
    }

    /// Borrows sorted, disjoint intervals for source-specific lowering.
    pub fn ranges(&self) -> impl Iterator<Item = (Bound<&T>, Bound<&T>)> {
        self.0
            .iter()
            .map(|span| (span.lower.as_ref(), span.upper.as_ref()))
    }

    /// A finite selection, including the proven-empty set. Unbounded or non-point
    /// intervals cannot be implemented by an exact-key lookup.
    pub fn into_values(self) -> Option<Vec<T>> {
        self.0
            .into_iter()
            .map(|span| match (span.lower, span.upper) {
                (Bound::Included(a), Bound::Included(b)) if a == b => Some(a),
                _ => None,
            })
            .collect()
    }

    /// The pairs of this domain's values with `other`'s, for an exact-key lookup
    /// whose key spans two columns. It's `all` when either side isn't a finite
    /// set or when there would be more than `max` pairs, so the lookup scans
    /// instead, and it's empty when either side is empty. The bound is checked
    /// before any pair is built: two lists of 5,000 values would make 25
    /// million.
    pub fn bounded_product<U: Ord + Clone>(&self, other: &Domain<U>, max: usize) -> Domain<(T, U)> {
        if self.is_empty() || other.is_empty() {
            return Domain::empty();
        }
        let (Some(left), Some(right)) = (self.clone().into_values(), other.clone().into_values())
        else {
            return Domain::all();
        };
        if left.len().saturating_mul(right.len()) > max {
            return Domain::all();
        }
        Domain::values(
            left.iter()
                .flat_map(|l| right.iter().map(move |r| (l.clone(), r.clone()))),
        )
    }

    /// One native predicate admitting at least this domain's values, or `None` when
    /// it admits every value. Finite sets, including the empty set, stay sets; other
    /// domains become their hull, keeping the inclusiveness of both endpoints.
    pub fn to_predicate(&self) -> Option<ValuePredicate<T>> {
        let points: Option<Vec<T>> = self
            .0
            .iter()
            .map(|span| match (&span.lower, &span.upper) {
                (Bound::Included(a), Bound::Included(b)) if a == b => Some(a.clone()),
                _ => None,
            })
            .collect();
        if let Some(values) = points {
            return Some(ValuePredicate::In(values));
        }
        let (first, last) = (self.0.first()?, self.0.last()?);
        match (&first.lower, &last.upper) {
            (Bound::Unbounded, Bound::Unbounded) => None,
            (lower, upper) => Some(ValuePredicate::Range {
                lower: lower.clone(),
                upper: upper.clone(),
            }),
        }
    }

    /// Derives candidates by mapping each known value without consuming this domain.
    ///
    /// Use this when every input value has a known output; use [`Self::try_map_values`]
    /// when some values cannot be mapped. Both methods behave as follows:
    ///
    /// - Empty input produces an empty domain.
    /// - A finite set of individual values produces sorted, deduplicated outputs.
    /// - Any non-point interval, including an unbounded range or exclusions,
    ///   widens the result to [`Domain::all`]. Endpoints alone cannot describe the
    ///   image of an arbitrary mapping, even for a bounded integer range.
    ///
    /// The mapping may lose ordering or identity. Retain the original predicate
    /// for residual evaluation: derived candidates are only a necessary condition.
    ///
    /// # Examples
    ///
    /// Projecting `(lookup key, incarnation)` pairs collapses distinct incarnations
    /// to one lookup key. Excluding one incarnation cannot exclude that whole key:
    ///
    /// ```
    /// use restate_storage_query_api::selection::domain::Domain;
    ///
    /// let entries = Domain::values([(7, 1), (7, 2), (9, 1)]);
    /// let keys = entries.map_values(|&(key, _sequence)| key);
    /// assert_eq!(keys, Domain::values([7, 9]));
    /// // A primary lookup for key 7 must still check the requested incarnation.
    ///
    /// let excluded = Domain::excluding_values([(7, 1)]);
    /// assert!(excluded.map_values(|&(key, _sequence)| key).is_all());
    /// ```
    pub fn map_values<U: Ord + Clone>(&self, mut map: impl FnMut(&T) -> U) -> Domain<U> {
        self.try_map_values(|value| Some(map(value)))
    }

    /// Derives candidates with a partial mapping, widening to all if any value is unknown.
    ///
    /// `Some(value)` is a known output. `None` means the output cannot be determined,
    /// so the **entire result** becomes [`Domain::all`]; dropping only that input
    /// could omit valid matches. When `U` is nullable, `Some(None)` represents a
    /// known NULL candidate, while the outer `None` still means unknown.
    ///
    /// Empty input, non-point intervals, deduplication, and residual requirements
    /// follow [`Self::map_values`]. The mapper is called only for a finite set of
    /// individual values and stops at the first `None`.
    ///
    /// # Examples
    ///
    /// A consumer can parse a finite set of string candidates when it understands
    /// every value. An unsupported value makes this derivation unrestricted:
    ///
    /// ```
    /// use restate_storage_query_api::selection::domain::Domain;
    ///
    /// let known = Domain::values(["7", "9"]);
    /// assert_eq!(
    ///     known.try_map_values(|value| value.parse::<u32>().ok()),
    ///     Domain::values([7, 9]),
    /// );
    ///
    /// let mixed = Domain::values(["7", "unknown"]);
    /// assert!(mixed.try_map_values(|value| value.parse::<u32>().ok()).is_all());
    ///
    /// let empty = Domain::<&str>::empty();
    /// assert!(empty.try_map_values(|value| value.parse::<u32>().ok()).is_empty());
    /// ```
    pub fn try_map_values<U: Ord + Clone>(
        &self,
        mut map: impl FnMut(&T) -> Option<U>,
    ) -> Domain<U> {
        if self.0.iter().any(|span| {
            !matches!((&span.lower, &span.upper), (Bound::Included(a), Bound::Included(b)) if a == b)
        }) {
            return Domain::all();
        }
        let mut spans = Vec::with_capacity(self.0.len());
        for span in &self.0 {
            let Bound::Included(value) = &span.lower else {
                unreachable!("validated finite domain")
            };
            let Some(value) = map(value) else {
                return Domain::all();
            };
            spans.push(Span {
                lower: Bound::Included(value.clone()),
                upper: Bound::Included(value),
            });
        }
        Domain(spans).normalize()
    }

    /// Intersects two candidate domains without introducing new values.
    pub fn intersect(self, other: Self) -> Self {
        if self.is_all() {
            return other;
        }
        if other.is_all() {
            return self;
        }
        let mut result = Vec::new();
        let (mut a, mut b) = (0, 0);
        while let (Some(left), Some(right)) = (self.0.get(a), other.0.get(b)) {
            let span = Span {
                lower: if lower_cmp(&left.lower, &right.lower).is_lt() {
                    right.lower.clone()
                } else {
                    left.lower.clone()
                },
                upper: if upper_cmp(&left.upper, &right.upper).is_gt() {
                    right.upper.clone()
                } else {
                    left.upper.clone()
                },
            };
            if span.valid() {
                result.push(span);
            }
            if upper_cmp(&left.upper, &right.upper).is_le() {
                a += 1;
            } else {
                b += 1;
            }
        }
        Self(result)
    }

    /// Unions two domains, normalizing overlaps and duplicates.
    pub fn union(mut self, other: Self) -> Self {
        self.0.extend(other.0);
        self.normalize()
    }

    /// Unions any number of domains, normalizing once.
    pub fn union_all(domains: impl IntoIterator<Item = Self>) -> Self {
        Self(domains.into_iter().flat_map(|domain| domain.0).collect()).normalize()
    }

    fn normalize(mut self) -> Self {
        self.0
            .sort_unstable_by(|a, b| lower_cmp(&a.lower, &b.lower));
        let mut spans: Vec<Span<T>> = Vec::with_capacity(self.0.len());
        for span in self.0 {
            if let Some(last) = spans.last_mut() {
                let overlap = Span {
                    lower: span.lower.clone(),
                    upper: last.upper.clone(),
                }
                .valid();
                if overlap {
                    if upper_cmp(&span.upper, &last.upper).is_gt() {
                        last.upper = span.upper;
                    }
                    continue;
                }
            }
            spans.push(span);
        }
        Self(spans)
    }
}

/// Interprets Boolean structure while sources supply typed column semantics.
///
/// Filters are conjoined. Unsupported expressions or exhausted traversal budgets
/// select everything. A callback must return a superset of matching candidates;
/// a condition on an unrelated column must not narrow the domain.
///
/// `IN` unions equality domains; `NOT IN` intersects inequality domains. The source
/// must interpret `!=` directly, including its NULL semantics. An approximate
/// equality domain cannot safely be complemented to obtain an inequality domain.
pub fn analyze<T: Ord + Clone>(
    filters: &[Arc<dyn PhysicalExpr>],
    literal: impl Fn(&str, Operator, &ScalarValue) -> anyhow::Result<Domain<T>>,
) -> anyhow::Result<Domain<T>> {
    fn not_in<T: Ord + Clone>(
        values: &[Arc<dyn PhysicalExpr>],
        column: &str,
        literal: &impl Fn(&str, Operator, &ScalarValue) -> anyhow::Result<Domain<T>>,
    ) -> anyhow::Result<Domain<T>> {
        match values {
            [] => Ok(Domain::all()),
            [expr] => match expr.downcast_ref::<Literal>() {
                Some(value) => literal(column, Operator::NotEq, value.value()),
                None => Ok(Domain::all()),
            },
            _ => {
                // Balance intersections so a long list does not repeatedly scan
                // an ever-growing domain. Unsupported members stay unconstrained.
                let (left, right) = values.split_at(values.len() / 2);
                Ok(not_in(left, column, literal)?.intersect(not_in(right, column, literal)?))
            }
        }
    }

    fn visit<T: Ord + Clone>(
        expr: &Arc<dyn PhysicalExpr>,
        literal: &impl Fn(&str, Operator, &ScalarValue) -> anyhow::Result<Domain<T>>,
        depth: usize,
    ) -> anyhow::Result<Domain<T>> {
        if depth == 0 {
            return Ok(Domain::all());
        }
        if let Some(value) = expr.downcast_ref::<Literal>() {
            return Ok(match value.value() {
                ScalarValue::Boolean(Some(false) | None) | ScalarValue::Null => Domain::empty(),
                _ => Domain::all(),
            });
        }
        if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
            match binary.op() {
                Operator::And | Operator::Or => {
                    let left = visit(binary.left(), literal, depth - 1)?;
                    let right = visit(binary.right(), literal, depth - 1)?;
                    return Ok(if *binary.op() == Operator::And {
                        left.intersect(right)
                    } else {
                        left.union(right)
                    });
                }
                op => {
                    let mut op = *op;
                    let pair = binary
                        .left()
                        .downcast_ref::<Column>()
                        .zip(binary.right().downcast_ref::<Literal>())
                        .or_else(|| {
                            op = match op {
                                Operator::Gt => Operator::Lt,
                                Operator::GtEq => Operator::LtEq,
                                Operator::Lt => Operator::Gt,
                                Operator::LtEq => Operator::GtEq,
                                other => other,
                            };
                            binary
                                .right()
                                .downcast_ref::<Column>()
                                .zip(binary.left().downcast_ref::<Literal>())
                        });
                    if let Some((col, value)) = pair {
                        return literal(col.name(), op, value.value());
                    }
                }
            }
        }
        // `col IS [NOT] NULL` reaches the hook as a NULL-safe comparison with SQL
        // NULL, so each column's value type decides whether it can hold NULL.
        if let Some(is_null) = expr.downcast_ref::<IsNullExpr>()
            && let Some(col) = is_null.arg().downcast_ref::<Column>()
        {
            return literal(col.name(), Operator::IsNotDistinctFrom, &ScalarValue::Null);
        }
        if let Some(is_not_null) = expr.downcast_ref::<IsNotNullExpr>()
            && let Some(col) = is_not_null.arg().downcast_ref::<Column>()
        {
            return literal(col.name(), Operator::IsDistinctFrom, &ScalarValue::Null);
        }
        // A Boolean column on its own is `col = true`, and `NOT col` is
        // `col = false`: the forms DataFusion simplifies those comparisons to.
        if let Some(col) = expr.downcast_ref::<Column>() {
            return literal(col.name(), Operator::Eq, &ScalarValue::Boolean(Some(true)));
        }
        if let Some(not) = expr.downcast_ref::<NotExpr>()
            && let Some(col) = not.arg().downcast_ref::<Column>()
        {
            return literal(col.name(), Operator::Eq, &ScalarValue::Boolean(Some(false)));
        }
        if let Some(list) = expr.downcast_ref::<InListExpr>()
            && let Some(col) = list.expr().downcast_ref::<Column>()
        {
            if list.negated() {
                return not_in(list.list(), col.name(), literal);
            }
            let mut result = Domain::empty();
            for expr in list.list() {
                let Some(value) = expr.downcast_ref::<Literal>() else {
                    return Ok(Domain::all());
                };
                result
                    .0
                    .extend(literal(col.name(), Operator::Eq, value.value())?.0);
            }
            return Ok(result.normalize());
        }
        Ok(Domain::all())
    }
    filters.iter().try_fold(Domain::all(), |domain, filter| {
        Ok(domain.intersect(visit(filter, &literal, 64)?))
    })
}

/// Derives a domain for one column, leaving other columns unconstrained.
pub fn column_domain<T: Ord + Clone>(
    filters: &[Arc<dyn PhysicalExpr>],
    column: &str,
    literal: impl Fn(Operator, &ScalarValue) -> anyhow::Result<Domain<T>>,
) -> anyhow::Result<Domain<T>> {
    analyze(filters, |name, op, value| {
        if name == column {
            literal(op, value)
        } else {
            Ok(Domain::all())
        }
    })
}

/// Derives a conservative domain for a non-nullable unsigned column.
///
/// Uses typed literal conversion for equality, inequality, and ordered comparisons.
/// Unsupported operators and conversions select everything; comparisons with SQL
/// NULL select nothing.
pub fn unsigned_domain(
    filters: &[Arc<dyn PhysicalExpr>],
    column: &str,
) -> anyhow::Result<Domain<u64>> {
    column_domain(filters, column, |op, value| {
        Ok(comparison_domain(op, value).unwrap_or_else(Domain::all))
    })
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use datafusion::arrow::array::{Array, BooleanArray, RecordBatch, UInt64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::logical_expr::Expr;
    use datafusion::physical_expr::planner::logical2physical;
    use datafusion::prelude::{col, lit};

    use super::*;

    #[test]
    fn bounded_products_pair_finite_sets_or_scan() {
        let pairs = Domain::values([1, 2]).bounded_product(&Domain::values(["a", "b", "c"]), 6);
        assert_eq!(pairs.clone().into_values().unwrap().len(), 6);
        assert!(pairs.contains(&(2, "c")));
        // One pair too many, or an open side, scans; an empty side matches nothing.
        assert!(
            Domain::values([1, 2])
                .bounded_product(&Domain::values(["a", "b", "c"]), 5)
                .is_all()
        );
        assert!(
            Domain::values([1])
                .bounded_product(&Domain::<&str>::all(), 100)
                .is_all()
        );
        assert!(
            Domain::<i32>::empty()
                .bounded_product(&Domain::<&str>::all(), 100)
                .is_empty()
        );
    }

    #[test]
    fn exclusions_remove_only_named_values_including_null() {
        let samples = [None, Some(""), Some("alpha"), Some("beta"), Some("other")];
        const T: bool = true;
        const F: bool = false;
        #[rustfmt::skip]
        let cases: &[(&[Option<&str>], [bool; 5])] = &[
            // Excluded values                               NULL  ''  alpha beta other
            (&[],                                            [T,   T,  T,    T,   T]),
            (&[Some("alpha")],                               [T,   T,  F,    T,   T]),
            (&[None],                                        [F,   T,  T,    T,   T]),
            (&[None, Some("alpha")],                         [F,   T,  F,    T,   T]),
            // Input order and duplicates have no effect.
            (&[Some("beta"), Some("alpha"), Some("beta")],   [T,   T,  F,    F,   T]),
            // Excluding these samples does not close the string domain.
            (&[None, Some(""), Some("alpha"), Some("beta")], [F,   F,  F,    F,   T]),
        ];

        for &(excluded, expected) in cases {
            let domain = Domain::excluding_values(excluded.iter().copied());
            assert_selects_each_value_once(&domain, &samples, expected);
        }
        assert!(Domain::<u64>::excluding_values([]).is_all());
    }

    #[test]
    fn predicates_cover_their_domains() {
        use Bound::{Excluded, Included, Unbounded};
        let range = |lower, upper| Some(ValuePredicate::Range { lower, upper });
        let gap = Domain::comparison(Operator::Lt, 3).union(Domain::comparison(Operator::Gt, 5));
        let bounded = Domain::comparison(Operator::GtEq, 1)
            .intersect(Domain::comparison(Operator::Lt, 3))
            .union(
                Domain::comparison(Operator::Gt, 5)
                    .intersect(Domain::comparison(Operator::LtEq, 9)),
            );
        let cases = [
            (Domain::all(), None),
            (Domain::empty(), Some(ValuePredicate::In(vec![]))),
            (
                Domain::values([4, 2, 4]),
                Some(ValuePredicate::In(vec![2, 4])),
            ),
            // Hulls keep each endpoint's inclusiveness and admit the gaps.
            (bounded, range(Included(1), Included(9))),
            (
                Domain::comparison(Operator::Gt, 5).union(Domain::values([2])),
                range(Included(2), Unbounded),
            ),
            (
                Domain::comparison(Operator::Lt, 3).union(Domain::values([7])),
                range(Unbounded, Included(7)),
            ),
            (
                Domain::comparison(Operator::Gt, 5),
                range(Excluded(5), Unbounded),
            ),
            (gap, None),
            (Domain::excluding_values([4]), None),
        ];
        for (domain, expected) in cases {
            let predicate = domain.to_predicate();
            assert_eq!(
                predicate.as_ref().map(Domain::from),
                expected.map(Domain::from),
                "{domain:?}"
            );
            for value in 0..12 {
                assert!(
                    !domain.contains(&value)
                        || predicate.as_ref().is_none_or(|p| p.matches(&value)),
                    "{domain:?} admits {value}"
                );
            }
        }
    }

    #[test]
    fn exclusions_compose_and_resolve_against_a_complete_source_domain() {
        // Union admits a value allowed by either side; intersection requires both.
        // The endpoints exercise exclusions at the unsigned domain's extremes.
        let samples = [0, 1, 2, 3, u64::MAX - 1, u64::MAX];
        let left = Domain::excluding_values([u64::MAX, 2, 0, 2]);
        let right = Domain::excluding_values([1, 2]);
        assert_selects_each_value_once(
            &left.clone().union(right.clone()),
            &samples,
            [true, true, false, true, true, true],
        );
        assert_selects_each_value_once(
            &left.intersect(right),
            &samples,
            [false, false, false, true, true, false],
        );

        // Once the source supplies its complete domain, an exclusion becomes an
        // exact finite candidate set. Excluding an absent value removes nothing.
        let stages = ["finished", "inbox", "paused", "running", "suspended"];
        let candidates =
            Domain::values(stages).intersect(Domain::excluding_values(["running", "not-a-stage"]));
        assert_eq!(
            candidates.into_values(),
            Some(vec!["finished", "inbox", "paused", "suspended"])
        );
        assert_eq!(
            Domain::values(stages)
                .intersect(Domain::excluding_values(stages))
                .into_values(),
            Some(vec![])
        );

        // Invariant: normalization against a complete source domain never emits
        // an unknown value, whether the literal is included or excluded.
        #[rustfmt::skip]
        let cases: &[(&[&str], &[&str], &[&str])] = &[
            // Included                    Excluded                     Remaining candidates
            (&["not-a-stage"],              &[],                         &[]),
            (&["not-a-stage", "running"],   &[],                         &["running"]),
            (&stages,                      &["not-a-stage"],            &stages),
            (&["not-a-stage", "running"],   &["not-a-stage"],            &["running"]),
            (&["not-a-stage", "running"],   &["running"],                &[]),
            (&["not-a-stage", "running"],   &["not-a-stage", "running"], &[]),
        ];
        for &(included, excluded, expected) in cases {
            let candidates = Domain::values(stages)
                .intersect(Domain::values(included.iter().copied()))
                .intersect(Domain::excluding_values(excluded.iter().copied()))
                .into_values();
            assert_eq!(
                candidates.as_deref(),
                Some(expected),
                "including {included:?}, excluding {excluded:?}",
            );
        }

        // Invariant: combining an inclusion with exclusions is set subtraction.
        let included = ["running", "paused"];
        #[rustfmt::skip]
        let cases: &[(&[&str], &[&str])] = &[
            // Excluded              Remaining candidates
            (&["inbox"],             &["paused", "running"]),
            (&["running"],           &["paused"]),
            (&["running", "paused"], &[]),
        ];
        for &(excluded, expected) in cases {
            let candidates = Domain::values(included)
                .intersect(Domain::excluding_values(excluded.iter().copied()))
                .into_values();
            assert_eq!(
                candidates.as_deref(),
                Some(expected),
                "excluding {excluded:?}"
            );
        }
    }

    /// Check both membership and the no-duplicate-candidates interval contract.
    fn assert_selects_each_value_once<T: Ord + Clone + Debug, const N: usize>(
        domain: &Domain<T>,
        samples: &[T; N],
        expected: [bool; N],
    ) {
        assert_eq!(
            samples.each_ref().map(|value| domain.contains(value)),
            expected,
            "membership in {domain:?}"
        );
        for (value, selected) in samples.iter().zip(expected) {
            let matching_intervals = domain.0.iter().filter(|span| span.contains(value)).count();
            assert_eq!(
                matching_intervals,
                usize::from(selected),
                "{value:?} in {domain:?}"
            );
        }
    }

    #[test]
    fn not_in_keeps_unknown_parts_conservative() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("other", DataType::UInt64, false),
        ]);
        // Several IDs can share a partition. Knowing where an equality may match
        // does not tell us which partitions an inequality can safely exclude.
        let partition_for_equality = |op, _: &ScalarValue| {
            Ok(if op == Operator::Eq {
                Domain::values([42u64])
            } else {
                Domain::all()
            })
        };
        let include = logical2physical(
            &col("id").in_list(vec![lit(1u64), lit(2u64)], false),
            &schema,
        );
        let exclude = logical2physical(
            &col("id").in_list(vec![lit(1u64), lit(2u64)], true),
            &schema,
        );
        assert_eq!(
            column_domain(&[include], "id", partition_for_equality)
                .unwrap()
                .into_values(),
            Some(vec![42]),
        );
        assert!(
            column_domain(&[exclude], "id", partition_for_equality)
                .unwrap()
                .is_all()
        );

        // id NOT IN (1, other) still implies id != 1. The unknown member stays
        // residual instead of cancelling the supported inequality or excluding more.
        let filter = logical2physical(
            &col("id").in_list(vec![lit(1u64), col("other")], true),
            &schema,
        );
        assert_selects_each_value_once(
            &unsigned_domain(&[filter], "id").unwrap(),
            &[0, 1, 2],
            [true, false, true],
        );

        // A NULL member, however, proves that the whole NOT IN cannot be TRUE.
        let filter = logical2physical(
            &col("id").in_list(vec![col("other"), lit(ScalarValue::UInt64(None))], true),
            &schema,
        );
        assert_eq!(
            unsigned_domain(&[filter], "id").unwrap().into_values(),
            Some(vec![])
        );
    }

    /// A Boolean column is a condition of its own: SQL TRUE where it holds
    /// `true`, negated where it holds `false`, neither where it is NULL. It
    /// restricts no other column.
    #[test]
    fn boolean_columns_select_their_own_values() {
        let schema = Schema::new(vec![
            Field::new("done", DataType::Boolean, true),
            Field::new("id", DataType::UInt64, false),
        ]);
        let done = |expr: Expr| {
            column_domain(&[logical2physical(&expr, &schema)], "done", |op, value| {
                Ok(comparison_domain::<Option<bool>>(op, value).unwrap_or_else(Domain::all))
            })
            .unwrap()
            .into_values()
        };
        assert_eq!(done(col("done")), Some(vec![Some(true)]));
        assert_eq!(done(!col("done")), Some(vec![Some(false)]));
        assert_eq!(
            done(col("done").or(!col("done"))),
            Some(vec![Some(false), Some(true)])
        );
        assert_eq!(done(col("done").and(!col("done"))), Some(vec![]));
        // The negation of anything but the column says nothing about it.
        assert_eq!(done(!col("done").is_null()), None);
        let id = unsigned_domain(&[logical2physical(&col("done"), &schema)], "id").unwrap();
        assert!(id.is_all());
    }

    #[test]
    fn domains_cover_sql_truth_without_duplicate_ranges() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "partition_key",
            DataType::UInt64,
            false,
        )]));
        let values = [0, 1, 2, 3, 4, 5, 42, u64::MAX - 1, u64::MAX];
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(UInt64Array::from(values.to_vec()))],
        )
        .unwrap();
        let key = col("partition_key");
        let atoms = [
            key.clone().eq(lit(3u64)),
            key.clone().lt(lit(3u64)),
            key.clone().lt_eq(lit(3u64)),
            key.clone().gt(lit(3u64)),
            key.clone().gt_eq(lit(3u64)),
            lit(3u64).lt(key.clone()),
            key.clone().lt(lit(0u64)),
            key.clone().gt(lit(u64::MAX)),
            key.clone()
                .in_list(vec![lit(0u64), lit(3u64), lit(3u64), lit(u64::MAX)], false),
            key.clone().eq(lit(ScalarValue::UInt64(None))),
            key.clone().not_eq(lit(3u64)),
            key.clone()
                .in_list(vec![lit(0u64), lit(3u64), lit(3u64), lit(u64::MAX)], true),
            key.clone()
                .in_list(vec![lit(3u64), lit(ScalarValue::UInt64(None))], true),
            key.clone().in_list(vec![], true),
            key.clone().eq(key), // Unsupported comparisons must conservatively broaden.
        ];
        for left in &atoms {
            for right in &atoms {
                for expr in [
                    left.clone().and(right.clone()),
                    left.clone().or(right.clone()),
                ] {
                    let filter = logical2physical(&expr, &schema);
                    let domain =
                        unsigned_domain(std::slice::from_ref(&filter), "partition_key").unwrap();
                    let ranges: Vec<_> = domain.ranges().collect();
                    assert!(
                        ranges.windows(2).all(|pair| !Span {
                            lower: pair[1].0,
                            upper: pair[0].1,
                        }
                        .valid()),
                        "{expr}: {ranges:?}"
                    );
                    let truth = filter
                        .evaluate(&batch)
                        .unwrap()
                        .into_array(values.len())
                        .unwrap();
                    let truth = truth.as_any().downcast_ref::<BooleanArray>().unwrap();
                    for (row, value) in values.iter().enumerate() {
                        if truth.is_valid(row) && truth.value(row) {
                            assert!(domain.contains(value), "lost {value} for {expr}");
                        }
                    }
                }
            }
        }
        let filter = logical2physical(
            &col("partition_key")
                .gt(lit(2u64))
                .and(col("partition_key").lt_eq(lit(5u64))),
            &schema,
        );
        let domain = unsigned_domain(&[filter], "partition_key").unwrap();
        assert_eq!(
            domain.ranges().collect::<Vec<_>>(),
            [(Bound::Excluded(&2), Bound::Included(&5))]
        );
        assert!(domain.into_values().is_none());
        assert_eq!(Domain::values([3, 1, 3]).into_values(), Some(vec![1, 3]));
        assert_eq!(Domain::<u64>::empty().into_values(), Some(vec![]));
    }
}
