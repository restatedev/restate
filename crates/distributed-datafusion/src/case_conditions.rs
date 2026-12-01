// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Conditions on a one-branch `CASE`, such as a view's column that holds a
//! value only for some rows. `sys_vqueues` defines
//!
//! ```sql
//! CASE WHEN es.stage = 'inbox' THEN es.next_at END AS run_at
//! ```
//!
//! so `WHERE run_at <= now()` reaches the table as
//! `CASE WHEN stage = 'inbox' THEN next_at END <= now()`, which no read can
//! narrow by: it visits every row. In a filter, that condition holds exactly
//! where
//!
//! ```sql
//! stage = 'inbox' AND next_at <= now()
//! ```
//!
//! holds: without an `ELSE`, the `CASE` is NULL for every other row, and a
//! filter drops a row whose condition is NULL as it drops one whose condition
//! is false. A read narrows by the second form, here the stage tables' time
//! bound. DataFusion's simplifier doesn't rewrite it, so [`UnfoldCaseConditions`]
//! does, for each condition a filter ANDs, right after DataFusion pushes the
//! filters down; its next pass pushes the unfolded conditions to the read (with
//! DataFusion's default of several optimizer passes; with one, the filter keeps
//! them, unpushed). Only there: under `NOT`, or as an `OR` branch's part, NULL
//! and false differ.
//!
//! Unfolding moves conditions around: the branch's condition now comes first,
//! and DataFusion may skip the rest of a conjunction on the rows a false part
//! drops, where the `CASE` was NULL instead. That could skip an error, such as
//! a division by zero elsewhere in the filter, or reach one the `CASE` guarded,
//! and change which call of a volatile function sees which row. So, as for the
//! conditions a read checks before emitting a row
//! ([`emission`](crate::distributed::emission)), a filter is unfolded only if
//! all of it is pure and can't fail: columns and literals of the types a read
//! compares, comparisons of equal types, boolean logic, null checks, `IN`
//! lists and `BETWEEN`, and `CASE`s of those. The `sys_vqueues` backlog filter
//! is.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, ExprSchema, Result};
use datafusion::logical_expr::expr::{Between, Case, InList};
use datafusion::logical_expr::utils::{conjunction, split_conjunction_owned};
use datafusion::logical_expr::{BinaryExpr, Expr, LogicalPlan, Operator};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use crate::distributed::emission::scalar;

/// Unfolds each condition a filter ANDs on a one-branch `CASE` (module docs).
#[derive(Debug, Default)]
pub(crate) struct UnfoldCaseConditions;

impl UnfoldCaseConditions {
    /// DataFusion's rule this one runs right after.
    pub(crate) const AFTER: &str = "push_down_filter";
}

impl OptimizerRule for UnfoldCaseConditions {
    fn name(&self) -> &str {
        "restate_unfold_case_conditions"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Filter(mut filter) = plan else {
            return Ok(Transformed::no(plan));
        };
        let Some(predicate) = unfold_conditions(&filter.predicate, filter.input.schema()) else {
            return Ok(Transformed::no(LogicalPlan::Filter(filter)));
        };
        filter.predicate = predicate;
        Ok(Transformed::yes(LogicalPlan::Filter(filter)))
    }
}

/// `predicate`, over `schema`, with each condition it ANDs on a one-branch
/// `CASE` unfolded, if any is and all of `predicate` is pure and can't fail. A
/// condition that repeats one already there stays, for DataFusion's
/// simplifier.
fn unfold_conditions(predicate: &Expr, schema: &DFSchema) -> Option<Expr> {
    if safe(predicate, schema) != Some(DataType::Boolean) {
        return None;
    }
    let mut unfolded = false;
    let mut conditions: Vec<Expr> = Vec::new();
    for condition in split_conjunction_owned(predicate.clone()) {
        match unfold(&condition) {
            Some(parts) => {
                unfolded = true;
                conditions.extend(parts);
            }
            None => conditions.push(condition),
        }
    }
    unfolded.then(|| conjunction(conditions).expect("a predicate has a condition"))
}

/// The conditions that hold where `condition`, on a one-branch `CASE`, holds:
/// the branch's condition, and `condition` on its value.
fn unfold(condition: &Expr) -> Option<Vec<Expr>> {
    let (when, unfolded) = match condition {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if comparison(*op) => {
            if let Some((when, then)) = one_branch(left) {
                (
                    when,
                    Expr::BinaryExpr(BinaryExpr::new(Box::new(then), *op, right.clone())),
                )
            } else {
                let (when, then) = one_branch(right)?;
                (
                    when,
                    Expr::BinaryExpr(BinaryExpr::new(left.clone(), *op, Box::new(then))),
                )
            }
        }
        Expr::IsNotNull(value) => {
            let (when, then) = one_branch(value)?;
            (when, then.is_not_null())
        }
        Expr::Between(Between {
            expr,
            negated: false,
            low,
            high,
        }) => {
            let (when, then) = one_branch(expr)?;
            (
                when,
                Expr::Between(Between::new(
                    Box::new(then),
                    false,
                    low.clone(),
                    high.clone(),
                )),
            )
        }
        Expr::InList(InList {
            expr,
            list,
            negated: false,
        }) => {
            let (when, then) = one_branch(expr)?;
            (
                when,
                Expr::InList(InList::new(Box::new(then), list.clone(), false)),
            )
        }
        _ => return None,
    };
    Some(vec![when, unfolded])
}

/// Comparisons that are NULL where an operand is: `IS [NOT] DISTINCT FROM`
/// isn't one.
fn comparison(op: Operator) -> bool {
    matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
    )
}

/// The condition and the value of a `CASE` with one branch and no other value
/// than NULL: it is NULL wherever the condition doesn't hold, and the value
/// where it does.
fn one_branch(expr: &Expr) -> Option<(Expr, Expr)> {
    let Expr::Case(Case {
        expr: base,
        when_then_expr,
        else_expr,
    }) = expr
    else {
        return None;
    };
    let [(when, then)] = when_then_expr.as_slice() else {
        return None;
    };
    if else_expr.as_deref().is_some_and(|value| !null(value)) {
        return None;
    }
    let when = match base {
        Some(base) => base.as_ref().clone().eq(when.as_ref().clone()),
        None => when.as_ref().clone(),
    };
    Some((when, then.as_ref().clone()))
}

fn null(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(value, _) if value.is_null())
}

/// The type of `expr` over `schema`, if it is pure and can't fail on valid
/// input, as the emission checks admit (module docs): columns and literals of
/// [`scalar`] types, comparisons of equal types, boolean logic, null checks,
/// `IN` lists and `BETWEEN` of equal types, and `CASE`s whose parts are such,
/// a NULL branch value of any type.
fn safe(expr: &Expr, schema: &DFSchema) -> Option<DataType> {
    let boolean = |expr: &Expr| safe(expr, schema) == Some(DataType::Boolean);
    match expr {
        Expr::Column(column) => schema
            .field_from_column(column)
            .ok()
            .map(|field| field.data_type().clone())
            .filter(scalar),
        Expr::Literal(value, _) => Some(value.data_type()).filter(scalar),
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            let (left, right) = (safe(left, schema)?, safe(right, schema)?);
            match op {
                op if comparison(*op) => (left == right).then_some(DataType::Boolean),
                Operator::And | Operator::Or => (left == DataType::Boolean
                    && right == DataType::Boolean)
                    .then_some(DataType::Boolean),
                _ => None,
            }
        }
        Expr::Not(value) => boolean(value).then_some(DataType::Boolean),
        Expr::IsNull(value) | Expr::IsNotNull(value) => {
            safe(value, schema).map(|_| DataType::Boolean)
        }
        Expr::InList(InList { expr, list, .. }) => {
            let value = safe(expr, schema)?;
            list.iter()
                .all(|item| safe(item, schema).as_ref() == Some(&value))
                .then_some(DataType::Boolean)
        }
        Expr::Between(Between {
            expr, low, high, ..
        }) => {
            let value = safe(expr, schema)?;
            (safe(low, schema)? == value && safe(high, schema)? == value)
                .then_some(DataType::Boolean)
        }
        Expr::Case(Case {
            expr: base,
            when_then_expr,
            else_expr,
        }) => {
            let base = base.as_deref().map(|base| safe(base, schema));
            let mut value: Option<DataType> = None;
            for (when, then) in when_then_expr {
                match &base {
                    Some(base) => (safe(when, schema) == *base && base.is_some()).then_some(())?,
                    None => boolean(when).then_some(())?,
                }
                if !null(then) {
                    let then = safe(then, schema)?;
                    if value.get_or_insert_with(|| then.clone()) != &then {
                        return None;
                    }
                }
            }
            if let Some(other) = else_expr.as_deref().filter(|other| !null(other)) {
                let other = safe(other, schema)?;
                if value.get_or_insert_with(|| other.clone()) != &other {
                    return None;
                }
            }
            value
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::{
        ColumnarValue, Volatility, case, col, create_udf, lit, not, when,
    };
    use datafusion::prelude::cast;

    use super::*;

    /// Each condition a filter ANDs on a one-branch `CASE` unfolds into the
    /// branch's condition and itself on the branch's value, on either side of
    /// a comparison, for a simple `CASE` too, if the whole filter is pure and
    /// can't fail. Every other filter stays as it is, so it keeps the same
    /// rows, fails where it failed, and calls its functions in the same order.
    #[test]
    fn one_branch_case_conditions_unfold() {
        let schema = DFSchema::try_from(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("stage", DataType::Utf8, false),
            Field::new("next_at", DataType::Int64, true),
            Field::new("p", DataType::Boolean, true),
            Field::new("denom", DataType::Int64, false),
        ]))
        .unwrap();
        let run_at = || {
            when(col("stage").eq(lit("inbox")), col("next_at"))
                .end()
                .unwrap()
        };
        let inbox = || col("stage").eq(lit("inbox"));
        let five = || lit(5i64);
        let unfolded = |predicate: Expr| unfold_conditions(&predicate, &schema);
        let and = |conditions: Vec<Expr>| conjunction(conditions).unwrap();

        assert_eq!(
            unfolded(run_at().lt_eq(five()).and(inbox())),
            Some(and(vec![inbox(), col("next_at").lt_eq(five()), inbox()])),
            "a repeated condition stays, for DataFusion's simplifier"
        );
        assert_eq!(
            unfolded(five().gt(run_at())),
            Some(and(vec![inbox(), five().gt(col("next_at"))]))
        );
        assert_eq!(
            unfolded(
                case(col("stage"))
                    .when(lit("inbox"), col("next_at"))
                    .otherwise(lit(ScalarValue::Int64(None)))
                    .unwrap()
                    .between(lit(1i64), five())
            ),
            Some(and(vec![
                inbox(),
                col("next_at").between(lit(1i64), five())
            ]))
        );
        assert_eq!(
            unfolded(run_at().in_list(vec![lit(1i64), five()], false)),
            Some(and(vec![
                inbox(),
                col("next_at").in_list(vec![lit(1i64), five()], false)
            ]))
        );
        assert_eq!(
            unfolded(run_at().is_not_null()),
            Some(and(vec![inbox(), col("next_at").is_not_null()]))
        );

        // Where NULL and false differ, or the CASE has another value.
        let two_branches = when(inbox(), col("next_at"))
            .when(col("stage").eq(lit("paused")), col("next_at"))
            .end()
            .unwrap();
        let with_else = when(inbox(), col("next_at")).otherwise(lit(0i64)).unwrap();
        // Where some of the filter isn't pure or could fail: a volatile
        // function whose calls unfolding would reorder, a division whose error
        // a false branch condition would skip, here or in a later condition, a
        // cast, a comparison across types.
        let flip = create_udf(
            "flip",
            vec![DataType::Int64],
            DataType::Boolean,
            Volatility::Volatile,
            Arc::new(|_| Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))),
        );
        let flip = || flip.call(vec![col("id")]);
        let guarded = when(col("p"), col("denom")).end().unwrap();
        for kept in [
            not(run_at().lt_eq(five())),
            run_at().lt_eq(five()).or(col("next_at").is_null()),
            run_at().is_null(),
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(run_at()),
                Operator::IsNotDistinctFrom,
                Box::new(five()),
            )),
            run_at().in_list(vec![five()], true),
            two_branches.lt_eq(five()),
            with_else.lt_eq(five()),
            flip().eq(when(flip(), col("p")).end().unwrap()),
            guarded.clone().gt(lit(10i64) / col("denom")),
            guarded
                .gt(lit(0i64))
                .and((lit(10i64) / col("denom")).gt(lit(0i64))),
            cast(run_at(), DataType::Int32).gt_eq(lit(5i32)),
            run_at().lt_eq(lit(5i32)),
        ] {
            assert_eq!(unfolded(kept.clone()), None, "{kept}");
        }
    }
}
