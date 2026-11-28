// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! What a row in each lane of a status index shows in a table's columns: the
//! **lane images** a view names in its `lanes { … }` block, and the lane rule
//! that applies them ([`LaneView`](super::LaneView)).
//!
//! A lane is a stored stage and status ([`Lane`]). Each image is a plain
//! function of the lane over the shared mapping of
//! [`EffectiveStatus`]: it returns the one value a row in the lane shows in its
//! column, or, for a pair no code path writes, which makes the `unknown`
//! sentinel, any of the values the row's own record may hold ([`Shows`]).
//!
//! | lane                    | `stage`  | `effective_status`, an entry's `status` | an invocation's `status` | `completion_result` | `completed` |
//! |-------------------------|----------|-----------------------------------------|--------------------------|---------------------|-------------|
//! | (inbox, started)        | inbox    | ready                                   | invoked                  | NULL                | false       |
//! | (finished, failed)      | finished | failed                                  | completed                | failure             | true        |
//! | (finished, new)         | finished | the sentinel, shown as NULL             | any of: completed        | any of: success, failure | true   |
//! | (inbox, succeeded)      | inbox    | the sentinel, shown as NULL             | any of: inboxed, scheduled, invoked, suspended, paused | NULL | false |

use strum::VariantArray;

use restate_storage_api::vqueue_table::{Stage, Status};
use restate_types::vqueues::EffectiveStatus;
use restate_util_string::ReString;

use crate::selection::{SelectionValue, ValuePredicate};

/// A lane of the status indexes: a stored stage and status.
pub type Lane = (Stage, Status);

/// Every lane a key can hold: each stage a query can name ([`Stage::VALUES`])
/// with each stored status, the `unknown` sentinel's included.
pub fn all() -> impl Iterator<Item = Lane> {
    Stage::VALUES
        .into_iter()
        .flat_map(|stage| Status::VARIANTS.iter().map(move |status| (stage, *status)))
}

/// Whether a lane's stored pair makes an effective status: every lane but the
/// `unknown` sentinel's.
pub fn makes_value((stage, status): Lane) -> bool {
    EffectiveStatus::new(stage, status).name().is_some()
}

/// What a row in one lane shows in one column.
#[derive(Debug, Clone, Copy)]
pub enum Shows<T: 'static> {
    /// This value, in every row of the lane.
    One(T),
    /// Any of these values, depending on the row's own record: the lanes of the
    /// `unknown` sentinel, whose rows show what their records store.
    AnyOf(&'static [T]),
}

impl<T> Shows<T> {
    /// Whether every row in the lane shows the same value.
    pub const fn is_one(&self) -> bool {
        matches!(self, Self::One(_))
    }
}

/// The stage: a lane shows its own.
pub fn stage((stage, _): Lane) -> Shows<Stage> {
    Shows::One(stage)
}

/// The effective status, which is also an entry's `status`: the value the stored
/// pair makes, or the `unknown` sentinel, which no condition names.
pub fn effective_status((stage, status): Lane) -> Shows<EffectiveStatus> {
    Shows::One(EffectiveStatus::new(stage, status))
}

/// An invocation's `status`: the one its effective status tells
/// ([`EffectiveStatus::invocation_status`]). For the sentinel the invocation
/// shows its stored status: `completed` when finished, any other status
/// elsewhere.
pub fn invocation_status(lane: Lane) -> Shows<ReString> {
    const COMPLETED: &[ReString] = &[ReString::from_static("completed")];
    const UNFINISHED: &[ReString] = &[
        ReString::from_static("inboxed"),
        ReString::from_static("scheduled"),
        ReString::from_static("invoked"),
        ReString::from_static("suspended"),
        ReString::from_static("paused"),
    ];
    match EffectiveStatus::new(lane.0, lane.1).invocation_status() {
        Some(status) => Shows::One(ReString::from_static(status)),
        None if lane.0 == Stage::Finished => Shows::AnyOf(COMPLETED),
        None => Shows::AnyOf(UNFINISHED),
    }
}

/// An invocation's `completion_result`: the one its effective status tells
/// ([`EffectiveStatus::completion_result`]). For the sentinel the invocation
/// shows its stored result: either one when finished, none elsewhere.
pub fn completion_result(lane: Lane) -> Shows<Option<ReString>> {
    const RESULTS: &[Option<ReString>] = &[
        Some(ReString::from_static("success")),
        Some(ReString::from_static("failure")),
    ];
    let effective = EffectiveStatus::new(lane.0, lane.1);
    match effective.invocation_status() {
        Some(_) => Shows::One(effective.completion_result().map(ReString::from_static)),
        None if lane.0 == Stage::Finished => Shows::AnyOf(RESULTS),
        None => Shows::One(None),
    }
}

/// Whether an invocation `completed`: whether its `status` is `completed`
/// ([`invocation_status`]), which is so exactly in Finished, the sentinel's
/// lanes included. Every row in a lane shows the same value, never NULL.
pub fn completed((stage, _): Lane) -> Shows<bool> {
    Shows::One(stage == Stage::Finished)
}

/// The conditions on a lane column that restrict its lanes: each of
/// `predicates` but those every value of the column's domain satisfies, where
/// the column has a finite one ([`SelectionValue::finite_strings`]).
pub fn conditions<'a, T>(
    predicates: impl Iterator<Item = &'a ValuePredicate<T>>,
) -> Vec<ValuePredicate<T>>
where
    T: SelectionValue + PartialOrd + Clone + 'a,
{
    predicates
        .filter(|condition| {
            !T::finite_strings()
                .is_some_and(|mut values| values.all(|(_, value)| condition.matches(&value)))
        })
        .cloned()
        .collect()
}

/// Whether some value a lane shows satisfies every one of `conditions`.
pub fn admits<T: PartialOrd>(conditions: &[ValuePredicate<T>], shows: Shows<T>) -> bool {
    let satisfies = |value: &T| conditions.iter().all(|condition| condition.matches(value));
    match shows {
        Shows::One(value) => satisfies(&value),
        Shows::AnyOf(values) => values.iter().any(satisfies),
    }
}
