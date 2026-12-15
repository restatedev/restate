// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::ops::ControlFlow;

use restate_storage_api::vqueue_table::{Stage, Status};
use restate_storage_query_api::schema::{RecordProgress, row_written};
use restate_storage_query_api::selection::Selection;
use restate_storage_query_api::tables::stats::scope_stats::{
    ScopeStats as ScopeStatsSchema, ScopeStatsRow,
};
use restate_storage_query_api::{LogicalSchema, PreparedRead, RowSink, SchemaBinding, Table};
use restate_types::vqueues::EffectiveStatus;

use crate::keys::codecs::{EntryKindCodec, ServiceNameCodec, StringCodec};
use crate::stats::macros::define_aggregated_stat;
use crate::{Result, break_on_err};

use super::StageStatusGauge;
use super::binding::{self, GaugeRow};

define_aggregated_stat!(
    /// Key for current counts of scoped entries grouped by scope, limit key,
    /// service, handler, and entry kind.
    ///
    /// The payload orders `scope -> l1 -> l2 -> service_name -> handler -> kind`
    /// within each physical partition, so a scope or a limit-key prefix is a
    /// prefix scan. `l1` and `l2` are the levels of the entry's limit key, NULL
    /// without one; for example, limit key `tenant-a/eu` is `l1 = tenant-a`,
    /// `l2 = eu`. A NULL handler identifies an external state mutation, not a
    /// handler rollup. Unscoped entries do not contribute; callers combine
    /// physical partitions for scope-wide totals.
    table: ScopeStats,
    definition: "scope_stats/2",
    introduced: (1, 8, 2),
    schema: ScopeStatsSchema,
    value: StageStatusGauge,
    key: ScopeStatsKey(
        scope: StringCodec => str,
        l1: Option<StringCodec> => str,
        l2: Option<StringCodec> => str,
        service_name: ServiceNameCodec => str,
        handler: Option<StringCodec> => str,
        kind: EntryKindCodec,
    ),
    orders: &[&[
        restate_storage_query_api::ordering::OrderTerm::Column("scope"),
        restate_storage_query_api::ordering::OrderTerm::Column("l1"),
        restate_storage_query_api::ordering::OrderTerm::Column("l2"),
        restate_storage_query_api::ordering::OrderTerm::Column("service_name"),
        restate_storage_query_api::ordering::OrderTerm::Column("handler"),
    ]],
);

pub enum ScopeStatsBinding {}

impl ScopeStatsBinding {
    fn row(key: ScopeStatsKey) -> ScopeStatsRow {
        ScopeStatsRow {
            scope: key.scope,
            l1: key.l1,
            l2: key.l2,
            service_name: key.service_name.into(),
            handler: key.handler,
            kind: key.kind,
            stage: Stage::Unknown,
            status: EffectiveStatus::new(Stage::Unknown, Status::Unknown),
            num_entries: 0,
        }
    }
}

impl SchemaBinding for ScopeStatsBinding {
    type Schema = ScopeStatsSchema;
    type Table = ScopeStats;
    type Materializer = super::GaugeMaterializer<ScopeStatsRow>;

    fn materialize_next(
        (key, payload): <Self::Table as Table>::Record<'_>,
        state: &mut Self::Materializer,
        emit: &mut impl RowSink<Self::Schema>,
    ) -> Result<RecordProgress> {
        let Some(GaugeRow {
            row,
            stage,
            status,
            count,
            last,
        }) = state.next(|| {
            let Some(counts) = binding::decode::<Self::Table>(payload)? else {
                return Ok(None);
            };
            Ok(Some((Self::row(key.decode_all()?), counts)))
        })?
        else {
            return Ok(RecordProgress::Done);
        };
        row.stage = stage;
        row.status = status;
        row.num_entries = count;
        row_written(emit.append(row))?;
        Ok(if last {
            RecordProgress::Done
        } else {
            RecordProgress::More
        })
    }

    fn prepare(selection: &Selection<Self::Schema>) -> Result<PreparedRead<Self::Table>> {
        binding::prepare::<Self::Table, Self::Schema>(selection)
    }

    fn materialize(
        (key, payload): <Self::Table as Table>::Record<'_>,
        emit: &mut impl for<'a> FnMut(
            <Self::Schema as LogicalSchema>::Row<'a>,
        ) -> ControlFlow<Result<()>>,
    ) -> ControlFlow<Result<()>> {
        let Some(counts) = break_on_err(binding::decode::<Self::Table>(payload))? else {
            return ControlFlow::Continue(());
        };
        let mut row = Self::row(break_on_err(key.decode_all())?);
        for (stage, status, num_entries) in binding::effective_counts(counts) {
            row.stage = stage;
            row.status = status;
            row.num_entries = num_entries;
            emit(&row)?;
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use restate_types::sharding::PartitionId;
    use restate_types::vqueues::EntryKind;

    use crate::keys::header::IndexScope;
    use crate::stats::Stat;

    use super::*;

    const SCOPE: IndexScope = IndexScope {
        partition: PartitionId::MIN,
        index: 64,
    };

    fn encode(key: ScopeStatsKeyRef<'_>) -> Vec<u8> {
        let mut out = Vec::new();
        ScopeStats::encode_key(SCOPE, key, &mut out);
        out
    }

    #[test]
    fn scope_stat_keys_sort_by_scope_then_limit_key_and_prefix_at_field_boundaries() {
        let keys = [
            ("tenant-b", None, None, "svc", Some("run")),
            ("tenant-a", Some("eu"), Some("x"), "svc", Some("run")),
            ("tenant-a", Some("eu"), None, "svc", Some("run")),
            ("tenant-a", None, None, "zeta", Some("run")),
            ("tenant-a", Some("eu"), None, "alpha", Some("run")),
            ("tenant-a", None, None, "alpha", Some("run")),
            ("tenant-a", None, None, "alpha", Some("inc")),
            ("tenant-a", None, None, "alpha", None),
        ];
        let mut encoded = keys.map(|(scope, l1, l2, service, handler)| {
            let key = encode(ScopeStatsKey::borrowed(
                scope,
                l1,
                l2,
                service,
                handler,
                EntryKind::Invocation,
            ));
            (key, (scope, l1, l2, service, handler))
        });
        encoded.sort_by(|(left, _), (right, _)| left.cmp(right));
        assert_eq!(
            encoded.map(|(_, fields)| fields),
            [
                // A state mutation's NULL handler sorts first.
                ("tenant-a", None, None, "alpha", None),
                ("tenant-a", None, None, "alpha", Some("inc")),
                ("tenant-a", None, None, "alpha", Some("run")),
                ("tenant-a", None, None, "zeta", Some("run")),
                ("tenant-a", Some("eu"), None, "alpha", Some("run")),
                ("tenant-a", Some("eu"), None, "svc", Some("run")),
                ("tenant-a", Some("eu"), Some("x"), "svc", Some("run")),
                ("tenant-b", None, None, "svc", Some("run")),
            ]
        );

        let full = encode(ScopeStatsKey::borrowed(
            "tenant-a",
            Some("eu"),
            Some("x"),
            "svc",
            Some("run"),
            EntryKind::Invocation,
        ));
        let decoded = crate::keys::KeyDecoder::<ScopeStatsKey>::from_payload(
            crate::stats::AggregateKeyPrefix::decode(&full).unwrap().2,
        )
        .decode_all()
        .unwrap();
        assert_eq!(
            (
                decoded.scope.as_str(),
                decoded.l1.as_deref(),
                decoded.l2.as_deref(),
                decoded.service_name.as_str(),
                decoded.handler.as_deref(),
                decoded.kind,
            ),
            (
                "tenant-a",
                Some("eu"),
                Some("x"),
                "svc",
                Some("run"),
                EntryKind::Invocation
            )
        );

        let mut prefix = Vec::new();
        for fields in 0..=6 {
            prefix.clear();
            let builder = ScopeStatsKey::prefix(SCOPE, &mut prefix);
            match fields {
                0 => {}
                1 => {
                    builder.scope("tenant-a");
                }
                2 => {
                    builder.scope("tenant-a").l1(Some("eu"));
                }
                3 => {
                    builder.scope("tenant-a").l1(Some("eu")).l2(Some("x"));
                }
                4 => {
                    builder
                        .scope("tenant-a")
                        .l1(Some("eu"))
                        .l2(Some("x"))
                        .service_name("svc");
                }
                5 => {
                    builder
                        .scope("tenant-a")
                        .l1(Some("eu"))
                        .l2(Some("x"))
                        .service_name("svc")
                        .handler(Some("run"));
                }
                _ => {
                    builder
                        .scope("tenant-a")
                        .l1(Some("eu"))
                        .l2(Some("x"))
                        .service_name("svc")
                        .handler(Some("run"))
                        .kind(EntryKind::Invocation);
                }
            }
            assert!(full.starts_with(&prefix));
        }
        assert_eq!(prefix, full);
        // `tenant-a` with no limit key is not a prefix of a key with one, and a
        // NULL handler is not a prefix of a named one.
        let mut no_limit_key = Vec::new();
        ScopeStatsKey::prefix(SCOPE, &mut no_limit_key)
            .scope("tenant-a")
            .l1(None::<&str>);
        assert!(!full.starts_with(&no_limit_key));
        let mut no_handler = Vec::new();
        ScopeStatsKey::prefix(SCOPE, &mut no_handler)
            .scope("tenant-a")
            .l1(Some("eu"))
            .l2(Some("x"))
            .service_name("svc")
            .handler(None::<&str>);
        assert!(!full.starts_with(&no_handler));
    }
}
