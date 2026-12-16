// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Whatever a policy chooses, the reads `select_access_with` ships are
//! correct: the order contract, the fallback bound and admission hold, and every
//! shipped candidate is one a partition can prepare in its shipped order, so it
//! reads the first one usable on its snapshot, else the first one's own scan.

use datafusion::common::{DFSchema, ScalarValue};
use datafusion::physical_expr::PhysicalSortExpr;
use datafusion::physical_expr::expressions::col as sort_col;
use datafusion::prelude::{SessionContext, col, lit};

use restate_core::test_env::TestCoreEnv;
use restate_partition_store::vqueue_table::CreatedRead;
use restate_storage_query_api::tables::index::EntryStatusByCreated;
use restate_storage_query_api::tables::vqueue_entry_status::VqueueEntryStatus;

use crate::source_registry::SourceRegistry;
use crate::table_providers::ScanPartition;
use crate::tables::vqueue_entry_status::schema::SysVqueueEntryStatusTable;

use super::*;

/// Every eligible candidate, in list order: in the demand's order where its
/// read delivers it, and in none otherwise. It ignores the index-reads switch,
/// which `select_access` keeps whatever the policy says.
struct EveryCandidate;

impl AccessPolicy for EveryCandidate {
    fn choose(&self, candidate: &Candidate, demand: Option<&Demand>) -> Option<IndexUse> {
        let ordered = candidate.order.zip(demand).is_some_and(|(order, demand)| {
            !demand.ordering.is_empty() && order.direction_for(demand).is_some()
        });
        Some(if ordered {
            IndexUse::Demand
        } else {
            IndexUse::Unordered
        })
    }
}

/// Asks every candidate for the demand's order, whether its read delivers it
/// or not.
struct AlwaysOrdered;

impl AccessPolicy for AlwaysOrdered {
    fn choose(&self, _candidate: &Candidate, _demand: Option<&Demand>) -> Option<IndexUse> {
        Some(IndexUse::Demand)
    }
}

/// The creation index of entries, wrongly declared partial: it admits no
/// query.
struct Refused;

impl CompleteIndex for Refused {
    type Index = EntryStatusByCreated;
    type Reader = CreatedRead;

    fn admits(_alternatives: &[<VqueueEntryStatus as SelectionSchema>::Domains]) -> bool {
        false
    }
}

#[restate_core::test]
async fn any_policy_ships_only_correct_reads() {
    let env = TestCoreEnv::create_with_single_node(1, 1).await;
    let mut config = Configuration::default();
    config.common.experimental.set_indexes(true);
    Configuration::set(config);
    let sources = SourceRegistry::local_only(env.metadata);
    let declared = sources.create_declared_source::<SysVqueueEntryStatusTable>();
    // The same list without the stage tables, so that an ordered read comes
    // first; and with a refused entry before it.
    let ordered_first = PartitionSourceDescriptor {
        indexes: declared
            .indexes
            .iter()
            .filter(|index| index.identity() != "vqueue_stages")
            .copied()
            .collect(),
        ..declared.clone()
    };
    let refused_first = PartitionSourceDescriptor {
        indexes: [IndexAccess::<VqueueEntryStatus>::of::<Refused>().declared()]
            .into_iter()
            .chain(ordered_first.indexes.iter().copied())
            .collect(),
        ..declared.clone()
    };

    let arrow = VqueueEntryStatus::arrow_schema();
    let schema = DFSchema::try_from(arrow.as_ref().clone()).unwrap();
    // `WHERE stage = 'running' ORDER BY created_at DESC NULLS LAST LIMIT 5`,
    // reading the entry IDs and deployments, which no index holds.
    let running = SessionContext::new()
        .create_physical_expr(
            col("stage").eq(lit(ScalarValue::Utf8(Some("running".into())))),
            &schema,
        )
        .unwrap();
    let projection = Arc::new(Schema::new(
        ["entry_id", "deployment", "stage", "created_at"]
            .map(|name| arrow.field_with_name(name).unwrap().clone())
            .to_vec(),
    ));
    let newest = |residual: Vec<Arc<dyn PhysicalExpr>>| Demand {
        ordering: vec![PhysicalSortExpr {
            expr: sort_col("created_at", &arrow).unwrap(),
            options: SortOptions {
                descending: true,
                nulls_first: false,
            },
        }],
        fetch: 5,
        residual,
    };
    let page = newest(vec![Arc::clone(&running)]);
    let plan = |policy: &dyn AccessPolicy, source: &PartitionSourceDescriptor, demand: &Demand| {
        match select_access_with(
            policy,
            source,
            Some(&running),
            Some(demand),
            &projection,
            Surroundings::default(),
        ) {
            Ok(Access::Index { candidates, bound }) => (candidates, bound),
            other => panic!("{other:?}"),
        }
    };
    let shown = |(candidates, bound): &(Vec<IndexCandidate>, Option<usize>)| {
        let candidates: Vec<_> = candidates
            .iter()
            .map(|candidate| (candidate.index.to_string(), candidate.ordering.len()))
            .collect();
        (candidates, *bound)
    };
    let listed = |names: &[(&str, usize)], bound| {
        let names: Vec<_> = names
            .iter()
            .map(|&(name, ordered)| (name.to_owned(), ordered))
            .collect();
        (names, bound)
    };
    let (by_status, by_transition, by_creation, stages) = (
        "entry_by_status_created/1",
        "entry_by_status_transitioned/1",
        "entry_by_created/1",
        "vqueue_stages",
    );

    // The order contract, after an unordered first: the stage tables come
    // first, in no order, and every later candidate ships none, the ones read
    // for their order included. Without an order to keep, there is no bound:
    // the plan sorts above the source. The stage tables' second entry is the
    // same read, listed once.
    let unordered = plan(&EveryCandidate, &declared, &page);
    assert_eq!(
        shown(&unordered),
        listed(
            &[
                (stages, 0),
                (by_status, 0),
                (by_transition, 0),
                (by_creation, 0)
            ],
            None
        )
    );
    // After an ordered first, a later candidate is kept only in that order:
    // the transition index, in none, isn't. The bound is the LIMIT, as the
    // source's predicate is every condition below the sort.
    let ordered = plan(&EveryCandidate, &ordered_first, &page);
    assert_eq!(
        shown(&ordered),
        listed(&[(by_status, 1), (by_creation, 1)], Some(5))
    );
    assert!(
        ordered
            .0
            .iter()
            .all(|candidate| candidate.ordering == ordered.0[0].ordering)
    );
    // The rules choose that list for the whole list too.
    assert_eq!(shown(&plan(&RuleBased, &declared, &page)), shown(&ordered));
    // No bound where a condition below the sort isn't the source's: a
    // partition that scans instead couldn't apply it before keeping its rows.
    let filtered = newest(vec![
        Arc::clone(&running),
        SessionContext::new()
            .create_physical_expr(col("deployment").is_null(), &schema)
            .unwrap(),
    ]);
    assert_eq!(plan(&EveryCandidate, &ordered_first, &filtered).1, None);
    // Admission: a candidate that doesn't hold every row the query can return
    // isn't read, whatever the policy says.
    assert_eq!(
        shown(&plan(&EveryCandidate, &refused_first, &page)),
        shown(&ordered)
    );
    // A read asked for the demand's order is one that delivers it: the stage
    // tables and the transition index can't, and aren't read.
    assert_eq!(
        shown(&plan(&AlwaysOrdered, &declared, &page)),
        shown(&ordered)
    );
    // The index-reads switch holds whatever the policy says: with
    // `disable-index-reads`, a policy that reads everything still reads no
    // index that waits for the switch; only the stage tables, which don't.
    let mut config = Configuration::pinned().as_ref().clone();
    config.admin.query_engine.disable_index_reads = true;
    Configuration::set(config);
    assert_eq!(
        shown(&plan(&EveryCandidate, &declared, &page)),
        listed(&[(stages, 0)], None)
    );
    assert!(matches!(
        select_access_with(
            &EveryCandidate,
            &ordered_first,
            Some(&running),
            Some(&page),
            &projection,
            Surroundings::default(),
        ),
        Ok(Access::Scan)
    ));
    let mut config = Configuration::pinned().as_ref().clone();
    config.admin.query_engine.disable_index_reads = false;
    Configuration::set(config);

    // Every shipped candidate prepares on a worker in its shipped order, each
    // with its own scan for a partition where its index isn't usable; an order
    // a read can't deliver fails the read.
    let scanner = Arc::new(SysVqueueEntryStatusTable::create_local_scanner());
    let prepare = |index: &str, ordering: &[SortedColumn]| {
        Arc::clone(&scanner).prepare_read(
            PrimaryRead::Index(IndexRead::new(
                ReString::from(index),
                ordering.to_vec().into(),
            )),
            Arc::clone(&projection),
            Some(Arc::clone(&running)),
            None,
        )
    };
    for candidate in unordered.0.iter().chain(&ordered.0) {
        assert!(scanner.supports_index(&candidate.index));
        prepare(&candidate.index, &candidate.ordering)
            .unwrap_or_else(|error| panic!("{}: {error}", candidate.index));
    }
    assert!(prepare(by_transition, &ordered.0[0].ordering).is_err());
}
