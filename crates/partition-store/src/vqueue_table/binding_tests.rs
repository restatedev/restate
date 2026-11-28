// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The checks of the index contract that the build can't make
//! (`crate::index::binding`), run on the bindings this binary declares, and on a
//! wrong declaration each of them must reject: a binding older than its
//! definition, an hour bucket read by the minute, and a reference assembled from
//! another partition key than its queue's.
//!
//! The columns a view declares stored or given are checked where the rows are
//! written, in distributed-datafusion, with its row writers: there the
//! metadata declared stored, the statistics declared to hold the deployment,
//! and a reference declared to give it, fail.

use std::cmp::Reverse;
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::ops::{ControlFlow, RangeInclusive};
use std::sync::Arc;

use bilrost::OwnedMessage;
use rocksdb::ReadOptions;
use tokio_util::sync::CancellationToken;
use zerocopy::IntoBytes;

use restate_clock::time::MillisSinceEpoch;
use restate_clock::{RoughTimestamp, UniqueTimestamp};
use restate_rocksdb::RocksDbManager;
use restate_storage_api::vqueue_table::stats::EntryStatistics;
use restate_storage_api::vqueue_table::{
    EntryContext, EntryKey, EntryMetadata, EntryStateRef, EntryStatusHeader, EntryValue,
    ReadVQueueTable, Stage, Status,
};
use restate_storage_query_api::SchemaBinding;
use restate_storage_query_api::selection::{Selection, ValuePredicate};
use restate_storage_query_api::tables::index::{
    EntryByQueue, EntryByQueueClause, EntryStatusByCreated,
};
use restate_types::SemanticRestateVersion;
use restate_types::config::Configuration;
use restate_types::identifiers::{CanonicalEntryId, PartitionId, PartitionKey};
use restate_types::partitions::Partition;
use restate_types::sharding::KeyRange;
use restate_types::vqueues::{EntryId, EntryKind, EntryTargetRef, HandlerRef, Seq, VQueueId};

use crate::index::{RegisteredIndex, Role, TimeBucket, ViewBinding, complete_index_scope};
use crate::keys::codecs::{
    CanonicalEntryIdCodec, EntryIdCodec, RestateEpochMillisCodec, ReverseBoolCodec,
    ReverseRoughTimestampCodec, ReverseUniqueTimestampCodec, SeqCodec, ServiceNameCodec,
    VQueueIdSuffixCodec,
};
use crate::keys::{IndexKeyPrefix, KeyDecode, KeyDecoder, KeyKind, OrderedFieldCodec};
use crate::registry::INDEX_DEFINITIONS;
use crate::table::navigate;
use crate::walk::engine;
use crate::{PartitionStore, PartitionStoreManager};

use super::inbox::{encode_stage_key, stage_key_kind};
use super::stage_index::decode_stage_key;
use super::test_changes::Change;
use super::{
    AssembledReference, EntryByCreated, EntryByCreatedKey, HOUR, InboxIndexBinding, STAGE_TABLES,
    StageReference, hour_bucket,
};

/// Each codec of the two bindings says it sorts descending exactly when its
/// bytes put the larger of two values first.
#[test]
fn codecs_sort_as_they_declare() {
    let at = |millis| UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(millis)).unwrap();
    let canonical = |partition_key| {
        EntryId::new(EntryKind::Invocation, [1; 16])
            .to_base_id(partition_key)
            .canonicalize(Seq::new(1))
    };
    let entry = |byte| EntryId::new(EntryKind::Invocation, [byte; 16]);

    // `entry_by_created/1`
    assert!(sorts_as_declared::<ReverseRoughTimestampCodec>(
        &Reverse(RoughTimestamp::new(10)),
        &Reverse(RoughTimestamp::new(20)),
    ));
    assert!(sorts_as_declared::<ServiceNameCodec>("Other", "Utils"));
    assert!(sorts_as_declared::<ReverseUniqueTimestampCodec>(
        &Reverse(at(1_744_010_000_000)),
        &Reverse(at(1_744_010_000_001)),
    ));
    assert!(sorts_as_declared::<CanonicalEntryIdCodec>(
        &canonical(1),
        &canonical(2)
    ));
    // The stage tables
    assert!(sorts_as_declared::<VQueueIdSuffixCodec>(&[1; 17], &[2; 17]));
    assert!(sorts_as_declared::<ReverseBoolCodec>(false, true));
    assert!(sorts_as_declared::<RestateEpochMillisCodec>(1_000, 2_000));
    assert!(sorts_as_declared::<SeqCodec>(&Seq::new(1), &Seq::new(2)));
    assert!(sorts_as_declared::<EntryIdCodec>(&entry(1), &entry(2)));
}

/// The version, bucket and reference checks pass the bindings this binary
/// declares and fail a wrong declaration of each.
#[test]
fn bindings_pass_their_checks_and_wrong_ones_fail() {
    assert_eq!(check_binding::<EntryStatusByCreated>(), Ok(()));
    assert_eq!(check_binding::<EntryByQueue>(), Ok(()));
    assert_eq!(check_reference::<StageReference>(), Ok(()));

    // `entry_by_created/1` read for entries by a release before it existed.
    let too_old = check_version(
        EntryByCreated::DEFINITION,
        &SemanticRestateVersion::new(1, 8, 1),
    );
    assert_eq!(
        too_old,
        Err("entry_by_created/1 read from v1.8.1, before the definition's v1.8.2".to_owned())
    );
    assert!(check_version("entry_by_created/2", &EntryByCreated::INTRODUCED).is_err());

    // Written by the hour, read by the minute.
    let by_minute = TimeBucket {
        write: hour_bucket,
        read: minutes_between,
    };
    let error = check_bucket(by_minute).unwrap_err();
    assert!(error.contains("a read of"), "{error}");

    // The stage tables' reference, assembled with the partition key the entry's
    // ID was minted in, which differs from its queue's in the samples.
    let error = check_reference::<MintedPartitionKey>().unwrap_err();
    assert!(error.contains("its entry status has"), "{error}");
}

/// After each kind of change, each record of the two indexes names an entry
/// status: a stage record one in its stage, with its queue, lock, run time and
/// sequence number; an `entry_by_created/1` key the status's incarnation, with
/// its creation time and that time's hour. One record per status.
#[restate_core::test]
async fn index_records_name_their_entry_statuses() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    let mut config = Configuration::default();
    config.common.experimental.set_indexes(true);
    store.mark_fully_migrated_to_vqueues().await;
    store
        .verify_and_run_migrations(CancellationToken::new(), &config)
        .await
        .unwrap();
    engine::run_all(&mut store, 3).await.unwrap();

    for change in Change::ALL {
        change.apply(&mut store).await;
        let created = check_created_keys(&mut store).await;
        let stages = check_stage_records(&mut store).await;
        assert_eq!((created, stages), (Ok(()), Ok(())), "{change:?}");
    }
}

// The checks, as a binding's declaration would generate them.

/// The checks binding `B` needs beyond the build's: its version, and its
/// buckets.
fn check_binding<B: ViewBinding>() -> Result<(), String> {
    check_version(B::DEFINITION, &B::INTRODUCED)?;
    for (tag, role) in B::ROLES {
        if let Role::Bucket(_, bucket, _) = role {
            check_bucket(*bucket).map_err(|error| format!("{tag}: {error}"))?;
        }
    }
    Ok(())
}

/// A view is read from a release that maintains its definition: never older
/// than the definition's own.
fn check_version(definition: &str, introduced: &SemanticRestateVersion) -> Result<(), String> {
    match INDEX_DEFINITIONS
        .iter()
        .find(|registered| registered.name == definition)
    {
        Some(registered) if *introduced < registered.introduced => Err(format!(
            "{definition} read from v{introduced}, before the definition's v{}",
            registered.introduced
        )),
        Some(_) => Ok(()),
        None if definition == STAGE_TABLES => Ok(()),
        None => Err(format!("{definition}: not a definition of this binary")),
    }
}

/// Every time's bucket, as a write stores it, is among the buckets a read
/// takes for each interval that holds the time.
fn check_bucket(bucket: TimeBucket) -> Result<(), String> {
    const MINUTE: u64 = 60_000;
    const HOUR_MILLIS: u64 = 60 * MINUTE;
    // The start of an hour.
    let hour = 1_744_009_200_000;
    for offset in [0, 1, 999, 1_000, 30 * MINUTE + 15_500, HOUR_MILLIS - 1] {
        let millis = MillisSinceEpoch::new(hour + offset);
        let written = (bucket.write)(UniqueTimestamp::try_from_unix_millis(millis).unwrap());
        let shifted =
            |delta: i64| MillisSinceEpoch::new(millis.as_u64().saturating_add_signed(delta));
        for (lower, upper) in [
            (Included(millis), Included(millis)),
            (Included(shifted(-(MINUTE as i64))), Included(millis)),
            (Included(millis), Included(shifted(HOUR_MILLIS as i64))),
            (Excluded(shifted(-1)), Unbounded),
            (Unbounded, Excluded(shifted(1))),
            (
                Included(shifted(-2 * HOUR_MILLIS as i64)),
                Included(shifted(2 * HOUR_MILLIS as i64)),
            ),
        ] {
            let read = (bucket.read)(lower.as_ref(), upper.as_ref());
            if !read.as_ref().is_some_and(|read| read.contains(&written)) {
                return Err(format!(
                    "{millis:?} is written to the bucket {written:?}, but a read of \
                     {lower:?}..{upper:?} takes {read:?}"
                ));
            }
        }
    }
    Ok(())
}

/// The reference `R` assembles from a stage key is the one the entry status
/// table gives its entry and the one the stage tables' rows show, it takes
/// apart into the key's parts, and a condition on it navigates to exactly its
/// key.
fn check_reference<R: AssembledReference>() -> Result<(), String> {
    let samples = stage_samples();
    let mut keys: Vec<_> = samples
        .iter()
        .map(|sample| encode_stage_key(Stage::Inbox, &sample.queue, &sample.key))
        .collect();
    keys.sort_unstable();
    for sample in &samples {
        let key = encode_stage_key(Stage::Inbox, &sample.queue, &sample.key);
        let (queue, _, _, seq, entry_id) =
            decode_stage_key(&key, KeyKind::VQueueInboxStage).map_err(|error| error.to_string())?;
        let assembled = R::assemble(&queue, seq, entry_id);

        let (target, value) = (sample.target(), sample.value());
        let context = EntryContext {
            qid: &sample.queue,
            target: &target,
        };
        let entry = EntryStateRef::from_value(Stage::Inbox, &sample.key, &value)
            .base_entry_id(&context)
            .canonicalize(sample.key.seq());
        if assembled != entry {
            return Err(format!(
                "assembled {assembled}, but its entry status has {entry}"
            ));
        }
        let mut shown = None;
        let _ =
            InboxIndexBinding::materialize((KeyDecoder::from_payload(&key), &[][..]), &mut |row| {
                shown = Some(row.canonical_id);
                ControlFlow::Continue(())
            });
        if shown != Some(assembled) {
            return Err(format!(
                "assembled {assembled}, but the row shows {shown:?}"
            ));
        }
        if R::parts(&assembled) != (queue.partition_key(), seq, entry_id) {
            return Err(format!(
                "{assembled} doesn't take apart into its key's parts"
            ));
        }
        let selection = Selection::All.and(EntryByQueueClause::CanonicalId(ValuePredicate::Equal(
            assembled,
        )));
        let prepared = InboxIndexBinding::prepare(&selection).map_err(|error| error.to_string())?;
        let (found, _) = navigate(Arc::clone(prepared.request()), KeyRange::FULL, &keys);
        let position = keys.iter().position(|stored| *stored == key);
        if found != Vec::from_iter(position) {
            return Err(format!(
                "{assembled} navigates to keys {found:?}, not {position:?}"
            ));
        }
    }
    Ok(())
}

/// Each stage record names an entry status in its stage, with its queue, lock,
/// run time and sequence number; one record per status.
async fn check_stage_records(store: &mut PartitionStore) -> Result<(), String> {
    let mut records = 0;
    for stage in [
        Stage::Inbox,
        Stage::Running,
        Stage::Suspended,
        Stage::Paused,
        Stage::Finished,
    ] {
        let kind = stage_key_kind(stage);
        for (key, value) in records_of(store, kind.as_bytes()) {
            records += 1;
            let (queue, has_lock, run_at, seq, entry_id) =
                decode_stage_key(&key, kind).map_err(|error| error.to_string())?;
            // The value decodes; distributed-datafusion checks the columns it
            // holds against the status's, as its rows show them.
            EntryValue::decode(value.as_slice()).map_err(|error| error.to_string())?;
            let reference = StageReference::assemble(&queue, seq, entry_id);
            let status = store
                .transaction()
                .get_vqueue_entry_status(&reference.to_base_entry_id())
                .await
                .unwrap()
                .ok_or_else(|| format!("{reference}: a stage record without an entry status"))?;
            if (status.stage(), status.vqueue_id(), status.has_lock()) != (stage, &queue, has_lock)
                || (status.next_run_at(), status.seq()) != (run_at, seq)
            {
                return Err(format!("{reference}: the stage key isn't its status's"));
            }
        }
    }
    let statuses = records_of(store, KeyKind::VQueueEntryStatus.as_bytes()).len();
    if records != statuses {
        return Err(format!(
            "{records} stage records for {statuses} entry statuses"
        ));
    }
    Ok(())
}

/// Each `entry_by_created/1` key names an entry status of its incarnation,
/// holds its creation time and buckets it as [`HOUR`] does; one key per status.
async fn check_created_keys(store: &mut PartitionStore) -> Result<(), String> {
    let scope = complete_index_scope::<EntryByCreated>(store);
    let prefix = IndexKeyPrefix::new(scope.partition, scope.index);
    let keys = records_of(store, prefix.as_bytes());
    for (key, _) in &keys {
        let key = EntryByCreatedKey::decode(&mut &key[IndexKeyPrefix::SERIALIZED_LENGTH..])
            .map_err(|error| error.to_string())?;
        let reference = key.canonical_id;
        let status = store
            .transaction()
            .get_vqueue_entry_status(&reference.to_base_entry_id())
            .await
            .unwrap()
            .ok_or_else(|| format!("{reference}: a key without an entry status"))?;
        if status.canonical_entry_id() != reference {
            return Err(format!(
                "{reference}: its entry status is another incarnation"
            ));
        }
        if status.stats().created_at != key.created_at.0 {
            return Err(format!(
                "{reference}: the key's created_at isn't its status's"
            ));
        }
        if (HOUR.write)(key.created_at.0) != key.created_hour.0 {
            return Err(format!(
                "{reference}: the key's hour isn't its creation time's"
            ));
        }
    }
    let statuses = records_of(store, KeyKind::VQueueEntryStatus.as_bytes()).len();
    if keys.len() != statuses {
        return Err(format!("{} keys for {statuses} entry statuses", keys.len()));
    }
    Ok(())
}

// The wrong declarations.

/// The minutes, oldest to newest, of an interval's ends: a bucket read by the
/// minute.
fn minutes_between(
    lower: Bound<&MillisSinceEpoch>,
    upper: Bound<&MillisSinceEpoch>,
) -> Option<RangeInclusive<RoughTimestamp>> {
    let first = match lower {
        Included(millis) => millis.as_u64(),
        Excluded(millis) => millis.as_u64() + 1,
        Unbounded => 0,
    };
    let last = match upper {
        Included(millis) => millis.as_u64(),
        Excluded(millis) => millis.as_u64() - 1,
        Unbounded => u64::MAX,
    };
    let minute = |millis: u64| {
        RoughTimestamp::from_unix_millis_clamped(MillisSinceEpoch::new(millis - millis % 60_000))
    };
    (first <= last).then(|| minute(first)..=minute(last))
}

/// The stage tables' reference assembled with the partition key its entry's ID
/// was minted in, instead of its queue's. A stage key doesn't hold it, so this
/// test binding looks it up in the samples.
enum MintedPartitionKey {}

impl AssembledReference for MintedPartitionKey {
    fn assemble(_queue: &VQueueId, sequence_number: Seq, entry_id: EntryId) -> CanonicalEntryId {
        let minted_in = stage_samples()
            .into_iter()
            .find(|sample| *sample.key.entry_id() == entry_id)
            .unwrap()
            .minted_in;
        entry_id.to_base_id(minted_in).canonicalize(sequence_number)
    }

    fn parts(reference: &CanonicalEntryId) -> (PartitionKey, Seq, EntryId) {
        StageReference::parts(reference)
    }
}

// Samples and helpers.

/// Whether codec `C`'s bytes put `low` first exactly when it says it sorts
/// ascending, for two values in their column's order, `low` before `high`.
fn sorts_as_declared<C: OrderedFieldCodec>(low: C::Ref<'_>, high: C::Ref<'_>) -> bool {
    let (mut low_bytes, mut high_bytes) = (Vec::new(), Vec::new());
    C::encode_ref(low, &mut low_bytes);
    C::encode_ref(high, &mut high_bytes);
    (low_bytes < high_bytes) != C::DESCENDING
}

/// An entry in its queue, with the partition key its ID was minted in: a stage
/// key holds neither that nor any partition key but its queue's.
struct StageSample {
    queue: VQueueId,
    key: EntryKey,
    minted_in: PartitionKey,
}

impl StageSample {
    fn target(&self) -> EntryTargetRef<'static> {
        match self.key.kind() {
            EntryKind::StateMutation => EntryTargetRef::VirtualObject {
                scope: None,
                service: "Counter",
                key: "k",
                handler: HandlerRef::StateMutation,
            },
            _ => EntryTargetRef::Service {
                scope: None,
                service: "Utils",
                handler: "run",
            },
        }
    }

    fn value(&self) -> EntryValue {
        let created =
            UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(1_744_010_000_000))
                .unwrap();
        EntryValue {
            status: Status::New,
            metadata: EntryMetadata::default(),
            stats: EntryStatistics::new(created, self.key.run_at()),
        }
    }
}

/// Invocations and state mutations in queues of two partitions.
fn stage_samples() -> Vec<StageSample> {
    let queues = [VQueueId::custom(7, "q"), VQueueId::custom(9, "other")];
    let mut samples = Vec::new();
    for (index, queue) in queues.into_iter().enumerate() {
        for (byte, kind) in [
            (0x11, EntryKind::Invocation),
            (0x22, EntryKind::StateMutation),
        ] {
            let byte = byte + index as u8;
            samples.push(StageSample {
                minted_in: queue.partition_key() + 1_000,
                key: EntryKey::new(
                    false,
                    RoughTimestamp::new(100),
                    u64::from(byte),
                    EntryId::new(kind, [byte; 16]),
                ),
                queue: queue.clone(),
            });
        }
    }
    samples
}

/// The keys and values under `prefix` in this partition's store, in storage
/// order.
fn records_of(store: &PartitionStore, prefix: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    let db = store.partition_db();
    let mut options = ReadOptions::default();
    options.set_total_order_seek(true);
    options.set_iterate_range(rocksdb::PrefixRange(prefix));
    let mut it = db
        .rocksdb()
        .inner()
        .as_raw_db()
        .raw_iterator_cf_opt(db.cf_handle(), options);
    it.seek_to_first();
    let mut records = Vec::new();
    while let Some(key) = it.key() {
        records.push((key.to_vec(), it.value().unwrap().to_vec()));
        it.next();
    }
    it.status().unwrap();
    records
}

/// Each binding the declarations generate states the roles, value and order its
/// declaration lists, and passes the checks the build can't make. The build
/// checks the roles against the key and the view, but no longer against a
/// second, hand-written statement of the same facts: a regression of the
/// generated bindings shows here.
#[test]
fn generated_bindings_state_their_declarations() {
    use restate_storage_query_api::schema::index::Direction::{self, Asc, Desc};
    use restate_storage_query_api::tables::index::{
        EntryByCreated as InvocationsByCreation, EntryByStatusCreated as InvocationsByStatus,
        EntryStatusByStatusCreated, EntryStatusByStatusTransitioned,
    };

    use crate::index::PrepareLaneSelection;
    use crate::keys::FieldCodec;
    use crate::keys::codecs::{StageRankCodec, StatusCodec};

    use super::{EntryByStatusCreatedKey, EntryByStatusTransitionedKey};

    type Facts = (
        &'static str,
        String,
        bool,
        Vec<(&'static str, &'static str, Option<Direction>)>,
        &'static [&'static str],
        Option<(&'static str, Direction)>,
    );
    fn facts<B: ViewBinding>() -> Facts {
        let role = |role: &Role| match role {
            Role::Lane(_) => "lane",
            Role::Bucket(..) => "bucket",
            Role::Run(_) => "run",
            Role::Plain(_) => "plain",
            Role::Ref => "ref",
        };
        let roles = B::ROLES
            .iter()
            .map(|(tag, field)| (*tag, role(field), field.direction()))
            .collect();
        (
            B::DEFINITION,
            B::INTRODUCED.to_string(),
            B::GATED,
            roles,
            B::VALUE,
            B::DELIVERS,
        )
    }

    let checks = [
        check_binding::<InvocationsByCreation>(),
        check_binding::<EntryStatusByCreated>(),
        check_binding::<InvocationsByStatus>(),
        check_binding::<EntryStatusByStatusCreated>(),
        check_binding::<EntryStatusByStatusTransitioned>(),
        check_binding::<EntryByQueue>(),
    ];
    assert!(checks.iter().all(Result::is_ok), "{checks:?}");

    let by_created = facts::<EntryStatusByCreated>();
    assert_eq!(
        by_created,
        (
            "entry_by_created/1",
            "1.8.2".to_owned(),
            true,
            vec![
                ("created_hour", "bucket", Some(Desc)),
                ("target_service_name", "run", Some(Asc)),
                ("created_at", "plain", Some(Desc)),
                ("canonical_id", "ref", None),
            ],
            &["handler", "scope"][..],
            Some(("created_at", Desc)),
        )
    );
    // One definition, one statement of its storage, whichever view it serves.
    assert_eq!(facts::<InvocationsByCreation>(), by_created);
    let by_status = facts::<EntryStatusByStatusCreated>();
    assert_eq!(facts::<InvocationsByStatus>(), by_status);
    assert_eq!(
        by_status.3[..2],
        [("stage", "lane", Some(Asc)), ("status", "lane", Some(Asc))]
    );
    assert_eq!(by_status.3[2..], by_created.3);
    let transitioned = facts::<EntryStatusByStatusTransitioned>();
    assert_eq!(transitioned.0, "entry_by_status_transitioned/1");
    assert_eq!(transitioned.3[2].0, "transitioned_hour");
    assert_eq!(transitioned.5, Some(("transitioned_at", Desc)));
    // Each bucket names its source, which the build checks against the column
    // each view buckets.
    fn sources<B: ViewBinding>() -> Vec<&'static str> {
        B::ROLES
            .iter()
            .filter_map(|(_, role)| match role {
                Role::Bucket(.., source) => Some(*source),
                _ => None,
            })
            .collect()
    }
    for created in [
        sources::<InvocationsByCreation>(),
        sources::<EntryStatusByCreated>(),
        sources::<InvocationsByStatus>(),
        sources::<EntryStatusByStatusCreated>(),
    ] {
        assert_eq!(created, ["created_at"]);
    }
    assert_eq!(
        sources::<EntryStatusByStatusTransitioned>(),
        ["transitioned_at"]
    );
    assert!(sources::<EntryByQueue>().is_empty());
    assert_eq!(
        facts::<EntryByQueue>(),
        (
            STAGE_TABLES,
            "1.8.2".to_owned(),
            false,
            vec![
                ("vqueue_id", "plain", Some(Asc)),
                ("has_lock", "plain", Some(Desc)),
                ("next_at", "plain", Some(Asc)),
                ("sequence_number", "plain", Some(Asc)),
                ("entry_id", "plain", Some(Asc)),
            ],
            &["status", "metadata", "stats"][..],
            None,
        )
    );

    // The status indexes hold every known stage with every status, in key order.
    let lanes = <EntryByStatusCreatedKey as PrepareLaneSelection<InvocationsByStatus>>::LANES;
    assert_eq!(lanes.len(), 50);
    assert!(lanes.is_sorted_by_key(|(stage, status)| {
        let mut key = Vec::new();
        StageRankCodec::encode_ref(stage, &mut key);
        StatusCodec::encode_ref(status, &mut key);
        key
    }));
    assert_eq!(
        lanes,
        <EntryByStatusTransitionedKey as PrepareLaneSelection<EntryStatusByStatusTransitioned>>::LANES
    );
}
