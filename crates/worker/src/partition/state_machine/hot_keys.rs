// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::hash::{Hash, Hasher};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use ahash::RandomState;
use indexmap::map::RawEntryApiV1;
use indexmap::{Equivalent, IndexMap};
use rand::RngExt;
use rand::rngs::SmallRng;
use smallvec::SmallVec;
use tokio::time::Instant;

use restate_types::Scope;
use restate_types::identifiers::{PartitionId, PartitionKey};
use restate_types::invocation::InvocationTarget;
use restate_types::time::MillisSinceEpoch;
use restate_util_string::{ReString, RestateString};
use restate_worker_api::MostActiveTargetEntry;

/// Length of the window over which the actions of a partition key are summed up.
const WINDOW: Duration = Duration::from_mins(1);
/// Number of keys tracked per window by each level. With at most `CAPACITY` keys per window,
/// counts are exact.
const CAPACITY: usize = 1024;
/// Number of services and keys sampled per partition key.
const TARGETS_PER_KEY: usize = 4;
/// Number of services and keys with the most actions reported per scope, on top of the ones
/// sampled for its partition key.
const TARGETS_PER_SCOPE: usize = 16;
/// Keys of scoped services longer than this are left out of the ranking within their scope, which
/// bounds the memory of its names.
const MAX_SCOPED_KEY_LEN: usize = 256;
/// Number of counters of the admission filter, used once all `CAPACITY` slots are taken.
const FILTER_BUCKETS: usize = 16 * 1024;
/// Number of partition keys with the most own actions reported per window.
const TOP_PARTITION_KEYS: usize = 25;
/// Partition keys with a smaller share of their partition's actions are not reported, so that
/// partitions without a busy key report nothing.
const MIN_PARTITION_KEY_SHARE: f64 = 0.01;

/// Finds the partition keys with the most actions within a window, and counts those reaching a
/// threshold, with [`SpaceSaving`].
///
/// Each tracked partition key also samples its actions by service and key, because several
/// services, keys and scopes can share a partition key. See [`record_target`].
///
/// All invocations in a scope share its partition key, so a few samples can't say which of a
/// busy scope's many services and keys do the work. A second [`SpaceSaving`] therefore ranks the
/// scoped services and keys of the whole partition, and each reported scope also shows its
/// `TARGETS_PER_SCOPE` services and keys with the most actions.
///
/// Invocations of services without key or scope only count towards the partition's actions.
#[derive(Debug)]
pub(super) struct HotKeyTracker {
    partition_id: PartitionId,
    /// The hot partition keys of a window are counted if set.
    threshold: Option<NonZeroU64>,
    /// Actions of the current window, across all partition keys.
    partition_actions: u64,
    /// The partition keys, with samples of their services and keys.
    partition_keys: SpaceSaving<PartitionKey, SmallVec<[TargetCount; 1]>>,
    /// The scoped services and keys, with their partition key.
    scoped_targets: SpaceSaving<ScopedTarget, PartitionKey>,
    /// Picks the service and key that takes over a sample.
    rng: SmallRng,
    window_started_at: Instant,
    /// Wall-clock time of `window_started_at`, as shown to users.
    window_started_at_ms: MillisSinceEpoch,
    /// Services and keys of the top partition keys of the last completed window, in ascending
    /// order of partition key and then descending order of actions.
    last_window: Arc<[MostActiveTargetEntry]>,
}

impl HotKeyTracker {
    pub(super) fn new(partition_id: PartitionId, threshold: Option<NonZeroU64>) -> Self {
        Self {
            partition_id,
            threshold,
            partition_actions: 0,
            partition_keys: SpaceSaving::default(),
            scoped_targets: SpaceSaving::default(),
            rng: rand::make_rng(),
            window_started_at: Instant::now(),
            window_started_at_ms: MillisSinceEpoch::now(),
            last_window: Arc::default(),
        }
    }

    pub(super) fn record(
        &mut self,
        partition_key: PartitionKey,
        target: &InvocationTarget,
        actions: u64,
    ) {
        self.partition_actions = self.partition_actions.saturating_add(actions);
        // An invocation of a service without key or scope gets the partition key of its random
        // invocation id, so its partition key can't be hot and would only crowd out others.
        if target.key().is_none() && target.scope().is_none() {
            return;
        }
        if let Some(scope) = target.scope() {
            self.record_scoped_target(partition_key, scope, target, actions);
        }
        if let Some((targets, admitted)) =
            self.partition_keys
                .record(&partition_key, actions, || partition_key)
        {
            if admitted {
                targets.clear();
            }
            record_target(targets, target, actions, &mut self.rng);
        }
    }

    fn record_scoped_target(
        &mut self,
        partition_key: PartitionKey,
        scope: &Scope,
        target: &InvocationTarget,
        actions: u64,
    ) {
        let service_key = target.key().map(|key| &**key);
        if service_key.is_some_and(|key| key.len() > MAX_SCOPED_KEY_LEN) {
            return;
        }
        let scoped_target = ScopedTargetRef {
            scope: scope.as_str(),
            service_name: target.service_name(),
            service_key,
        };
        // A scope longer than the inline capacity of its name shares the scope's buffer.
        let owned = || ScopedTarget {
            scope: scope.to_restring(),
            service_name: ReString::new(scoped_target.service_name),
            service_key: scoped_target.service_key.map(ReString::new),
        };
        if let Some((scoped_partition_key, _)) =
            self.scoped_targets.record(&scoped_target, actions, owned)
        {
            *scoped_partition_key = partition_key;
        }
    }

    /// Ends the current window if it has elapsed, keeping its `TOP_PARTITION_KEYS` partition keys
    /// with the most own actions, and starts a new one. Returns the number of partition keys whose
    /// own actions reached the threshold, if one is set. `now_ms` is the wall-clock time of `now`.
    pub(super) fn maybe_rotate(&mut self, now: Instant, now_ms: MillisSinceEpoch) -> Option<usize> {
        if now.duration_since(self.window_started_at) < WINDOW {
            return None;
        }

        // (own actions, index) of the partition keys, most own actions first.
        let mut ranked: Vec<_> = self
            .partition_keys
            .own_counts()
            .map(|(index, own)| (own, index))
            .collect();
        let hot = self.threshold.map(|threshold| {
            ranked
                .iter()
                .filter(|(own, _)| *own >= threshold.get())
                .count()
        });
        let min_actions = self.partition_actions as f64 * MIN_PARTITION_KEY_SHARE;
        ranked.retain(|&(own, _)| own as f64 >= min_actions);
        ranked.sort_unstable_by_key(|&(own, _)| Reverse(own));
        ranked.truncate(TOP_PARTITION_KEYS);

        let (partition_id, partition_actions) = (self.partition_id, self.partition_actions);
        let window_start = self.window_started_at_ms;
        let entry = |partition_key,
                     (partition_key_actions, count): (u64, u64),
                     scope: Option<ReString>,
                     service_name,
                     service_key,
                     num_actions| MostActiveTargetEntry {
            partition_id,
            partition_key,
            partition_key_actions,
            partition_actions,
            // A scope is one partition key. Its count, own actions plus inherited ones, is never
            // lower than its actual actions, so no share of it is higher than the actual one.
            scope_actions: scope.is_some().then_some(count),
            scope,
            service_name,
            service_key,
            num_actions,
            window_start,
            window_end: now_ms,
        };

        // The reported partition keys, with their (own actions, count), by partition key.
        let mut reported = Vec::with_capacity(ranked.len());
        let mut entries = Vec::new();
        for (own, index) in ranked {
            let Some((&partition_key, slot)) = self.partition_keys.slots.get_index_mut(index)
            else {
                continue;
            };
            let counts = (own, slot.count);
            reported.push((partition_key, counts));
            for target in std::mem::take(&mut slot.value) {
                let num_actions = target.count.saturating_sub(target.inherited);
                entries.push(entry(
                    partition_key,
                    counts,
                    target.scope,
                    target.service_name,
                    target.service_key,
                    num_actions,
                ));
            }
        }
        reported.sort_unstable_by_key(|&(partition_key, _)| partition_key);
        let counts_of = |partition_key| {
            reported
                .binary_search_by_key(&partition_key, |&(partition_key, _)| partition_key)
                .ok()
                .map(|position| reported[position].1)
        };

        // (partition key, own actions, index) of the scoped services and keys of the reported
        // partition keys, by partition key and then most own actions first.
        let mut scoped: Vec<_> = self
            .scoped_targets
            .own_counts()
            .map(|(index, own)| (self.scoped_targets.slots[index].value, own, index))
            .filter(|&(partition_key, ..)| counts_of(partition_key).is_some())
            .collect();
        scoped.sort_unstable_by_key(|&(partition_key, own, _)| (partition_key, Reverse(own)));
        for scope_targets in scoped.chunk_by(|a, b| a.0 == b.0) {
            for &(partition_key, own, index) in scope_targets.iter().take(TARGETS_PER_SCOPE) {
                let (Some(counts), Some((target, _))) = (
                    counts_of(partition_key),
                    self.scoped_targets.slots.get_index(index),
                ) else {
                    continue;
                };
                entries.push(entry(
                    partition_key,
                    counts,
                    Some(target.scope.clone()),
                    target.service_name.clone(),
                    target.service_key.clone(),
                    own,
                ));
            }
        }

        // A service and key can be both sampled and among the most active of its scope, with
        // different counts. Both are lower bounds, so the higher one is kept.
        fn identity(
            entry: &MostActiveTargetEntry,
        ) -> (PartitionKey, Option<&str>, &str, Option<&str>) {
            (
                entry.partition_key,
                entry.scope.as_deref(),
                &entry.service_name,
                entry.service_key.as_deref(),
            )
        }
        entries.sort_unstable_by(|a, b| {
            (identity(a), Reverse(a.num_actions)).cmp(&(identity(b), Reverse(b.num_actions)))
        });
        entries.dedup_by(|a, b| identity(a) == identity(b));
        entries.sort_unstable_by_key(|entry| (entry.partition_key, Reverse(entry.num_actions)));
        for rows in entries.chunk_by_mut(|a, b| a.partition_key == b.partition_key) {
            // Distinct services and keys have distinct actions, so a partition key has at least
            // the sum of theirs. Its own count can be lower, as a scope's services and keys are
            // ranked even while its partition key is turned away by the filter.
            let targets_actions = rows
                .iter()
                .fold(0u64, |sum, row| sum.saturating_add(row.num_actions));
            for index in 0..rows.len() {
                // Unscoped services and other scopes can share the partition key of a scope, and
                // their actions are not the scope's.
                let others = rows
                    .iter()
                    .filter(|other| other.scope != rows[index].scope)
                    .fold(0u64, |sum, other| sum.saturating_add(other.num_actions));
                let row = &mut rows[index];
                row.partition_key_actions = row.partition_key_actions.max(targets_actions);
                if let Some(scope_actions) = &mut row.scope_actions {
                    *scope_actions = scope_actions.saturating_sub(others);
                }
            }
        }
        self.last_window = entries.into();

        self.partition_keys.clear();
        self.scoped_targets.clear();
        self.partition_actions = 0;
        self.window_started_at = now;
        self.window_started_at_ms = now_ms;
        hot
    }

    /// Services and keys of the top partition keys of the last completed window, in ascending
    /// order of partition key and then descending order of actions. `sys_most_active_partition_keys`
    /// keeps the first row of each partition key, so it relies on this order.
    pub(super) fn last_window(&self) -> &Arc<[MostActiveTargetEntry]> {
        &self.last_window
    }
}

/// Finds the keys with the most actions within a window using Filtered Space-Saving (Homem and
/// Carvalho, 2010), with a value of type `V` per tracked key:
///
/// - Up to `CAPACITY` keys are tracked in slots, each with a count and the part of that count it
///   inherited when it took the slot, so its own actions are `count - inherited`.
/// - Once all slots are taken, the actions of an untracked key go to one of `FILTER_BUCKETS`
///   counters, picked by its hash. A bucket is an upper bound of the actions of every untracked
///   key in it.
/// - An untracked key takes the slot with the lowest count only once its bucket plus its actions
///   exceed that count. It inherits its bucket, and the evicted key's count goes into the evicted
///   key's bucket.
///
/// No own count is higher than the actual one, and no count is lower. Unlike plain Space-Saving,
/// most new keys only increment a bucket instead of evicting one, so tracking stays cheap when
/// there are many more keys than slots (which is normally the case). In exchange, a key that is
/// turned away loses the actions it had until it is admitted. This means that a key that became
/// hot once all the slots are filled, would have made more actions than what we report (so we're
/// undercounting).
///
/// Slots are allocated for all `CAPACITY` keys on the first one, and the filter once all slots are
/// taken.
#[derive(Debug)]
struct SpaceSaving<K, V> {
    /// A slot keeps its index until it is evicted, so the heap can refer to it.
    slots: IndexMap<K, Slot<V>, RandomState>,
    /// One entry per slot with its (count, inherited) when last pushed. This is a lazy heap. The
    /// values in it can be out of date and are only brought up to date when the lowest count is
    /// needed.
    heap: BinaryHeap<Reverse<(u64, Reverse<u64>, usize)>>,
    /// Admission filter. Buckets are `u32`, to keep it at 64 KiB, and saturate: a bucket at
    /// `u32::MAX` no longer bounds the actions of its keys, so it admits none of them for the rest
    /// of the window, which keeps every own count a lower bound. That takes about 4 billion
    /// actions in one bucket within a window.
    filter: Box<[u32]>,
    /// The lowest count when last looked up. It never decreases within a window, so a key whose
    /// bucket plus actions don't exceed it can be turned away without a lookup.
    lowest_hint: u64,
}

#[derive(Debug)]
struct Slot<V> {
    count: u64,
    inherited: u64,
    value: V,
}

impl<K, V> Default for SpaceSaving<K, V> {
    fn default() -> Self {
        Self {
            slots: IndexMap::with_hasher(RandomState::new()),
            heap: BinaryHeap::new(),
            filter: Box::default(),
            lowest_hint: 0,
        }
    }
}

impl<K: Hash + Eq, V: Default> SpaceSaving<K, V> {
    /// Adds the actions of a key. If the key is tracked afterwards, returns its value and whether
    /// it was just admitted, in which case the value is either new or the evicted key's, for the
    /// caller to reset. `to_owned` makes the key of a new slot.
    fn record<Q>(
        &mut self,
        key: &Q,
        actions: u64,
        to_owned: impl FnOnce() -> K,
    ) -> Option<(&mut V, bool)>
    where
        Q: ?Sized + Hash + Equivalent<K>,
    {
        // The key's hash finds its slot and picks its filter bucket, so it is computed once.
        let hash = self.slots.hasher().hash_one(key);
        if let Some(index) = self
            .slots
            .raw_entry_v1()
            .index_from_hash(hash, |tracked| key.equivalent(tracked))
        {
            let slot = &mut self.slots[index];
            slot.count = slot.count.saturating_add(actions);
            return Some((&mut slot.value, false));
        }

        if self.slots.len() < CAPACITY {
            if self.slots.is_empty() {
                self.slots.reserve_exact(CAPACITY);
            }
            let (index, _) = self.slots.insert_full(
                to_owned(),
                Slot {
                    count: actions,
                    inherited: 0,
                    value: V::default(),
                },
            );
            self.heap.push(Reverse((actions, Reverse(0), index)));
            return Some((&mut self.slots[index].value, true));
        }

        if self.filter.is_empty() {
            self.filter = vec![0; FILTER_BUCKETS].into_boxed_slice();
        }
        let bucket = filter_bucket(hash);
        let bound = self.filter[bucket];
        if bound == u32::MAX || u64::from(bound).saturating_add(actions) <= self.lowest_hint {
            self.add_to_bucket(bucket, actions);
            return None;
        }
        let lowest = self.lowest()?;
        let lowest_count = self.slots[lowest].count;
        self.lowest_hint = lowest_count;
        if u64::from(bound).saturating_add(actions) <= lowest_count {
            self.add_to_bucket(bucket, actions);
            return None;
        }

        // Evict the key with the lowest count. It saw at most that many actions, which its bucket
        // now bounds. Its key is replaced in place, so the slot keeps its index for the heap, and
        // its counts are then reset for the newcomer.
        let Ok(evicted_key) = self.slots.replace_index(lowest, to_owned()) else {
            return None;
        };
        let evicted_bucket = filter_bucket(self.slots.hasher().hash_one(&evicted_key));
        let evicted_bucket = &mut self.filter[evicted_bucket];
        *evicted_bucket = (*evicted_bucket).max(u32::try_from(lowest_count).unwrap_or(u32::MAX));

        let inherited = u64::from(bound);
        let count = inherited.saturating_add(actions);
        if let Some(mut top) = self.heap.peek_mut() {
            *top = Reverse((count, Reverse(inherited), lowest));
        }
        let slot = &mut self.slots[lowest];
        slot.count = count;
        slot.inherited = inherited;
        Some((&mut slot.value, true))
    }

    fn add_to_bucket(&mut self, bucket: usize, actions: u64) {
        let bound = &mut self.filter[bucket];
        *bound = bound.saturating_add(u32::try_from(actions).unwrap_or(u32::MAX));
    }

    /// Brings the top of the heap up to date and returns the slot with the lowest count. The
    /// benefits of having such a lazy heap is that once the list of heavy hitters stabilizes, they
    /// rarely need to get updated as the churn is mostly in the tail of the distribution.
    fn lowest(&mut self) -> Option<usize> {
        loop {
            let mut top = self.heap.peek_mut()?;
            let Reverse((count, Reverse(inherited), slot)) = *top;
            let (_, current) = self.slots.get_index(slot)?;
            if (current.count, current.inherited) == (count, inherited) {
                return Some(slot);
            }
            *top = Reverse((current.count, Reverse(current.inherited), slot));
        }
    }

    /// (index, own actions) of the slots with own actions.
    fn own_counts(&self) -> impl Iterator<Item = (usize, u64)> {
        self.slots
            .values()
            .map(|slot| slot.count.saturating_sub(slot.inherited))
            .enumerate()
            .filter(|&(_, own)| own > 0)
    }

    /// Empties the slots and the filter, keeping their memory for the next window.
    fn clear(&mut self) {
        self.slots.clear();
        self.heap.clear();
        self.filter.fill(0);
        self.lowest_hint = 0;
    }
}

/// Picks the filter bucket of a key from the bits of its hash that the map doesn't use for its
/// buckets.
fn filter_bucket(hash: u64) -> usize {
    (hash >> 32) as usize % FILTER_BUCKETS
}

/// Counts the actions of a service and key within a tracked partition key. Once all
/// `TARGETS_PER_KEY` are taken, the actions of a new one go to the one with the lowest count, and
/// among those the most inherited. The new one takes it over with a probability of its share of
/// the resulting count, inheriting the previous count; otherwise they are added to the count and
/// the inherited count alike, leaving the tracked one's own actions unchanged. Either way no own
/// count is higher than the actual one, and when many services and keys share a partition key,
/// most of their actions only add to counts instead of copying names.
///
/// The probabilistic eviction is an optimization to avoid the churn of copying service names. If a
/// target is truly hot, it'll eventually win the probability game and take over the slot.
fn record_target(
    targets: &mut SmallVec<[TargetCount; 1]>,
    target: &InvocationTarget,
    actions: u64,
    rng: &mut SmallRng,
) {
    if let Some(tracked) = targets.iter_mut().find(|tracked| tracked.is(target)) {
        tracked.count = tracked.count.saturating_add(actions);
    } else if targets.len() < TARGETS_PER_KEY {
        targets.push(TargetCount::new(target, 0, actions));
    } else if let Some(lowest) = targets
        .iter_mut()
        .min_by_key(|tracked| (tracked.count, Reverse(tracked.inherited)))
    {
        let count = lowest.count.saturating_add(actions);
        if rng.random_range(0..count.max(1)) < actions {
            *lowest = TargetCount::new(target, lowest.count, actions);
        } else {
            lowest.count = count;
            lowest.inherited = lowest.inherited.saturating_add(actions);
        }
    }
}

/// The (count, inherited count) of a service and key within a tracked partition key. The names
/// are copied, so that short ones are stored inline rather than sharing the invocation's buffers.
#[derive(Debug)]
struct TargetCount {
    scope: Option<ReString>,
    service_name: ReString,
    service_key: Option<ReString>,
    count: u64,
    inherited: u64,
}

impl TargetCount {
    fn new(target: &InvocationTarget, inherited: u64, actions: u64) -> Self {
        Self {
            scope: target.scope().map(|scope| ReString::new(scope.as_str())),
            service_name: ReString::new(target.service_name()),
            service_key: target.key().map(ReString::new),
            count: inherited.saturating_add(actions),
            inherited,
        }
    }

    fn is(&self, target: &InvocationTarget) -> bool {
        self.service_key.as_deref() == target.key().map(|key| &**key)
            && *self.service_name == **target.service_name()
            && self.scope.as_deref() == target.scope().map(|scope| scope.as_str())
    }
}

/// A scoped service and key, as ranked within the partition. The names are copied, so that short
/// ones are stored inline. It is looked up by [`ScopedTargetRef`], which hashes alike.
#[derive(Debug, PartialEq, Eq)]
struct ScopedTarget {
    scope: ReString,
    service_name: ReString,
    service_key: Option<ReString>,
}

impl ScopedTarget {
    fn borrowed(&self) -> ScopedTargetRef<'_> {
        ScopedTargetRef {
            scope: &self.scope,
            service_name: &self.service_name,
            service_key: self.service_key.as_deref(),
        }
    }
}

impl Hash for ScopedTarget {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.borrowed().hash(state);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct ScopedTargetRef<'a> {
    scope: &'a str,
    service_name: &'a str,
    service_key: Option<&'a str>,
}

impl Equivalent<ScopedTarget> for ScopedTargetRef<'_> {
    fn equivalent(&self, key: &ScopedTarget) -> bool {
        *self == key.borrowed()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use bytestring::ByteString;
    use rand::SeedableRng;

    use restate_types::Scope;
    use restate_types::invocation::VirtualObjectHandlerType;

    use super::*;

    fn object(service_name: &str, key: &str, handler: &str) -> InvocationTarget {
        InvocationTarget::virtual_object(
            ByteString::from(service_name),
            ByteString::from(key),
            ByteString::from(handler),
            VirtualObjectHandlerType::Exclusive,
        )
    }

    /// Returns the (count, inherited count) of a partition key.
    fn count(tracker: &HotKeyTracker, partition_key: PartitionKey) -> Option<(u64, u64)> {
        tracker
            .partition_keys
            .slots
            .get(&partition_key)
            .map(|slot| (slot.count, slot.inherited))
    }

    /// Returns the ("service/key", count, inherited count) of the services and keys of a
    /// partition key.
    fn targets(tracker: &HotKeyTracker, partition_key: PartitionKey) -> Vec<(String, u64, u64)> {
        tracker.partition_keys.slots[&partition_key]
            .value
            .iter()
            .map(|target| {
                (
                    format!(
                        "{}/{}",
                        target.service_name,
                        target.service_key.as_deref().unwrap_or_default()
                    ),
                    target.count,
                    target.inherited,
                )
            })
            .collect()
    }

    #[test]
    fn counts_partition_keys_reaching_threshold_per_window() {
        let mut tracker = HotKeyTracker::new(PartitionId::MIN, NonZeroU64::new(10));
        let start = tracker.window_started_at;
        let start_ms = tracker.window_started_at_ms;
        let rotate = |tracker: &mut HotKeyTracker, elapsed: Duration| {
            tracker.maybe_rotate(start + elapsed, start_ms + elapsed)
        };
        let greeter = InvocationTarget::scoped_service(
            ByteString::from_static("Greeter"),
            ByteString::from_static("greet"),
            Scope::try_non_interned("tenant").unwrap(),
        );

        // Actions add up within a window, per service and key across handlers, and reaching the
        // threshold exactly makes a key hot. Objects with the same key share a partition key.
        tracker.record(1, &object("Cart", "a", "add"), 4);
        tracker.record(1, &object("Profile", "a", "get"), 4);
        tracker.record(1, &object("Cart", "a", "checkout"), 2);
        tracker.record(2, &object("Cart", "b", "add"), 9);
        tracker.record(3, &greeter, 25);
        assert_eq!(count(&tracker, 1), Some((10, 0)));
        assert_eq!(
            targets(&tracker, 1),
            [("Cart/a".to_owned(), 6, 0), ("Profile/a".to_owned(), 4, 0)]
        );

        assert_eq!(rotate(&mut tracker, WINDOW - Duration::from_secs(1)), None);
        assert!(tracker.last_window().is_empty());
        assert_eq!(rotate(&mut tracker, WINDOW), Some(2));
        let entry =
            |partition_key, partition_key_actions, target: &InvocationTarget, num_actions| {
                MostActiveTargetEntry {
                    partition_id: PartitionId::MIN,
                    partition_key,
                    partition_key_actions,
                    partition_actions: 44,
                    scope: target.scope().map(|scope| ReString::new(scope.as_str())),
                    service_name: ReString::new(target.service_name()),
                    service_key: target.key().map(ReString::new),
                    num_actions,
                    scope_actions: target.scope().map(|_| partition_key_actions),
                    window_start: start_ms,
                    window_end: start_ms + WINDOW,
                }
            };
        // The top partition keys are reported whether hot or not, sorted by partition key, then by
        // descending actions.
        assert_eq!(
            *tracker.last_window(),
            [
                entry(1, 10, &object("Cart", "a", "add"), 6),
                entry(1, 10, &object("Profile", "a", "get"), 4),
                entry(2, 9, &object("Cart", "b", "add"), 9),
                entry(3, 25, &greeter, 25),
            ]
            .into()
        );
        assert_eq!(tracker.last_window()[3].scope.as_deref(), Some("tenant"));

        // Counts don't carry over, and the next window starts at the rotation.
        tracker.record(3, &greeter, 5);
        assert_eq!(count(&tracker, 3), Some((5, 0)));
        assert_eq!(rotate(&mut tracker, WINDOW + Duration::from_secs(59)), None);
        assert_eq!(rotate(&mut tracker, 2 * WINDOW), Some(0));
        assert_eq!(
            tracker
                .last_window()
                .iter()
                .map(|entry| (
                    entry.partition_key,
                    entry.num_actions,
                    entry.partition_actions
                ))
                .collect::<Vec<_>>(),
            [(3, 5, 5)]
        );

        // Once all services and keys of a partition key are taken, the actions of a new one go to
        // the entry with the lowest count: they take it over at random, inheriting its count, or
        // add to its count and inherited count alike. Many objects with an action each mostly add
        // to counts, and a busy one takes an entry over.
        tracker.rng = SmallRng::seed_from_u64(0);
        let mut actual = HashMap::new();
        let mut record = |tracker: &mut HotKeyTracker, key: String, actions| {
            tracker.record(5, &object("Cart", &key, "add"), actions);
            *actual.entry(format!("Cart/{key}")).or_insert(0) += actions;
        };
        for (key, actions) in [("k0", 5), ("k1", 5), ("k2", 5), ("k3", 2)] {
            record(&mut tracker, key.to_owned(), actions);
        }
        for key in 0..100 {
            record(&mut tracker, format!("cold-{key}"), 1);
        }
        for _ in 0..10 {
            record(&mut tracker, "busy".to_owned(), 50);
        }
        let targets = targets(&tracker, 5);
        assert_eq!(
            targets.iter().map(|(_, count, _)| count).sum::<u64>(),
            17 + 100 + 500
        );
        for (target, count, inherited) in &targets {
            assert!(
                count - inherited <= actual[target],
                "{target} over-reported"
            );
        }
        assert!(
            targets
                .iter()
                .any(|(target, count, inherited)| target == "Cart/busy" && count > inherited)
        );
        // Only the actions guaranteed to belong to each service and key are reported, so they add up
        // to less than the partition key's, in descending order.
        assert_eq!(rotate(&mut tracker, 3 * WINDOW), Some(1));
        let rows = tracker.last_window();
        assert_eq!(rows.len(), TARGETS_PER_KEY);
        assert!(
            rows.iter()
                .all(|row| row.partition_key_actions == 617 && row.partition_actions == 617)
        );
        assert!(rows.iter().map(|row| row.num_actions).sum::<u64>() < 617);
        assert!(rows.is_sorted_by_key(|row| Reverse(row.num_actions)));
    }

    #[test]
    fn full_tracker_admits_through_the_filter_and_reports_only_guaranteed_counts() {
        let mut tracker = HotKeyTracker::new(PartitionId::MIN, NonZeroU64::new(100));
        let start = tracker.window_started_at;
        let hot = PartitionKey::MAX;
        let newcomer = PartitionKey::MAX - 1;
        let target = object("Counter", "key", "add");

        tracker.record(hot, &target, 60);
        for cold in 0..CAPACITY as PartitionKey - 1 {
            tracker.record(cold, &object("Cold", "key", "add"), 50);
        }
        // The slots take no more memory than the ones in use.
        assert_eq!(tracker.partition_keys.slots.len(), CAPACITY);
        assert_eq!(tracker.partition_keys.slots.capacity(), CAPACITY);
        // Its heap entry still says 50, but key 0 no longer has the lowest count.
        tracker.record(0, &target, 150);

        // A newcomer whose bucket is empty saw no actions before, so it is admitted with an exact
        // count, without the services and keys of the partition key it evicts. The evicted key has
        // the lowest count, not the one whose heap entry was out of date.
        tracker.record(newcomer, &target, 60);
        assert_eq!(count(&tracker, newcomer), Some((60, 0)));
        assert_eq!(
            targets(&tracker, newcomer),
            [("Counter/key".to_owned(), 60, 0)]
        );
        assert_eq!(count(&tracker, 0), Some((200, 0)));
        let evicted: Vec<_> = (1..CAPACITY as PartitionKey - 1)
            .filter(|cold| count(&tracker, *cold).is_none())
            .collect();
        assert_eq!(evicted.len(), 1);

        // The evicted key's bucket now bounds its 50 earlier actions, so when it comes back it is
        // admitted with them inherited, and only its new action counts as its own.
        tracker.record(evicted[0], &target, 1);
        let (count_back, inherited) = count(&tracker, evicted[0]).unwrap();
        assert!(inherited >= 50);
        assert_eq!(count_back - inherited, 1);

        // Three times as many new partition keys as there is room for, with an action each. Their
        // buckets don't reach the lowest count, so they don't evict the hot key, which stays exact.
        for cold in CAPACITY as PartitionKey..4 * CAPACITY as PartitionKey {
            tracker.record(cold, &target, 1);
        }
        tracker.record(hot, &target, 40);
        assert_eq!(tracker.partition_keys.slots.len(), CAPACITY);
        assert_eq!(count(&tracker, hot), Some((100, 0)));
        assert_eq!(count(&tracker, 0), Some((200, 0)));

        // Only the keys whose own actions reach the threshold are hot.
        tracker.record(0, &target, 600);
        assert_eq!(
            tracker.maybe_rotate(start + WINDOW, MillisSinceEpoch::now()),
            Some(2)
        );
        // Only the partition keys with at least 1% of the partition's 55,133 actions are reported,
        // with all of their services and keys, and only their guaranteed counts.
        assert_eq!(
            tracker
                .last_window()
                .iter()
                .map(|entry| (
                    entry.partition_key,
                    entry.num_actions,
                    entry.partition_key_actions,
                    entry.partition_actions
                ))
                .collect::<Vec<_>>(),
            [(0, 750, 800, 55_133), (0, 50, 800, 55_133)]
        );

        // Counts saturate instead of overflowing.
        tracker.record(1, &target, u64::MAX);
        tracker.record(1, &target, 1);
        assert_eq!(count(&tracker, 1), Some((u64::MAX, 0)));

        // A scope's services and keys are ranked even while the filter turns away its partition
        // key. The partition key reports at least their actions, here 12 of which only 11 were
        // counted for it.
        tracker.maybe_rotate(start + 2 * WINDOW, MillisSinceEpoch::now());
        for cold in 0..CAPACITY as PartitionKey {
            tracker.record(cold, &target, 1);
        }
        let greeter = InvocationTarget::scoped_service(
            ByteString::from_static("Greeter"),
            ByteString::from_static("greet"),
            Scope::try_non_interned("tenant").unwrap(),
        );
        for _ in 0..12 {
            tracker.record(newcomer, &greeter, 1);
        }
        assert_eq!(count(&tracker, newcomer), Some((12, 1)));
        tracker.maybe_rotate(start + 3 * WINDOW, MillisSinceEpoch::now());
        assert_eq!(
            tracker
                .last_window()
                .iter()
                .map(|entry| (
                    entry.partition_key,
                    entry.num_actions,
                    entry.partition_key_actions,
                    entry.scope_action_share()
                ))
                .collect::<Vec<_>>(),
            [(newcomer, 12, 12, Some(1.0))]
        );
    }

    #[test]
    fn ranks_services_and_keys_within_a_busy_scope() {
        let mut tracker = HotKeyTracker::new(PartitionId::MIN, NonZeroU64::new(1_000));
        tracker.rng = SmallRng::seed_from_u64(0);
        let start = tracker.window_started_at;
        let scoped = |scope: &str, key: &str| {
            InvocationTarget::scoped_virtual_object(
                ByteString::from("Account"),
                ByteString::from(key),
                ByteString::from("get"),
                VirtualObjectHandlerType::Shared,
                Scope::try_non_interned(scope).unwrap(),
            )
        };
        let tenant = 7;
        let mut actual = HashMap::new();
        let mut record = |tracker: &mut HotKeyTracker, partition_key, target: InvocationTarget| {
            tracker.record(partition_key, &target, 1);
            *actual
                .entry((partition_key, target.key().unwrap().to_string()))
                .or_insert(0) += 1;
        };

        // One scope with 2,000 keys of 20 actions each, 10 warm keys of 1,000 each and a hot key
        // of 2,500, about 5% of the scope: more keys than slots, and too many for the 4 samples of
        // the scope's partition key to find the hot one. An unscoped object keyed like the scope
        // shares its partition key with 20,000 actions. Next to them, a busy unscoped object, and
        // 50 quiet scopes on partition keys of their own.
        let long_key = "k".repeat(MAX_SCOPED_KEY_LEN + 1);
        for _ in 0..20 {
            for cold in 0..2_000 {
                record(
                    &mut tracker,
                    tenant,
                    scoped("tenant", &format!("cold-{cold}")),
                );
                if cold % 16 == 0 {
                    record(&mut tracker, tenant, scoped("tenant", "hot"));
                }
                if cold % 2 == 0 {
                    record(&mut tracker, tenant, object("Profile", "tenant", "get"));
                }
                if cold % 4 == 0 {
                    let warm = cold / 4 % 10;
                    record(
                        &mut tracker,
                        tenant,
                        scoped("tenant", &format!("warm-{warm}")),
                    );
                }
                if cold % 20 == 0 {
                    record(&mut tracker, 1, object("Cart", "a", "add"));
                }
                if cold % 400 == 0 {
                    record(&mut tracker, tenant, scoped("tenant", &long_key));
                    for quiet in 0..50 {
                        record(
                            &mut tracker,
                            100 + quiet,
                            scoped(&format!("quiet-{quiet}"), "x"),
                        );
                    }
                }
            }
        }
        assert!(
            tracker.scoped_targets.slots.keys().all(|target| target
                .service_key
                .as_ref()
                .unwrap()
                .len()
                <= MAX_SCOPED_KEY_LEN)
        );

        // The scope and the object reach the threshold. The services and keys within the scope
        // don't count towards it.
        assert_eq!(
            tracker.maybe_rotate(start + WINDOW, MillisSinceEpoch::now()),
            Some(2)
        );
        let rows = tracker.last_window();
        let scope_actions = 20 * (2_000 + 125 + 500 + 5);
        let tenant_rows: Vec<_> = rows
            .iter()
            .filter(|row| row.partition_key == tenant && row.scope.is_some())
            .collect();
        assert!(tenant_rows.len() > TARGETS_PER_KEY);
        assert!(tenant_rows.len() <= TARGETS_PER_SCOPE + TARGETS_PER_KEY);
        // The hot key leads its scope with its exact count, then the warm keys. The scope's
        // actions leave out the object's sampled ones, which miss at most a few, so its share is
        // the actual one, rounded down.
        let ranked: Vec<_> = tenant_rows
            .iter()
            .take(11)
            .map(|row| (row.service_key.as_deref().unwrap(), row.num_actions))
            .collect();
        assert_eq!(ranked[0], ("hot", 2_500));
        let counted_scope_actions = tenant_rows[0].scope_actions.unwrap();
        assert!((scope_actions..scope_actions + 10).contains(&counted_scope_actions));
        assert_eq!(tenant_rows[0].scope_action_share(), Some(0.0475));
        assert!(
            ranked[1..]
                .iter()
                .all(|(key, num_actions)| key.starts_with("warm-") && *num_actions == 1_000)
        );
        // No count is higher than the actual one, and only scoped services have a scope share.
        for row in rows.iter() {
            let key = row.service_key.as_deref().unwrap().to_owned();
            assert!(row.num_actions <= actual[&(row.partition_key, key)]);
            assert_eq!(row.scope_action_share().is_some(), row.scope.is_some());
        }
        assert_eq!(
            rows.iter()
                .map(|row| row.partition_key)
                .collect::<std::collections::BTreeSet<_>>(),
            [1, tenant].into()
        );
    }
}
