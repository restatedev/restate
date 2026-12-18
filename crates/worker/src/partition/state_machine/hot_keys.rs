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
use std::hash::Hash;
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

use restate_types::identifiers::{PartitionId, PartitionKey};
use restate_types::invocation::InvocationTarget;
use restate_types::time::MillisSinceEpoch;
use restate_util_string::ReString;
use restate_worker_api::MostActiveTargetEntry;

/// Length of the window over which the actions of a partition key are summed up.
const WINDOW: Duration = Duration::from_mins(1);
/// Number of partition keys tracked per window. With at most `CAPACITY` partition keys per window,
/// counts are exact.
const CAPACITY: usize = 1024;
/// Number of services and keys tracked per partition key.
const TARGETS_PER_KEY: usize = 4;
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
/// Invocations of services without key or scope only count towards the partition's actions.
#[derive(Debug)]
pub(super) struct HotKeyTracker {
    partition_id: PartitionId,
    /// The hot partition keys of a window are counted if set.
    threshold: Option<NonZeroU64>,
    /// Actions of the current window, across all partition keys.
    partition_actions: u64,
    /// The partition keys, with their services and keys.
    partition_keys: SpaceSaving<PartitionKey, SmallVec<[TargetCount; 1]>>,
    /// Picks the service and key that takes over a breakdown entry.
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

        let mut entries = Vec::new();
        for (partition_key_actions, index) in ranked {
            let Some((&partition_key, slot)) = self.partition_keys.slots.get_index_mut(index)
            else {
                continue;
            };
            entries.extend(std::mem::take(&mut slot.value).into_iter().map(|target| {
                MostActiveTargetEntry {
                    partition_id: self.partition_id,
                    partition_key,
                    partition_key_actions,
                    partition_actions: self.partition_actions,
                    num_actions: target.count.saturating_sub(target.inherited),
                    scope: target.scope,
                    service_name: target.service_name,
                    service_key: target.service_key,
                    window_start: self.window_started_at_ms,
                    window_end: now_ms,
                }
            }));
        }
        entries.sort_unstable_by_key(|entry| (entry.partition_key, Reverse(entry.num_actions)));
        self.last_window = entries.into();

        self.partition_keys.clear();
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
    }
}
