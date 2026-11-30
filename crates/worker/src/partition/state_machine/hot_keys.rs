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
use std::num::NonZeroU64;
use std::time::Duration;

use ahash::RandomState;
use hashbrown::HashTable;
use rand::RngExt;
use rand::rngs::SmallRng;
use smallvec::SmallVec;
use tokio::time::Instant;

use restate_types::identifiers::PartitionKey;
use restate_types::invocation::InvocationTarget;
use restate_util_string::ReString;

/// Length of the window over which the actions of a partition key are summed up.
const WINDOW: Duration = Duration::from_mins(1);
/// Number of partition keys tracked per window. With at most `CAPACITY` partition keys per window,
/// counts are exact.
const CAPACITY: usize = 1024;
/// Number of services and keys tracked per partition key.
const TARGETS_PER_KEY: usize = 4;
/// Number of counters of the admission filter, used once all `CAPACITY` slots are taken.
const FILTER_BUCKETS: usize = 16 * 1024;

/// Counts the partition keys whose actions within a window reach a threshold, using Filtered
/// Space-Saving (Homem and Carvalho, 2010):
///
/// - Up to `CAPACITY` partition keys are tracked in slots, each with a count and the part of that
///   count it inherited when it took the slot, so its own actions are `count - inherited`.
/// - Once all slots are taken, the actions of an untracked partition key go to one of
///   `FILTER_BUCKETS` counters, picked by its hash. A bucket is an upper bound of the actions of
///   every untracked partition key in it.
/// - An untracked partition key takes the slot with the lowest count only once its bucket plus its
///   actions exceed that count. It inherits its bucket, and the evicted partition key's count goes
///   into the evicted key's bucket.
///
/// A partition key is only reported hot if its own actions reach the threshold, so every reported
/// partition key is hot and no count is higher than the actual one. Unlike plain Space-Saving,
/// most new partition keys only increment a bucket instead of evicting one, so tracking stays
/// cheap when there are many more partition keys than slots. In exchange, a partition key that is
/// turned away loses the actions it had until it is admitted, which it inherits: one that only
/// becomes hot once all slots are taken is reported with fewer actions than it had, or missed.
///
/// Each tracked partition key also breaks its actions down by service and key, because several
/// services, keys and scopes can share a partition key. See [`record_target`].
#[derive(Debug)]
pub(super) struct HotKeyTracker {
    threshold: NonZeroU64,
    hasher: RandomState,
    slots: Vec<Slot>,
    /// Index of the slot of each tracked partition key.
    index: HashTable<u32>,
    /// One entry per slot with its (count, inherited) when last pushed. Counts only grow, so an
    /// entry can be lower than its slot, and is brought up to date when it reaches the top. Lowest
    /// count first, and among equal counts the most inherited, so that an eviction loses the fewest
    /// own actions.
    heap: BinaryHeap<Reverse<(u64, Reverse<u64>, u32)>>,
    /// Admission filter, allocated once all slots are taken. A bucket at `u32::MAX` has no known
    /// bound and admits no partition key.
    filter: Box<[u32]>,
    /// The lowest count when last looked up. It never decreases within a window, so a partition
    /// key whose bucket plus actions don't exceed it can be turned away without a lookup.
    lowest_hint: u64,
    /// Picks the service and key that takes over a breakdown entry.
    rng: SmallRng,
    window_started_at: Instant,
}

#[derive(Debug)]
struct Slot {
    partition_key: PartitionKey,
    count: u64,
    inherited: u64,
    /// Most partition keys have a single service and key, so it is stored inline.
    targets: SmallVec<[TargetCount; 1]>,
}

impl HotKeyTracker {
    pub(super) fn new(threshold: NonZeroU64) -> Self {
        Self {
            threshold,
            hasher: RandomState::new(),
            slots: Vec::new(),
            index: HashTable::new(),
            heap: BinaryHeap::new(),
            filter: Box::default(),
            lowest_hint: 0,
            rng: rand::make_rng(),
            window_started_at: Instant::now(),
        }
    }

    pub(super) fn record(
        &mut self,
        partition_key: PartitionKey,
        target: &InvocationTarget,
        actions: u64,
    ) {
        let hash = self.hasher.hash_one(partition_key);
        if let Some(slot) = self.find(hash, partition_key) {
            let slot = &mut self.slots[slot];
            slot.count = slot.count.saturating_add(actions);
            record_target(&mut slot.targets, target, actions, &mut self.rng);
            return;
        }

        if self.slots.len() < CAPACITY {
            let slot = self.slots.len() as u32;
            let mut targets = SmallVec::new();
            record_target(&mut targets, target, actions, &mut self.rng);
            self.slots.push(Slot {
                partition_key,
                count: actions,
                inherited: 0,
                targets,
            });
            self.heap.push(Reverse((actions, Reverse(0), slot)));
            self.insert(hash, slot);
            return;
        }

        if self.filter.is_empty() {
            self.filter = vec![0; FILTER_BUCKETS].into_boxed_slice();
        }
        let bucket = filter_bucket(hash);
        let bound = self.filter[bucket];
        if bound == u32::MAX || u64::from(bound).saturating_add(actions) <= self.lowest_hint {
            self.add_to_bucket(bucket, actions);
            return;
        }
        let Some(lowest) = self.lowest() else {
            return;
        };
        let lowest_count = self.slots[lowest as usize].count;
        self.lowest_hint = lowest_count;
        if u64::from(bound).saturating_add(actions) <= lowest_count {
            self.add_to_bucket(bucket, actions);
            return;
        }

        // Evict the partition key with the lowest count. It saw at most that many actions, which
        // its bucket now bounds.
        let evicted = &mut self.slots[lowest as usize];
        let evicted_hash = self.hasher.hash_one(evicted.partition_key);
        let evicted_bucket = &mut self.filter[filter_bucket(evicted_hash)];
        *evicted_bucket = (*evicted_bucket).max(u32::try_from(lowest_count).unwrap_or(u32::MAX));
        if let Ok(entry) = self.index.find_entry(evicted_hash, |&slot| slot == lowest) {
            entry.remove();
        }

        let inherited = u64::from(bound);
        evicted.partition_key = partition_key;
        evicted.count = inherited.saturating_add(actions);
        evicted.inherited = inherited;
        evicted.targets.clear();
        record_target(&mut evicted.targets, target, actions, &mut self.rng);
        if let Some(mut top) = self.heap.peek_mut() {
            *top = Reverse((evicted.count, Reverse(inherited), lowest));
        }
        self.insert(hash, lowest);
    }

    /// Returns the index of the slot of a partition key.
    fn find(&self, hash: u64, partition_key: PartitionKey) -> Option<usize> {
        let slot = *self.index.find(hash, |&slot| {
            self.slots
                .get(slot as usize)
                .is_some_and(|slot| slot.partition_key == partition_key)
        })?;
        Some(slot as usize)
    }

    fn insert(&mut self, hash: u64, slot: u32) {
        let Self {
            slots,
            index,
            hasher,
            ..
        } = self;
        index.insert_unique(hash, slot, |&slot| {
            slots
                .get(slot as usize)
                .map_or(0, |slot| hasher.hash_one(slot.partition_key))
        });
    }

    fn add_to_bucket(&mut self, bucket: usize, actions: u64) {
        let bound = &mut self.filter[bucket];
        *bound = bound.saturating_add(u32::try_from(actions).unwrap_or(u32::MAX));
    }

    /// Brings the top of the heap up to date and returns the slot with the lowest count. This fixes
    /// at most one out of date entry per hit since the last call: about 20 us for a full table whose
    /// slots were all hit, the work that keeping the heap ordered on every hit would have done.
    fn lowest(&mut self) -> Option<u32> {
        loop {
            let mut top = self.heap.peek_mut()?;
            let Reverse((count, Reverse(inherited), slot)) = *top;
            let current = self.slots.get(slot as usize)?;
            if (current.count, current.inherited) == (count, inherited) {
                return Some(slot);
            }
            *top = Reverse((current.count, Reverse(current.inherited), slot));
        }
    }

    /// Returns the number of hot partition keys if the current window has elapsed, and starts a
    /// new one.
    pub(super) fn maybe_rotate(&mut self, now: Instant) -> Option<usize> {
        if now.duration_since(self.window_started_at) < WINDOW {
            return None;
        }

        let count = self
            .slots
            .drain(..)
            .filter(|slot| slot.count.saturating_sub(slot.inherited) >= self.threshold.get())
            .count();
        self.index.clear();
        self.heap.clear();
        self.filter.fill(0);
        self.lowest_hint = 0;
        self.window_started_at = now;
        Some(count)
    }
}

/// Picks the filter bucket from the bits of the hash that the index doesn't use for its buckets.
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

    fn slot(tracker: &HotKeyTracker, partition_key: PartitionKey) -> Option<&Slot> {
        tracker
            .slots
            .iter()
            .find(|slot| slot.partition_key == partition_key)
    }

    /// Returns the (count, inherited count) of a partition key.
    fn count(tracker: &HotKeyTracker, partition_key: PartitionKey) -> Option<(u64, u64)> {
        slot(tracker, partition_key).map(|slot| (slot.count, slot.inherited))
    }

    /// Returns the ("service/key", count, inherited count) of the services and keys of a
    /// partition key.
    fn targets(tracker: &HotKeyTracker, partition_key: PartitionKey) -> Vec<(String, u64, u64)> {
        slot(tracker, partition_key)
            .unwrap()
            .targets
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
        let mut tracker = HotKeyTracker::new(NonZeroU64::new(10).unwrap());
        let start = tracker.window_started_at;
        let rotate =
            |tracker: &mut HotKeyTracker, elapsed: Duration| tracker.maybe_rotate(start + elapsed);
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
        assert_eq!(rotate(&mut tracker, WINDOW), Some(2));

        // Counts don't carry over, and the next window starts at the rotation.
        tracker.record(3, &greeter, 5);
        assert_eq!(count(&tracker, 3), Some((5, 0)));
        assert_eq!(rotate(&mut tracker, WINDOW + Duration::from_secs(59)), None);
        assert_eq!(rotate(&mut tracker, 2 * WINDOW), Some(0));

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
        assert_eq!(rotate(&mut tracker, 3 * WINDOW), Some(1));
    }

    #[test]
    fn full_tracker_admits_through_the_filter_and_reports_only_guaranteed_counts() {
        let mut tracker = HotKeyTracker::new(NonZeroU64::new(100).unwrap());
        let start = tracker.window_started_at;
        let hot = PartitionKey::MAX;
        let newcomer = PartitionKey::MAX - 1;
        let target = object("Counter", "key", "add");

        tracker.record(hot, &target, 60);
        for cold in 0..CAPACITY as PartitionKey - 1 {
            tracker.record(cold, &object("Cold", "key", "add"), 50);
        }
        assert_eq!(tracker.slots.len(), CAPACITY);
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
        assert_eq!(tracker.slots.len(), CAPACITY);
        assert_eq!(count(&tracker, hot), Some((100, 0)));
        assert_eq!(count(&tracker, 0), Some((200, 0)));

        // Only the keys whose own actions reach the threshold are hot.
        assert_eq!(tracker.maybe_rotate(start + WINDOW), Some(2));

        // Counts saturate instead of overflowing.
        tracker.record(1, &target, u64::MAX);
        tracker.record(1, &target, 1);
        assert_eq!(count(&tracker, 1), Some((u64::MAX, 0)));
    }
}
