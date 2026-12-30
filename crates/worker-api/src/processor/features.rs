// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use strum::VariantArray;

use restate_types::SemanticRestateVersion;
use restate_types::partitions::{PartitionFeatureChange, PersistedFeatures};

/// Read-only view of the state-machine features currently enabled for a partition.
///
/// Each feature is gated either on the partition's persisted minimum Restate-server version
/// (`min_restate_version`) or on its persisted opt-in feature set
/// ([`PersistedFeatures`]), depending on what the feature requires. See each method's
/// doc-comment for the specific gate.
pub trait PartitionFeatures {
    /// Whether the feature is enabled on this partition.
    fn has_feature(&self, feature: PartitionFeatureChange) -> bool;

    /// Write to journal v2 instead of journal v1 by default. This is a preparational step for
    /// removing the journal v1 after enabling this feature and migrating all unpinned invocations
    /// from journal v1 to journal v2.
    fn use_journal_v2_as_default(&self) -> bool;

    /// Whether vqueue-related code paths are active on this partition.
    ///
    /// *Since v1.7.0*
    fn is_vqueues_enabled(&self) -> bool;

    /// Whether new invocations should persist a unique random seed
    /// (invocation_id + record_created_at entropy). When off, SDKs derive the
    /// seed from `InvocationId::to_random_seed()` at invoke time.
    ///
    /// *Since v1.7.0*
    fn is_unique_random_seeds_enabled(&self) -> bool;

    /// Whether all invocations in this partition (completed and inflight) are fully migrated to vqueues.
    ///
    /// *Since v1.7.5*
    fn is_fully_migrated_to_vqueues(&self) -> bool;

    /// Whether completion and journal retention should be respected when terminating an invocation
    /// before it starts running.
    ///
    /// *Since v1.7.8*
    fn is_preflight_invocation_termination_retention_enabled(&self) -> bool {
        self.has_feature(PartitionFeatureChange::EnablePreflightInvocationTerminationRetention)
    }

    /// Whether pending state mutations from before v1.8.0 have been removed, so that all
    /// replicas store state mutations under the same ids.
    ///
    /// *Since v1.8.0*
    fn is_inconsistent_state_mutation_cleanup_enabled(&self) -> bool {
        self.has_feature(PartitionFeatureChange::EnableInconsistentStateMutationCleanup)
    }

    /// Whether signals sent to an invocation before it starts running are recorded in its
    /// journal.
    ///
    /// *Since v1.8.1*
    fn is_preflight_signal_recording_enabled(&self) -> bool {
        self.has_feature(PartitionFeatureChange::EnablePreflightSignalRecording)
    }

    /// Whether the partition tracks how far it has applied its log and written its partition
    /// store in bytes.
    ///
    /// *Since v1.8.2*
    fn is_byte_offsets_enabled(&self) -> bool {
        self.has_feature(PartitionFeatureChange::EnableByteOffsets)
    }

    /// Whether the partition holds no journal v1 data, and creates none.
    ///
    /// *Since v1.8.2*
    fn is_journal_v1_retired(&self) -> bool {
        self.has_feature(PartitionFeatureChange::RetireJournalV1)
    }

    /// Whether vqueue entries record their lifecycle more precisely: every run of an entry
    /// records `started`, and an invocation's entry enters Finished at the invocation's
    /// completion time.
    ///
    /// *Since v1.8.2*
    fn is_vq_lifecycle_refined_enabled(&self) -> bool {
        self.has_feature(PartitionFeatureChange::EnableVqLifecycleRefined)
    }

    /// Whether the partition counts, per scope, the entries that enter its vqueues and those
    /// that end.
    ///
    /// *Since v1.9.0*
    fn is_scope_counters_enabled(&self) -> bool {
        self.has_feature(PartitionFeatureChange::EnableScopeCounters)
    }

    /// The newest Restate version the enabled changes require. Changes are enabled only by
    /// version barriers, so every replica of the partition is held to it, unlike the stored
    /// minimum version, which storage features raise on each replica on its own.
    fn required_version(&self) -> Option<&'static SemanticRestateVersion> {
        PartitionFeatureChange::VARIANTS
            .iter()
            .filter(|change| self.has_feature(**change))
            .map(|change| change.min_required_version())
            .max()
    }

    /// The changes that ride along ([`PartitionFeatureChange::rides_along`]) with a barrier
    /// proposing `queued`, at least `barrier_version`, or, with neither, on a barrier of their
    /// own: those not enabled yet whose minimum version every replica is held to by then.
    fn riding_along(
        &self,
        queued: &[PartitionFeatureChange],
        barrier_version: Option<&SemanticRestateVersion>,
    ) -> Vec<PartitionFeatureChange> {
        let held_to = queued
            .iter()
            .map(|change| change.min_required_version())
            .chain(self.required_version())
            .chain(barrier_version)
            .max();
        let Some(held_to) = held_to else {
            return Vec::new();
        };
        PartitionFeatureChange::VARIANTS
            .iter()
            .copied()
            .filter(|change| {
                change.rides_along()
                    && !self.has_feature(*change)
                    && !queued.contains(change)
                    && change.min_required_version() <= held_to
            })
            .collect()
    }

    /// The invocation status of a completed invocation refers to the blob of its Output journal
    /// entry instead of holding a copy of the result. Independent of the partition store's
    /// journal-entry-blobs storage feature, which decides where entry contents are stored.
    /// Proposed by the leader when `experimental-enable-write-blob-table` is set.
    ///
    /// *Since v1.8.2*
    fn is_invocation_status_output_blob_enabled(&self) -> bool;
}

impl PartitionFeatures for PersistedFeatures {
    #[inline]
    fn has_feature(&self, feature: PartitionFeatureChange) -> bool {
        self.is_enabled(feature)
    }

    #[inline]
    fn use_journal_v2_as_default(&self) -> bool {
        // A partition that retired journal v1 has no other journal.
        self.journal_v2 || self.journal_v1_retired
    }

    #[inline]
    fn is_vqueues_enabled(&self) -> bool {
        self.vqueues || self.vqueues_skip_completed
    }

    #[inline]
    fn is_fully_migrated_to_vqueues(&self) -> bool {
        self.vqueues
    }

    #[inline]
    fn is_unique_random_seeds_enabled(&self) -> bool {
        self.unique_random_seeds
    }

    #[inline]
    fn is_preflight_invocation_termination_retention_enabled(&self) -> bool {
        self.preflight_invocation_termination_retention
    }

    #[inline]
    fn is_invocation_status_output_blob_enabled(&self) -> bool {
        self.invocation_status_output_blob
    }
}

// -- Boilerplate --

impl<T: PartitionFeatures> PartitionFeatures for &T {
    fn has_feature(&self, feature: PartitionFeatureChange) -> bool {
        (**self).has_feature(feature)
    }

    fn use_journal_v2_as_default(&self) -> bool {
        (**self).use_journal_v2_as_default()
    }

    fn is_vqueues_enabled(&self) -> bool {
        (**self).is_vqueues_enabled()
    }

    fn is_fully_migrated_to_vqueues(&self) -> bool {
        (**self).is_fully_migrated_to_vqueues()
    }

    fn is_unique_random_seeds_enabled(&self) -> bool {
        (**self).is_unique_random_seeds_enabled()
    }

    fn is_preflight_invocation_termination_retention_enabled(&self) -> bool {
        (**self).is_preflight_invocation_termination_retention_enabled()
    }

    fn is_invocation_status_output_blob_enabled(&self) -> bool {
        (**self).is_invocation_status_output_blob_enabled()
    }
}

impl<T: PartitionFeatures> PartitionFeatures for &mut T {
    fn has_feature(&self, feature: PartitionFeatureChange) -> bool {
        (**self).has_feature(feature)
    }

    fn use_journal_v2_as_default(&self) -> bool {
        (**self).use_journal_v2_as_default()
    }

    fn is_vqueues_enabled(&self) -> bool {
        (**self).is_vqueues_enabled()
    }

    fn is_fully_migrated_to_vqueues(&self) -> bool {
        (**self).is_fully_migrated_to_vqueues()
    }

    fn is_unique_random_seeds_enabled(&self) -> bool {
        (**self).is_unique_random_seeds_enabled()
    }

    fn is_preflight_invocation_termination_retention_enabled(&self) -> bool {
        (**self).is_preflight_invocation_termination_retention_enabled()
    }

    fn is_invocation_status_output_blob_enabled(&self) -> bool {
        (**self).is_invocation_status_output_blob_enabled()
    }
}

#[cfg(test)]
mod tests {
    use restate_types::{
        RESTATE_VERSION_1_7_5, RESTATE_VERSION_1_7_8, RESTATE_VERSION_1_8_0, RESTATE_VERSION_1_8_1,
        RESTATE_VERSION_1_8_2,
    };

    use super::*;

    /// A change that rides along joins a barrier once every replica is held to its minimum
    /// version: by an earlier barrier's changes, by changes queued for this one, or by this
    /// barrier's own version, a pure bump included. Below it, or once enabled or queued, it
    /// doesn't.
    #[test]
    fn changes_ride_along_once_replicas_are_held_to_their_version() {
        use PartitionFeatureChange::*;

        let features = |changes: &[PartitionFeatureChange]| {
            PersistedFeatures::from_iter(changes.iter().copied())
        };
        let defaults = features(&[EnableJournalV2, EnableVqueues, EnableUniqueRandomSeeds]);
        let with_byte_offsets = features(&[EnableVqueues, EnableByteOffsets]);
        assert_eq!(
            with_byte_offsets.required_version(),
            Some(&*RESTATE_VERSION_1_8_2)
        );

        // The default features alone do not raise the floor enough to enable retention.
        assert!(defaults.riding_along(&[], None).is_empty());
        assert!(
            defaults
                .riding_along(&[], Some(&RESTATE_VERSION_1_7_5))
                .is_empty()
        );
        for version in [&*RESTATE_VERSION_1_7_8, &*RESTATE_VERSION_1_8_0] {
            assert_eq!(
                defaults.riding_along(&[], Some(version)),
                [EnablePreflightInvocationTerminationRetention]
            );
        }
        assert_eq!(
            defaults.riding_along(&[], Some(&RESTATE_VERSION_1_8_1)),
            [
                EnablePreflightInvocationTerminationRetention,
                EnablePreflightSignalRecording
            ]
        );
        for riding in [
            features(&[EnablePreflightSignalRecording]).riding_along(&[], None),
            defaults.riding_along(&[EnablePreflightSignalRecording], None),
        ] {
            assert_eq!(riding, [EnablePreflightInvocationTerminationRetention]);
        }
        // An earlier barrier, this barrier's changes, or this barrier's own version. Byte offsets
        // ride along too, unless they are enabled or queued already.
        for riding in [
            with_byte_offsets.riding_along(&[], None),
            defaults.riding_along(&[EnableByteOffsets], None),
        ] {
            assert_eq!(
                riding,
                [
                    EnablePreflightInvocationTerminationRetention,
                    EnablePreflightSignalRecording,
                    EnableVqLifecycleRefined
                ]
            );
        }
        for riding in [
            features(&[EnableVqueues, EnableInvocationStatusOutputBlob]).riding_along(&[], None),
            defaults.riding_along(&[EnableInvocationStatusOutputBlob], None),
            defaults.riding_along(&[], Some(&RESTATE_VERSION_1_8_2)),
        ] {
            assert_eq!(
                riding,
                [
                    EnablePreflightInvocationTerminationRetention,
                    EnablePreflightSignalRecording,
                    EnableByteOffsets,
                    EnableVqLifecycleRefined
                ]
            );
        }
        // Not twice.
        assert!(
            with_byte_offsets
                .riding_along(
                    &[
                        EnablePreflightInvocationTerminationRetention,
                        EnablePreflightSignalRecording,
                        EnableVqLifecycleRefined
                    ],
                    None
                )
                .is_empty()
        );
        assert!(
            defaults
                .riding_along(
                    &[
                        EnablePreflightInvocationTerminationRetention,
                        EnablePreflightSignalRecording,
                        EnableByteOffsets,
                        EnableVqLifecycleRefined
                    ],
                    None
                )
                .is_empty()
        );
        let enabled = features(&[
            EnableByteOffsets,
            EnablePreflightInvocationTerminationRetention,
            EnablePreflightSignalRecording,
            EnableVqLifecycleRefined,
        ]);
        assert!(enabled.riding_along(&[], None).is_empty());
    }
}
