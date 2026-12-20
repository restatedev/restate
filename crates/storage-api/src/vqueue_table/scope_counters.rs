// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Per-scope counters of the entries that enter a partition's vqueues and of those that end.
//!
//! Unlike the status gauges, these counters are partition state: the state machine updates them
//! on every replica at the same log position, and they never decrease. An entry is admitted once,
//! when it enters its vqueue; running again after a suspension, a retry or a yield is not an
//! admission. It ends once, with its final status; removing a finished entry once its retention
//! expires changes nothing.

use restate_types::vqueues::Status;

/// One of an entry's counters. The discriminant is the counter's persisted tag: never change it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, strum::FromRepr, strum::VariantArray)]
#[repr(u8)]
pub enum ScopeCounter {
    /// The entry entered its vqueue.
    Admitted = 1,
    /// The entry ended successfully.
    Succeeded = 2,
    /// The entry ended with a failure.
    Failed = 3,
    /// The entry was killed.
    Killed = 4,
    /// The entry was cancelled.
    Cancelled = 5,
    /// A journal entry of the invocation was processed.
    JournalEntries = 6,
    /// The bytes of the invocation's processed journal entries.
    JournalBytes = 7,
}

impl ScopeCounter {
    /// The counter of an entry that ends with `status`, or `None` for a status an entry doesn't
    /// end with.
    pub const fn ended(status: Status) -> Option<Self> {
        match status {
            Status::Succeeded => Some(Self::Succeeded),
            Status::Failed => Some(Self::Failed),
            Status::Killed => Some(Self::Killed),
            Status::Cancelled => Some(Self::Cancelled),
            Status::Unknown
            | Status::New
            | Status::Scheduled
            | Status::Started
            | Status::BackingOff
            | Status::Yielded => None,
        }
    }
}

/// The counters of one scope, limit key, service, handler and entry kind.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScopeCounts {
    pub admitted: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub killed: u64,
    pub cancelled: u64,
    pub journal_entries: u64,
    pub journal_bytes: u64,
}

impl ScopeCounts {
    pub fn get(&self, counter: ScopeCounter) -> u64 {
        match counter {
            ScopeCounter::Admitted => self.admitted,
            ScopeCounter::Succeeded => self.succeeded,
            ScopeCounter::Failed => self.failed,
            ScopeCounter::Killed => self.killed,
            ScopeCounter::Cancelled => self.cancelled,
            ScopeCounter::JournalEntries => self.journal_entries,
            ScopeCounter::JournalBytes => self.journal_bytes,
        }
    }

    pub fn get_mut(&mut self, counter: ScopeCounter) -> &mut u64 {
        match counter {
            ScopeCounter::Admitted => &mut self.admitted,
            ScopeCounter::Succeeded => &mut self.succeeded,
            ScopeCounter::Failed => &mut self.failed,
            ScopeCounter::Killed => &mut self.killed,
            ScopeCounter::Cancelled => &mut self.cancelled,
            ScopeCounter::JournalEntries => &mut self.journal_entries,
            ScopeCounter::JournalBytes => &mut self.journal_bytes,
        }
    }

    /// All entries that ended, whatever their outcome.
    pub fn ended(&self) -> u64 {
        self.succeeded + self.failed + self.killed + self.cancelled
    }
}
