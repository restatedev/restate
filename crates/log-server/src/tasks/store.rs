// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use tokio::time::Instant;
use tracing::trace;

use restate_core::network::{Oneshot, Reciprocal};
use restate_memory::MemoryLease;
use restate_types::GenerationalNodeId;
use restate_types::logs::{LogletId, LogletOffset, SequenceNumber as _, TailState};
use restate_types::net::log_server::{Status, Stored};
use restate_util_bytecount::ByteCount;
use restate_util_time::DurationExt;

use super::{OnComplete, WriteStorageTask};
use crate::metadata::LocalLogletProgress;

pub struct StoreStorageTask {
    /// Only for logs. The writer takes the loglet from the write's `LogletState`.
    loglet_id: LogletId,
    created_at: Instant,
    sequencer: Option<GenerationalNodeId>,
    processing_started_at: Option<Instant>,
    memory: MemoryLease,
    reply_to: Option<Reciprocal<Oneshot<Stored>>>,
}

impl StoreStorageTask {
    pub fn new(
        loglet_id: LogletId,
        memory: MemoryLease,
        reply_to: Reciprocal<Oneshot<Stored>>,
    ) -> Self {
        Self {
            loglet_id,
            created_at: Instant::now(),
            sequencer: None,
            processing_started_at: None,
            memory,
            reply_to: Some(reply_to),
        }
    }

    pub fn set_sequencer(&mut self, sequencer: GenerationalNodeId) {
        self.sequencer = Some(sequencer);
    }

    pub fn sequencer(&self) -> Option<GenerationalNodeId> {
        self.sequencer
    }

    pub fn release_memory(&mut self) {
        self.memory.release();
    }
}

impl Drop for StoreStorageTask {
    fn drop(&mut self) {
        if let Some(reply_to) = self.reply_to.take() {
            reply_to.send(
                Stored::new(
                    TailState::new(false, LogletOffset::INVALID),
                    LogletOffset::INVALID,
                    LogletOffset::INVALID,
                )
                .with_status(Status::Disabled),
            );
        }
    }
}

impl OnComplete for StoreStorageTask {
    fn on_complete(
        &mut self,
        local: &LocalLogletProgress,
        global_tail: LogletOffset,
        status: Status,
    ) {
        if let Some(reply_to) = self.reply_to.take() {
            let local_tail = local.tail();
            let memory = self.memory.release();
            trace!(
                loglet_id = %self.loglet_id,
                "Store request completed [{status}]. size={}, local_tail: {local_tail}, global_tail: {global_tail}, total={}, enqueue_duration: {}, commit_duration: {}.",
                ByteCount::from(memory),
                self.created_at.elapsed().friendly(),
                self.processing_started_at.unwrap_or_else(Instant::now).duration_since(self.created_at).friendly(),
                Instant::now().duration_since(self.processing_started_at.unwrap_or_else(Instant::now)).friendly(),

            );
            reply_to.send(
                Stored::new(*local_tail, local.trim_point(), global_tail).with_status(status),
            );
        }
    }
}

impl WriteStorageTask for StoreStorageTask {
    fn on_start(&mut self) {
        self.processing_started_at = Some(Instant::now());
    }
}
