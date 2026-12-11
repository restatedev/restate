// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_types::logs::LogletOffset;
use restate_types::net::log_server::Status;

use super::{OnComplete, WriteStorageTask};
use crate::metadata::LocalLogletProgress;

pub struct SyncGlobalTailStorageTask {
    global_tail: LogletOffset,
}

impl SyncGlobalTailStorageTask {
    pub fn new(global_tail: LogletOffset) -> Self {
        Self { global_tail }
    }

    pub fn global_tail(&self) -> LogletOffset {
        self.global_tail
    }
}

impl OnComplete for SyncGlobalTailStorageTask {
    fn on_complete(
        &mut self,
        _local: &LocalLogletProgress,
        _global_tail: LogletOffset,
        _status: Status,
    ) {
    }
}

impl WriteStorageTask for SyncGlobalTailStorageTask {}
