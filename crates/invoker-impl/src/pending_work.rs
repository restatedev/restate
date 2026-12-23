// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::rc::{Rc, Weak};

/// Work Restate owes an invocation attempt. Each owner keeps a guard until the
/// work finishes or the next owner has taken responsibility for it.
/// The guards are the only weak references to this allocation.
#[derive(Clone, Debug, Default)]
pub(super) struct PendingWork(Rc<()>);

impl PendingWork {
    pub(super) fn any(&self) -> bool {
        Rc::weak_count(&self.0) != 0
    }

    pub(super) fn acquire(&self) -> PendingWorkGuard {
        PendingWorkGuard {
            _work: Rc::downgrade(&self.0),
        }
    }

    pub(super) fn track<T>(&self, value: T) -> Tracked<T> {
        Tracked {
            value,
            _guard: self.acquire(),
        }
    }
}

#[derive(Debug)]
pub(super) struct PendingWorkGuard {
    _work: Weak<()>,
}

#[derive(Debug)]
pub(super) struct Tracked<T> {
    pub(super) value: T,
    pub(super) _guard: PendingWorkGuard,
}
