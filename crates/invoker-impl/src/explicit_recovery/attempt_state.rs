// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The state of one attempt: result ids, effects proposed and applied, results owed,
//! external results outstanding, notifications sent and forwards received. Pure.

use std::collections::{BTreeMap, HashMap, HashSet};

use bytestring::ByteString;

use restate_service_protocol_explicit_recovery::proto::result_notification_message::Result as NotificationResult;
use restate_types::journal_events::RecordLevel;

/// A protocol violation by the SDK.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Violation(pub String);

impl Violation {
    pub(crate) fn new(msg: impl Into<String>) -> Self {
        Self(msg.into())
    }
}

/// A read of a signal that has not arrived yet: its result id, and how much of the signal the
/// journal of the attempt keeps when it arrives.
pub(crate) type SignalWaiter = (u32, Option<RecordLevel>);

pub(crate) struct AttemptState {
    /// `StartMessage.next_result_id`: no id of this attempt is below it.
    floor: u32,
    /// The highest result id used so far, 0 if none.
    last_result_id: u32,
    /// Actions proposed so far. The partition processor acks each of them, in order.
    proposed: u64,
    /// Acks received: the first `applied` actions are applied.
    applied: u64,
    /// Results owed once that many actions are applied.
    pending: BTreeMap<u64, Vec<(u32, NotificationResult)>>,
    /// Outstanding external results: call results and attaches.
    external: HashSet<u32>,
    /// Signal reads not satisfied yet.
    signal_waiters: HashMap<(ByteString, u32), Vec<SignalWaiter>>,
    /// Notifications written to the stream: results and the cancel signal.
    pub(crate) sent: u32,
    /// Forwards taken from the channel, whatever happened to them (D34).
    pub(crate) received_forwards: u32,
    /// The attempt knows of the cancellation (D60).
    cancel_known: bool,
    /// Span ids started in this attempt.
    spans: HashSet<u32>,
}

impl AttemptState {
    pub(crate) fn new(floor: u32, cancelled: bool) -> Self {
        Self {
            floor,
            last_result_id: 0,
            proposed: 0,
            applied: 0,
            pending: Default::default(),
            external: Default::default(),
            signal_waiters: Default::default(),
            sent: 0,
            received_forwards: 0,
            cancel_known: cancelled,
            spans: Default::default(),
        }
    }

    /// Checks a result id used after every id before it, in the order of the wire. 0 is absent.
    pub(crate) fn use_id(&mut self, id: u32) -> Result<(), Violation> {
        if id == 0 {
            return Ok(());
        }
        self.check_id(id)?;
        self.last_result_id = id;
        Ok(())
    }

    /// Checks the two ids of a `Call`, which come in either order.
    pub(crate) fn use_id_pair(&mut self, a: u32, b: u32) -> Result<(), Violation> {
        for id in [a, b] {
            if id != 0 {
                self.check_id(id)?;
            }
        }
        if a != 0 && a == b {
            return Err(Violation::new(format!("result id {a} used twice")));
        }
        self.last_result_id = self.last_result_id.max(a).max(b);
        Ok(())
    }

    fn check_id(&self, id: u32) -> Result<(), Violation> {
        // The last id is never used: the id after the highest one always exists.
        if id == u32::MAX {
            return Err(Violation::new("the invocation ran out of result ids"));
        }
        if id < self.floor {
            return Err(Violation::new(format!(
                "result id {id} is below next_result_id {}",
                self.floor
            )));
        }
        if id <= self.last_result_id {
            return Err(Violation::new(format!(
                "result id {id} is not greater than {}, used before",
                self.last_result_id
            )));
        }
        Ok(())
    }

    pub(crate) fn check_parent_span(&self, parent_span_id: u32) -> Result<(), Violation> {
        if parent_span_id != 0 && !self.spans.contains(&parent_span_id) {
            return Err(Violation::new(format!(
                "parent_span_id {parent_span_id} names no span this attempt started"
            )));
        }
        Ok(())
    }

    pub(crate) fn start_span(&mut self, span_id: u32) -> Result<(), Violation> {
        if span_id == 0 {
            return Err(Violation::new("span id 0"));
        }
        if !self.spans.insert(span_id) {
            return Err(Violation::new(format!("span id {span_id} used twice")));
        }
        Ok(())
    }

    pub(crate) fn end_span(&self, span_id: u32) -> Result<(), Violation> {
        if !self.spans.contains(&span_id) {
            return Err(Violation::new(format!(
                "span {span_id} ended, but this attempt did not start it"
            )));
        }
        Ok(())
    }

    /// Proposes an action: `internal` are owed once it is applied, `external` will arrive later.
    pub(crate) fn propose(
        &mut self,
        internal: Vec<(u32, NotificationResult)>,
        external: impl IntoIterator<Item = u32>,
    ) {
        self.proposed += 1;
        if !internal.is_empty() {
            self.pending
                .entry(self.proposed)
                .or_default()
                .extend(internal);
        }
        self.external.extend(external);
    }

    /// Results of something that is not an action to apply: owed once every action proposed
    /// before is applied. Returns them when that is now.
    pub(crate) fn owe(
        &mut self,
        results: Vec<(u32, NotificationResult)>,
    ) -> Vec<(u32, NotificationResult)> {
        if self.all_applied() {
            return results;
        }
        if !results.is_empty() {
            self.pending
                .entry(self.proposed)
                .or_default()
                .extend(results);
        }
        vec![]
    }

    /// One more action is applied, the next in the order proposed: returns the results now
    /// owed, in order.
    pub(crate) fn applied(&mut self) -> Vec<(u32, NotificationResult)> {
        if self.all_applied() {
            // An ack nothing waits for: nothing of this attempt is left to apply.
            return vec![];
        }
        self.applied += 1;
        self.pending.remove(&self.applied).unwrap_or_default()
    }

    pub(crate) fn all_applied(&self) -> bool {
        self.applied >= self.proposed
    }

    /// The runtime owes the attempt something: an action not applied, and the results that
    /// wait for it.
    pub(crate) fn owes(&self) -> bool {
        !self.all_applied()
    }

    pub(crate) fn has_external(&self) -> bool {
        !self.external.is_empty() || !self.signal_waiters.is_empty()
    }

    pub(crate) fn wait_signal(
        &mut self,
        name: ByteString,
        index: u32,
        result_id: u32,
        record: Option<RecordLevel>,
    ) {
        self.signal_waiters
            .entry((name, index))
            .or_default()
            .push((result_id, record));
    }

    /// A result forward: true if the attempt waits for it. A result for an id the attempt did
    /// not send, or that already got its result, is dropped (D64).
    pub(crate) fn on_result_forward(&mut self, result_id: u32) -> bool {
        self.received_forwards += 1;
        self.external.remove(&result_id)
    }

    /// A signal forward: the reads it satisfies.
    pub(crate) fn on_signal_forward(&mut self, name: &ByteString, index: u32) -> Vec<SignalWaiter> {
        self.received_forwards += 1;
        self.signal_waiters
            .remove(&(name.clone(), index))
            .unwrap_or_default()
    }

    /// A cancel forward: true if the attempt did not know of the cancellation yet (D60).
    pub(crate) fn on_cancel_forward(&mut self) -> bool {
        self.received_forwards += 1;
        !std::mem::replace(&mut self.cancel_known, true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use restate_service_protocol_explicit_recovery::proto::Void;

    fn void() -> NotificationResult {
        NotificationResult::Void(Void {})
    }

    #[test]
    fn result_ids_and_spans() {
        let mut state = AttemptState::new(10, false);
        // Below the floor.
        assert!(state.use_id(9).is_err());
        // A call's ids in either order, then a group's members and its own id.
        state.use_id_pair(12, 11).unwrap();
        assert!(state.use_id(12).is_err(), "not greater than the last one");
        state.use_id(13).unwrap();
        state.use_id(0).unwrap();
        state.use_id(15).unwrap();
        assert!(state.use_id_pair(16, 16).is_err());

        assert!(state.start_span(0).is_err());
        state.start_span(1).unwrap();
        assert!(state.start_span(1).is_err());
        state.check_parent_span(1).unwrap();
        assert!(state.check_parent_span(2).is_err());
        state.end_span(1).unwrap();
        assert!(state.end_span(2).is_err());
    }

    #[test]
    fn acks_are_counted_and_forwards_too() {
        let mut state = AttemptState::new(1, true);
        // Nothing proposed: nothing is owed, and what waits for nothing is due at once.
        assert!(!state.owes());
        assert_eq!(state.owe(vec![(9, void())]), vec![(9, void())]);
        assert!(state.applied().is_empty(), "an ack nobody waits for");

        // Two actions; a result that is not an action's waits for both.
        state.propose(vec![(1, void())], []);
        state.propose(vec![(2, void())], [3]);
        assert!(state.owe(vec![(4, void())]).is_empty());
        assert!(state.owes());
        // The n-th ack is for the n-th action.
        assert_eq!(state.applied(), vec![(1, void())]);
        assert!(!state.all_applied());
        assert_eq!(state.applied(), vec![(2, void()), (4, void())]);
        assert!(!state.owes());
        assert!(state.has_external());

        // An unknown id is dropped and counted; the awaited one is delivered once.
        assert!(!state.on_result_forward(99));
        assert!(state.on_result_forward(3));
        assert!(!state.on_result_forward(3));
        assert!(!state.has_external());

        // Cancelled at the start: the cancel forward is counted, and not delivered.
        assert!(!state.on_cancel_forward());

        state.wait_signal("s".into(), 0, 5, Some(RecordLevel::Full));
        assert!(state.has_external());
        assert!(state.on_signal_forward(&"s".into(), 1).is_empty());
        assert_eq!(
            state.on_signal_forward(&"s".into(), 0),
            vec![(5, Some(RecordLevel::Full))]
        );
        assert_eq!(state.received_forwards, 6);
    }
}
