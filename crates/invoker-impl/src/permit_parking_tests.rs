// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::PathBuf;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use test_log::test;
use tokio::sync::mpsc;

use restate_memory::LocalMemoryPool;
use restate_service_protocol_v4::entry_codec::ServiceProtocolV4Codec;
use restate_types::Scope;
use restate_types::config::InvokerOptions;
use restate_types::deployment::PinnedDeployment;
use restate_types::identifiers::{DeploymentId, InvocationId, WithPartitionKey};
use restate_types::invocation::InvocationTarget;
use restate_types::journal_v2::raw::RawNotification;
use restate_types::journal_v2::{
    CommandType, Entry, NotificationId, RunCompletion, RunResult, UnresolvedFuture,
};
use restate_types::retries::RetryPolicy;
use restate_types::service_protocol::ServiceProtocolVersion;
use restate_types::vqueues::VQueueId;
use restate_util_string::ReString;
use restate_worker_api::invoker::{Effect, EffectKind, SuspensionResource};
use restate_worker_api::resources::{
    ReservedResources, ResourceManagerUpdate, SystemPermit, UserPermitKind, UserPermitParker,
};

use super::*;
use crate::error::InvokerError;
use crate::test_util::EmptyStorageReader;
use crate::tests::MockSchemas;

/// In-memory single-scope permit tracker implementing `UserPermitParker` and consuming
/// `ResourceManagerUpdate::PermitReleased` drops from `ReservedResources`, mirroring the
/// production `ResourceManager` + `UserLimiter` contract on the local partition runtime.
struct TestScopeLimiter {
    limit: usize,
    usage: RefCell<usize>,
    release_tx: mpsc::UnboundedSender<ResourceManagerUpdate>,
    release_rx: RefCell<mpsc::UnboundedReceiver<ResourceManagerUpdate>>,
}

impl TestScopeLimiter {
    fn new(limit: usize) -> Rc<Self> {
        let (release_tx, release_rx) = mpsc::unbounded_channel();
        Rc::new(Self {
            limit,
            usage: RefCell::new(0),
            release_tx,
            release_rx: RefCell::new(release_rx),
        })
    }

    fn drain_releases(&self) {
        let mut rx = self.release_rx.borrow_mut();
        while let Ok(update) = rx.try_recv() {
            if let ResourceManagerUpdate::PermitReleased(resources) = update {
                for resource in resources {
                    let UserPermitKind::LimitKeyConcurrency(_, _) = resource;
                    let mut usage = self.usage.borrow_mut();
                    assert!(
                        *usage > 0,
                        "double-release detected: PermitReleased dropped usage below 0"
                    );
                    *usage -= 1;
                }
            }
        }
    }

    fn usage(&self) -> usize {
        self.drain_releases();
        *self.usage.borrow()
    }

    fn acquire_permit(&self, scope: &Scope, limit_key: &LimitKey<ReString>) -> ReservedResources {
        self.drain_releases();
        let mut usage = self.usage.borrow_mut();
        assert!(
            *usage < self.limit,
            "cannot acquire permit: usage {} >= limit {}",
            *usage,
            self.limit
        );
        *usage += 1;
        ReservedResources::new(
            Default::default(),
            vec![UserPermitKind::LimitKeyConcurrency(
                scope.clone(),
                limit_key.clone(),
            )]
            .into(),
            SystemPermit::default(),
            self.release_tx.clone(),
        )
    }
}

impl UserPermitParker for TestScopeLimiter {
    fn park_limit_key_permit(&self, _scope: &Scope, _limit_key: &LimitKey<ReString>) {
        self.drain_releases();
        let mut usage = self.usage.borrow_mut();
        assert!(
            *usage > 0,
            "double-release detected: park_limit_key_permit dropped usage below 0"
        );
        *usage -= 1;
    }

    fn try_reacquire_limit_key_permit(
        &self,
        _scope: &Scope,
        _limit_key: &LimitKey<ReString>,
    ) -> bool {
        self.drain_releases();
        let mut usage = self.usage.borrow_mut();
        if *usage < self.limit {
            *usage += 1;
            true
        } else {
            false
        }
    }
}

fn encode_run_completion_proposal(completion_id: u32) -> RawNotification {
    let entry: Entry = RunCompletion {
        completion_id,
        result: RunResult::Success(Bytes::new()),
    }
    .into();
    entry
        .encode::<ServiceProtocolV4Codec>()
        .try_into()
        .expect("run completion encodes as raw notification")
}

/// High-signal verification of the Option A permit-parking lifecycle and Q3 `requested_ack = false`
/// guard on the real `ServiceInner` + `InvocationStateMachineManager` + `InvocationStateMachine`.
#[test(restate_core::test(flavor = "local"))]
async fn permit_parking_lifecycle_and_q3_guard() {
    let options = InvokerOptions::default();
    let scope = Scope::try_non_interned("tenants").unwrap();
    let limit_key: LimitKey<ReString> = "t1".parse().unwrap();
    let awaiting_id = |cid: u32| UnresolvedFuture::Single(NotificationId::CompletionId(cid));
    let awaiting = || awaiting_id(1);

    // Track per-invocation notification receipts and channel closes.
    let (notif_tx, mut notif_rx) = mpsc::unbounded_channel();
    let (closed_tx, mut closed_rx) = mpsc::unbounded_channel();
    let runner = move |invocation_id: InvocationId,
                       _: InvocationTarget,
                       _: EmptyStorageReader,
                       _: fair_channel::Sender<InvocationTaskOutput>,
                       mut notifications: mpsc::UnboundedReceiver<Notification>| {
        let notif_tx = notif_tx.clone();
        let closed_tx = closed_tx.clone();
        async move {
            while let Some(n) = notifications.recv().await {
                let _ = notif_tx.send((invocation_id, n));
            }
            let _ = closed_tx.send(invocation_id);
        }
    };

    let (_, _status_tx, mut effects_rx, mut service_inner) = ServiceInner::mock(
        runner,
        MockSchemas(
            Some(RetryPolicy::fixed_delay(Duration::from_millis(10), None)),
            None,
        ),
        EmptyStorageReader,
    );
    let limiter = TestScopeLimiter::new(1);
    service_inner
        .invocation_state_machine_manager
        .set_permit_parker(limiter.clone());
    let demand = service_inner
        .invocation_state_machine_manager
        .suspension_demand();

    let start_in_scope = |service_inner: &mut ServiceInner<_, _, _>, id: InvocationId| {
        let permit = limiter.acquire_permit(&scope, &limit_key);
        service_inner.handle_vqueue_invoke(
            &options,
            VQueueInvokeCommand {
                qid: VQueueId::custom(id.partition_key(), id.to_string()),
                permit,
                invocation_id: id,
                fencing_token: 0,
                invocation_target: InvocationTarget::mock_service(),
                limit_key: limit_key.clone(),
                idempotency_key: None,
            },
        );
        service_inner.handle_pinned_deployment(
            id,
            PinnedDeployment::new(DeploymentId::default(), ServiceProtocolVersion::V7),
            false,
        );
    };

    // --- 1. Q3 guard: ProposeRunCompletion(requested_ack = false) blocks BOTH marking AND parking
    let p1 = InvocationId::mock_random();
    start_in_scope(&mut service_inner, p1);
    assert_eq!(limiter.usage(), 1);

    service_inner
        .handle_new_notification_proposal(
            p1,
            encode_run_completion_proposal(99),
            false, // requested_ack = false (the v1.8.2 gap)
            tokio::time::Instant::now(),
        )
        .await;
    // Drain the emitted journal entry effect
    let _ = effects_rx.try_recv();

    // Buggy TS SDK reports suspendable = true while waiting for the run ack.
    service_inner.handle_awaiting_on(&options, p1, awaiting(), true);
    assert!(
        !service_inner.is_suspendable(&p1),
        "must not mark suspendable while run completion proposal (requested_ack=false) is unacked"
    );
    assert_eq!(
        limiter.usage(),
        1,
        "must not park permit while run completion proposal is unacked"
    );

    // Once the partition processor acks the run completion, the notification flows through and
    // the subsequent AwaitingOn parks the permit immediately.
    service_inner.handle_notification(&options, p1, 1, NotificationId::CompletionId(99));
    let (recv_id, _) = notif_rx.recv().await.unwrap();
    assert_eq!(recv_id, p1);

    // --- 2. Warm park & zero-replay re-acquire (plus LimitKey vs InvokerConcurrency demand)
    service_inner.handle_awaiting_on(&options, p1, awaiting(), true);
    assert_eq!(
        limiter.usage(),
        0,
        "parent must park its LimitKeyConcurrency permit immediately on AwaitingOn"
    );
    assert!(service_inner.is_suspendable(&p1));

    // A LimitKeyConcurrency waiter must NOT tear down the already-parked warm stream.
    let lk_resource = SuspensionResource::LimitKeyConcurrency {
        scope: scope.clone(),
        limit_key: limit_key.clone(),
    };
    demand.set_waiters(&lk_resource, 1);
    service_inner.handle_suspension_demand(&options, &lk_resource, EAGER_SUSPENSION_QUEUE_BLOCKED);
    assert!(
        !service_inner.requested_eager_suspension(&p1),
        "parked stream already released LimitKeyConcurrency and must stay warm"
    );
    demand.set_waiters(&lk_resource, 0);

    // Child runs in the freed slot and finishes.
    let c1 = InvocationId::mock_random();
    start_in_scope(&mut service_inner, c1);
    assert_eq!(limiter.usage(), 1);
    service_inner
        .handle_invocation_task_closed(c1, tokio::time::Instant::now())
        .await;
    let _ = effects_rx.try_recv();
    assert_eq!(closed_rx.recv().await.unwrap(), c1);
    assert_eq!(limiter.usage(), 0);

    // Parent receives child completion notification while headroom exists -> warm re-acquire!
    service_inner.handle_notification(&options, p1, 2, NotificationId::CompletionId(1));
    assert_eq!(
        limiter.usage(),
        1,
        "warm re-acquire must restore LimitKeyConcurrency usage to 1"
    );
    let (recv_id, _) = notif_rx.recv().await.unwrap();
    assert_eq!(recv_id, p1);
    assert!(closed_rx.try_recv().is_err());

    // Stale AwaitingOn fence: a late AwaitingOn referencing an already-forwarded notification
    // (including a partial combinator like AllCompleted([1, 99]) where one leaf is already acked)
    // must NOT park the permit OR mark suspendable!
    service_inner.handle_awaiting_on(&options, p1, awaiting_id(1), true);
    assert_eq!(
        limiter.usage(),
        1,
        "stale AwaitingOn referencing already-forwarded notification must not park permit"
    );
    assert!(
        !service_inner.is_suspendable(&p1),
        "stale AwaitingOn must not mark invocation suspendable"
    );
    let partial_all = UnresolvedFuture::AllCompleted(vec![
        UnresolvedFuture::Single(NotificationId::CompletionId(1)),
        UnresolvedFuture::Single(NotificationId::CompletionId(999)),
    ]);
    service_inner.handle_awaiting_on(&options, p1, partial_all, true);
    assert_eq!(
        limiter.usage(),
        1,
        "stale partial-combinator AwaitingOn must not park permit"
    );
    assert!(
        !service_inner.is_suspendable(&p1),
        "stale partial-combinator AwaitingOn must not mark invocation suspendable"
    );

    // Pending command ack guard: an unacked command with requested_ack = true must prevent
    // parking until the partition processor acks it.
    service_inner
        .handle_new_command(
            p1,
            7,
            RawCommand::new(CommandType::Run, Bytes::new()),
            true,
            tokio::time::Instant::now(),
        )
        .await;
    let _ = effects_rx.try_recv();
    service_inner.handle_awaiting_on(&options, p1, awaiting_id(2), true);
    assert_eq!(
        limiter.usage(),
        1,
        "must not park permit while a requested command ack is still pending"
    );
    service_inner.handle_stored_command_ack(&options, p1, 7);
    let (recv_id, recv_n) = notif_rx.recv().await.unwrap();
    assert_eq!((recv_id, recv_n), (p1, Notification::CommandAck(7)));

    // --- 3. Contended fallback: notification arrives while slot is saturated -> clean suspension
    service_inner.handle_awaiting_on(&options, p1, awaiting_id(2), true);
    assert_eq!(limiter.usage(), 0);

    let c2 = InvocationId::mock_random();
    start_in_scope(&mut service_inner, c2);
    assert_eq!(limiter.usage(), 1);

    // Notification for p1 while c2 holds the only slot -> closes p1's channel cleanly!
    service_inner.handle_notification(&options, p1, 3, NotificationId::CompletionId(2));
    assert_eq!(limiter.usage(), 1);
    assert_eq!(closed_rx.recv().await.unwrap(), p1);

    // Closed-stream guard: once c2 frees the slot, a subsequent notification arriving for
    // already-closing p1 must NOT re-acquire a wasted slot!
    service_inner
        .handle_invocation_task_closed(c2, tokio::time::Instant::now())
        .await;
    let _ = effects_rx.try_recv();
    assert_eq!(closed_rx.recv().await.unwrap(), c2);
    assert_eq!(limiter.usage(), 0);

    service_inner.handle_notification(&options, p1, 4, NotificationId::CompletionId(3));
    assert_eq!(
        limiter.usage(),
        0,
        "notification to an already-closing parked stream must not re-acquire a wasted slot"
    );

    // Dropping p1 on SuspendedV3 must NOT double-release the already-parked LimitKeyConcurrency.
    service_inner
        .handle_invocation_task_suspended_v3(p1, awaiting_id(2), tokio::time::Instant::now())
        .await;
    let _ = effects_rx.try_recv();
    assert_eq!(
        limiter.usage(),
        0,
        "suspending a parked invocation must not double-release LimitKeyConcurrency"
    );

    // --- 4. Transient error while parked forces RetryViaScheduler (EffectKind::Yield)
    let p2 = InvocationId::mock_random();
    start_in_scope(&mut service_inner, p2);
    service_inner.handle_awaiting_on(&options, p2, awaiting(), true);
    assert_eq!(limiter.usage(), 0);

    service_inner
        .handle_invocation_task_failed(
            p2,
            InvokerError::UnexpectedResponse(http::StatusCode::SERVICE_UNAVAILABLE),
            LocalMemoryPool::unlimited(),
            tokio::time::Instant::now(),
        )
        .await;
    let effect = effects_rx
        .try_recv()
        .expect("transient error while parked must emit Yield");
    assert!(
        matches!(
            *effect.effect,
            Effect {
                invocation_id,
                kind: EffectKind::Yield { .. },
            } if invocation_id == p2
        ),
        "expected EffectKind::Yield for parked attempt failure, got {:?}",
        effect.effect
    );
    assert!(
        service_inner
            .invocation_state_machine_manager
            .resolve_invocation(&p2)
            .is_none(),
        "parked failure must not enter WaitingRetry without a permit"
    );
    assert_eq!(closed_rx.recv().await.unwrap(), p2);
    assert_eq!(limiter.usage(), 0);

    // --- 5. Parked stream reporting suspendable=false under saturation suspends cleanly
    let p3 = InvocationId::mock_random();
    start_in_scope(&mut service_inner, p3);
    service_inner.handle_awaiting_on(&options, p3, awaiting(), true);
    assert_eq!(limiter.usage(), 0);

    let c3 = InvocationId::mock_random();
    start_in_scope(&mut service_inner, c3);
    assert_eq!(limiter.usage(), 1);

    service_inner.handle_awaiting_on(&options, p3, awaiting(), false);
    assert_eq!(closed_rx.recv().await.unwrap(), p3);
    assert_eq!(limiter.usage(), 1);

    service_inner
        .handle_invocation_task_suspended_v3(p3, awaiting(), tokio::time::Instant::now())
        .await;
    service_inner
        .handle_invocation_task_closed(c3, tokio::time::Instant::now())
        .await;
    assert_eq!(limiter.usage(), 0);

    // --- 6. Live-reloadable kill-switch: disable_eager_suspension = true disables both
    //        eager stream suspension AND permit parking, and restores an already-parked permit
    //        on the next AwaitingOn after live-reload from enabled -> disabled.
    let mut eager_off = InvokerOptions::default();
    eager_off.disable_eager_suspension = true;
    let p4 = InvocationId::mock_random();
    start_in_scope(&mut service_inner, p4);
    assert_eq!(limiter.usage(), 1);
    service_inner.handle_awaiting_on(&eager_off, p4, awaiting_id(4), true);
    assert_eq!(
        limiter.usage(),
        1,
        "disable_eager_suspension=true must act as kill-switch for permit parking too"
    );
    assert!(
        !service_inner.is_suspendable(&p4),
        "disable_eager_suspension=true must prevent eager stream suspension marking"
    );
    // Now park while enabled, then live-reload to disabled and receive AwaitingOn -> restores permit.
    service_inner.handle_awaiting_on(&options, p4, awaiting_id(4), true);
    assert_eq!(limiter.usage(), 0);
    assert!(service_inner.is_suspendable(&p4));
    service_inner.handle_awaiting_on(&eager_off, p4, awaiting_id(4), true);
    assert_eq!(
        limiter.usage(),
        1,
        "live-reloading disable_eager_suspension=true must restore an already-parked permit"
    );
    assert!(!service_inner.is_suspendable(&p4));
    service_inner
        .handle_invocation_task_closed(p4, tokio::time::Instant::now())
        .await;
    assert_eq!(limiter.usage(), 0);
}

// =============================================================================
// Direction 1: Quint ITF -> Rust Model-Based Conformance Replay
// =============================================================================
//
// Parses unmodified Quint `--out-itf` JSON traces generated from
// `specs/scheduler/permit_lifecycle.qnt` and replays every `lastEvent` against
// the real `ServiceInner` + `InvocationStateMachineManager` + `TestScopeLimiter`,
// asserting exact `scopeUsage`, `markedSuspendable`, and permit-ownership
// correspondence at every single step.

#[derive(Debug, Clone)]
enum Json {
    Null,
    Bool(bool),
    Int(i64),
    Str(String),
    Arr(Vec<Json>),
    Obj(BTreeMap<String, Json>),
}

impl Json {
    fn parse(input: &str) -> Result<Self, String> {
        let mut p = JsonParser {
            bytes: input.as_bytes(),
            pos: 0,
        };
        let v = p.parse_value()?;
        p.skip_ws();
        if p.pos != p.bytes.len() {
            return Err(format!("trailing bytes at {}", p.pos));
        }
        Ok(v)
    }

    fn as_obj(&self) -> &BTreeMap<String, Json> {
        match self {
            Json::Obj(m) => m,
            other => panic!("expected Json::Obj, got {other:?}"),
        }
    }

    fn as_arr(&self) -> &[Json] {
        match self {
            Json::Arr(a) => a,
            other => panic!("expected Json::Arr, got {other:?}"),
        }
    }

    fn as_str(&self) -> &str {
        match self {
            Json::Str(s) => s,
            other => panic!("expected Json::Str, got {other:?}"),
        }
    }

    fn as_bool(&self) -> bool {
        match self {
            Json::Bool(b) => *b,
            other => panic!("expected Json::Bool, got {other:?}"),
        }
    }

    /// Reads an ITF integer (`{"#bigint": "42"}` or bare JSON int).
    fn as_itf_int(&self) -> i64 {
        match self {
            Json::Int(i) => *i,
            Json::Obj(m) => m
                .get("#bigint")
                .expect("expected #bigint")
                .as_str()
                .parse::<i64>()
                .expect("valid bigint"),
            other => panic!("expected ITF int, got {other:?}"),
        }
    }
}

struct JsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_whitespace() {
            self.pos += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn parse_value(&mut self) -> Result<Json, String> {
        self.skip_ws();
        match self.peek() {
            Some(b'{') => self.parse_obj(),
            Some(b'[') => self.parse_arr(),
            Some(b'"') => self.parse_str().map(Json::Str),
            Some(b't') => {
                self.expect_bytes(b"true")?;
                Ok(Json::Bool(true))
            }
            Some(b'f') => {
                self.expect_bytes(b"false")?;
                Ok(Json::Bool(false))
            }
            Some(b'n') => {
                self.expect_bytes(b"null")?;
                Ok(Json::Null)
            }
            Some(b'-') | Some(b'0'..=b'9') => self.parse_int(),
            other => Err(format!("unexpected byte {other:?} at {}", self.pos)),
        }
    }

    fn expect_bytes(&mut self, expected: &[u8]) -> Result<(), String> {
        if self.bytes[self.pos..].starts_with(expected) {
            self.pos += expected.len();
            Ok(())
        } else {
            Err(format!("expected {:?} at {}", expected, self.pos))
        }
    }

    fn parse_str(&mut self) -> Result<String, String> {
        self.pos += 1; // opening '"'
        let mut out = String::new();
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            self.pos += 1;
            match b {
                b'"' => return Ok(out),
                b'\\' => {
                    let esc = self.bytes[self.pos];
                    self.pos += 1;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        _ => return Err(format!("unsupported escape \\{} at {}", esc, self.pos)),
                    }
                }
                _ => out.push(b as char),
            }
        }
        Err("unterminated string".to_string())
    }

    fn parse_int(&mut self) -> Result<Json, String> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
            self.pos += 1;
        }
        let s = std::str::from_utf8(&self.bytes[start..self.pos]).map_err(|e| e.to_string())?;
        s.parse::<i64>().map(Json::Int).map_err(|e| e.to_string())
    }

    fn parse_arr(&mut self) -> Result<Json, String> {
        self.pos += 1; // '['
        let mut items = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(Json::Arr(items));
        }
        loop {
            items.push(self.parse_value()?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(Json::Arr(items));
                }
                other => return Err(format!("expected ',' or ']', got {other:?}")),
            }
        }
    }

    fn parse_obj(&mut self) -> Result<Json, String> {
        self.pos += 1; // '{'
        let mut map = BTreeMap::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(Json::Obj(map));
        }
        loop {
            self.skip_ws();
            let k = self.parse_str()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(format!("expected ':' at {}", self.pos));
            }
            self.pos += 1;
            let v = self.parse_value()?;
            map.insert(k, v);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(Json::Obj(map));
                }
                other => return Err(format!("expected ',' or '}}', got {other:?}")),
            }
        }
    }
}

/// Replays every Quint ITF trace in `specs/scheduler/traces/*.itf.json` step-by-step against the
/// real `ServiceInner` + `InvocationStateMachineManager` + `TestScopeLimiter`, asserting exact
/// state correspondence (`scopeUsage`, `markedSuspendable`, permit ownership) at every step.
#[test(restate_core::test(flavor = "local"))]
async fn quint_itf_conformance_replay() {
    let traces_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../specs/scheduler/traces");
    let mut trace_paths: Vec<PathBuf> = fs::read_dir(&traces_dir)
        .expect("specs/scheduler/traces directory must exist")
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.to_string_lossy().ends_with(".itf.json"))
        .collect();
    trace_paths.sort();
    assert!(
        !trace_paths.is_empty(),
        "expected at least one .itf.json fixture in {traces_dir:?}"
    );

    let options = InvokerOptions::default();
    let scope = Scope::try_non_interned("tenants").unwrap();
    let limit_key: LimitKey<ReString> = "t1".parse().unwrap();
    let awaiting_id = |cid: u32| UnresolvedFuture::Single(NotificationId::CompletionId(cid));
    let awaiting = || awaiting_id(1);

    let mut total_steps = 0usize;

    for path in &trace_paths {
        let raw = fs::read_to_string(path).expect("read ITF trace");
        let root = Json::parse(&raw).expect("parse ITF JSON");
        let root_obj = root.as_obj();
        let vars: Vec<String> = root_obj
            .get("vars")
            .unwrap()
            .as_arr()
            .iter()
            .map(|v| v.as_str().to_string())
            .collect();
        let find_var = |suffix: &str| {
            vars.iter()
                .find(|v| v.ends_with(suffix))
                .unwrap_or_else(|| panic!("missing var ending with {suffix} in {path:?}"))
                .clone()
        };
        let event_key = find_var("::lastEvent");
        let usage_key = find_var("::scopeUsage");
        let invs_key = find_var("::invs");

        let states = root_obj.get("states").unwrap().as_arr();
        // Infer concurrency limit C from max observed scopeUsage (2 in all fixed configs).
        let concurrency_limit = states
            .iter()
            .map(|s| s.as_obj().get(&usage_key).unwrap().as_itf_int() as usize)
            .max()
            .unwrap_or(2)
            .max(2);

        let runner =
            |_: InvocationId,
             _: InvocationTarget,
             _: EmptyStorageReader,
             _: fair_channel::Sender<InvocationTaskOutput>,
             mut notifications: mpsc::UnboundedReceiver<Notification>| async move {
                while notifications.recv().await.is_some() {}
            };
        let (_, _status_tx, mut effects_rx, mut service_inner) = ServiceInner::mock(
            runner,
            MockSchemas(
                Some(RetryPolicy::fixed_delay(Duration::from_millis(10), None)),
                None,
            ),
            EmptyStorageReader,
        );
        let limiter = TestScopeLimiter::new(concurrency_limit);
        service_inner
            .invocation_state_machine_manager
            .set_permit_parker(limiter.clone());

        let mut model_to_rust_id: HashMap<i64, InvocationId> = HashMap::new();
        let mut next_completion_id: u32 = 100;
        let mut pending_run_completion_id: HashMap<i64, u32> = HashMap::new();
        let get_rust_id = |map: &mut HashMap<i64, InvocationId>, model_id: i64| -> InvocationId {
            *map.entry(model_id)
                .or_insert_with(InvocationId::mock_random)
        };

        for (step_idx, state) in states.iter().enumerate() {
            let state_obj = state.as_obj();
            let ev = state_obj.get(&event_key).unwrap().as_obj();
            let tag = ev.get("tag").unwrap().as_str();
            let val = ev.get("value").unwrap();

            match tag {
                "EvInit" | "EvEnqueueParent" | "EvQueueBlocked" | "EvParentSpawnChildren" => {
                    // Queue/child-spawn steps live on the scheduler/PP side; no ISM mutation yet.
                }
                "EvScheduleFromQueue" => {
                    let inv_id = val.as_obj().get("invId").unwrap().as_itf_int();
                    let rid = get_rust_id(&mut model_to_rust_id, inv_id);
                    let permit = limiter.acquire_permit(&scope, &limit_key);
                    service_inner.handle_vqueue_invoke(
                        &options,
                        VQueueInvokeCommand {
                            qid: VQueueId::custom(rid.partition_key(), rid.to_string()),
                            permit,
                            invocation_id: rid,
                            fencing_token: step_idx as u32,
                            invocation_target: InvocationTarget::mock_service(),
                            limit_key: limit_key.clone(),
                            idempotency_key: None,
                        },
                    );
                    service_inner.handle_pinned_deployment(
                        rid,
                        PinnedDeployment::new(DeploymentId::default(), ServiceProtocolVersion::V7),
                        false,
                    );
                }
                "EvParentEnterAwait" => {
                    let inv_id = val.as_obj().get("invId").unwrap().as_itf_int();
                    let rid = get_rust_id(&mut model_to_rust_id, inv_id);
                    service_inner.handle_awaiting_on(&options, rid, awaiting(), true);
                }
                "EvProposeRunCompletion" => {
                    let inv_id = val.as_obj().get("invId").unwrap().as_itf_int();
                    let requested_ack = val.as_obj().get("requestedAck").unwrap().as_bool();
                    let rid = get_rust_id(&mut model_to_rust_id, inv_id);
                    let cid = next_completion_id;
                    next_completion_id += 1;
                    pending_run_completion_id.insert(inv_id, cid);
                    service_inner
                        .handle_new_notification_proposal(
                            rid,
                            encode_run_completion_proposal(cid),
                            requested_ack,
                            tokio::time::Instant::now(),
                        )
                        .await;
                    let _ = effects_rx.try_recv();
                }
                "EvBuggyAwaitingOnDuringRunAck" => {
                    let inv_id = val.as_obj().get("invId").unwrap().as_itf_int();
                    let expected_marked = val.as_obj().get("marked").unwrap().as_bool();
                    let rid = get_rust_id(&mut model_to_rust_id, inv_id);
                    service_inner.handle_awaiting_on(&options, rid, awaiting(), true);
                    assert_eq!(
                        service_inner.is_suspendable(&rid),
                        expected_marked,
                        "step {step_idx} in {path:?}: buggy AwaitingOn marking mismatch"
                    );
                }
                "EvAckRunCompletion" => {
                    let inv_id = val.as_itf_int();
                    let rid = get_rust_id(&mut model_to_rust_id, inv_id);
                    let cid = pending_run_completion_id
                        .remove(&inv_id)
                        .expect("ack without matching proposal");
                    service_inner.handle_notification(
                        &options,
                        rid,
                        step_idx as u32,
                        NotificationId::CompletionId(cid),
                    );
                }
                "EvNonAwaitedNotify" => {
                    let parent_id = val.as_obj().get("parentId").unwrap().as_itf_int();
                    let outcome = val.as_obj().get("outcome").unwrap().as_str();
                    let rid = get_rust_id(&mut model_to_rust_id, parent_id);
                    service_inner.handle_notification(
                        &options,
                        rid,
                        step_idx as u32,
                        NotificationId::CompletionId(200),
                    );
                    if outcome == "parked_suspended" {
                        // Stream closed due to contention -> task completes suspension.
                        service_inner
                            .handle_invocation_task_suspended_v3(
                                rid,
                                awaiting(),
                                tokio::time::Instant::now(),
                            )
                            .await;
                        let _ = effects_rx.try_recv();
                    }
                }
                "EvChildComplete" => {
                    let child_id = val.as_obj().get("childId").unwrap().as_itf_int();
                    let rid = get_rust_id(&mut model_to_rust_id, child_id);
                    service_inner
                        .handle_invocation_task_closed(rid, tokio::time::Instant::now())
                        .await;
                    let _ = effects_rx.try_recv();
                }
                "EvNotifyParent" => {
                    let parent_id = val.as_obj().get("parentId").unwrap().as_itf_int();
                    let outcome = val.as_obj().get("outcome").unwrap().as_str();
                    let rid = get_rust_id(&mut model_to_rust_id, parent_id);
                    match outcome {
                        "warm_reacquired" | "warm_held" => {
                            service_inner.handle_notification(
                                &options,
                                rid,
                                step_idx as u32,
                                NotificationId::CompletionId(1),
                            );
                        }
                        "parked_to_queue" => {
                            service_inner.handle_notification(
                                &options,
                                rid,
                                step_idx as u32,
                                NotificationId::CompletionId(1),
                            );
                            service_inner
                                .handle_invocation_task_suspended_v3(
                                    rid,
                                    awaiting(),
                                    tokio::time::Instant::now(),
                                )
                                .await;
                            let _ = effects_rx.try_recv();
                        }
                        "suspended_wakeup" => {
                            // Partition processor wakes suspended invocation into Q_p; no ISM yet.
                        }
                        other => panic!("unexpected EvNotifyParent outcome: {other}"),
                    }
                }
                "EvInactivityTimeout" => {
                    let inv_id = val.as_itf_int();
                    let rid = get_rust_id(&mut model_to_rust_id, inv_id);
                    service_inner
                        .handle_invocation_task_suspended_v3(
                            rid,
                            awaiting(),
                            tokio::time::Instant::now(),
                        )
                        .await;
                    let _ = effects_rx.try_recv();
                }
                "EvParkedAttemptFailed" => {
                    let inv_id = val.as_itf_int();
                    let rid = get_rust_id(&mut model_to_rust_id, inv_id);
                    service_inner
                        .handle_invocation_task_failed(
                            rid,
                            InvokerError::UnexpectedResponse(http::StatusCode::SERVICE_UNAVAILABLE),
                            LocalMemoryPool::unlimited(),
                            tokio::time::Instant::now(),
                        )
                        .await;
                    let effect = effects_rx
                        .try_recv()
                        .expect("EvParkedAttemptFailed must emit Yield effect");
                    assert!(
                        matches!(
                            *effect.effect,
                            Effect {
                                kind: EffectKind::Yield { .. },
                                ..
                            }
                        ),
                        "step {step_idx} in {path:?}: expected Yield on parked failure"
                    );
                }
                "EvParentComplete" => {
                    let inv_id = val.as_itf_int();
                    let rid = get_rust_id(&mut model_to_rust_id, inv_id);
                    service_inner
                        .handle_invocation_task_closed(rid, tokio::time::Instant::now())
                        .await;
                    let _ = effects_rx.try_recv();
                }
                other => panic!("unhandled Quint event tag: {other}"),
            }

            // Assert exact state correspondence with Quint after EVERY step!
            let expected_usage = state_obj.get(&usage_key).unwrap().as_itf_int() as usize;
            assert_eq!(
                limiter.usage(),
                expected_usage,
                "step {step_idx} ({tag}) in {path:?}: scopeUsage diverged from Quint model"
            );

            let invs_entries = state_obj
                .get(&invs_key)
                .unwrap()
                .as_obj()
                .get("#map")
                .unwrap()
                .as_arr();
            for pair in invs_entries {
                let pair_arr = pair.as_arr();
                let model_id = pair_arr[0].as_itf_int();
                let inv_obj = pair_arr[1].as_obj();
                let phase = inv_obj
                    .get("phase")
                    .unwrap()
                    .as_obj()
                    .get("tag")
                    .unwrap()
                    .as_str();
                let expected_marked = inv_obj.get("markedSuspendable").unwrap().as_bool();

                if let Some(&rid) = model_to_rust_id.get(&model_id) {
                    let is_registered = service_inner
                        .invocation_state_machine_manager
                        .resolve_invocation(&rid)
                        .is_some();
                    match phase {
                        "Executing" | "RunAckPending" | "AwaitingHeld" | "AwaitingParked" => {
                            assert!(
                                is_registered,
                                "step {step_idx} ({tag}) in {path:?}: inv {model_id} in phase {phase} must be registered in ISM"
                            );
                            assert_eq!(
                                service_inner.is_suspendable(&rid),
                                expected_marked,
                                "step {step_idx} ({tag}) in {path:?}: inv {model_id} markedSuspendable mismatch"
                            );
                        }
                        "Queued" | "Suspended" | "Completed" => {
                            assert!(
                                !is_registered,
                                "step {step_idx} ({tag}) in {path:?}: inv {model_id} in phase {phase} must not be registered in ISM"
                            );
                        }
                        other => panic!("unknown Quint phase {other}"),
                    }
                }
            }

            total_steps += 1;
        }
    }

    assert!(
        total_steps >= 100,
        "expected >= 100 replayed Quint ITF steps across fixtures, got {total_steps}"
    );
}
