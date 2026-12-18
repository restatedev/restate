// -*- mode: Bluespec; -*-
//
// =============================================================================
// Restate VQueues Scheduler & Invoker Concurrency Permit Lifecycle
// =============================================================================
//
// A literate formal specification of how Restate's per-scope concurrency limiter
// (`crates/vqueues/src/scheduler/resource_manager/user_limiter.rs`) interacts
// with the invoker's invocation state machine
// (`crates/invoker-impl/src/invocation_state_machine.rs`) when parent handlers
// call child handlers in the same concurrency scope and await their results.
//
// ## Why this specification exists
//
// In Restate v1.8.2, a production cluster can enter a *metastable* (bistable)
// low-throughput state after a transient traffic spike and stay trapped there
// indefinitely even after offered load returns to normal.
//
// The root cause is **hold-and-wait across durable await points**:
//
//   1. All invocations in a scope map to the same partition (`scope.partition_key`)
//      and compete for the same `UserLimiter` concurrency budget `C`.
//   2. A running parent holds its `LimitKeyConcurrency` permit inside its
//      `InvocationStateMachine` (`ReservedResources`) until the attempt ends or
//      suspends—even while user code is completely idle waiting on child calls.
//   3. If a burst fills all `C` slots with waiting parents, no child can acquire
//      a slot until a parent gives one up after `T_hold` (`inactivity_timeout`,
//      default 60s, or `EAGER_SUSPENSION_MIN_IDLE = 200ms` when eager suspension
//      is active on V7+ preemptable handlers).
//   4. When a slot finally opens, `UserLimiter::waiters` wakes blocked vqueues in
//      FIFO round-robin. Whenever `k * Mp >= 2 * Mc` (e.g., 1 parent service
//      calling `k >= 2` children on 1 child service), fresh parents steal freed
//      slots fast enough to prevent the child queue from catching up to in-flight
//      parents. Throughput stays pinned near `C / T_hold` (or `C / ((k-1)*T_hold)`)
//      until offered load drops below `C / T_hold` and drains the entire parent
//      backlog.
//
// Separately, in v1.8.2's eager-suspension guard (`try_mark_suspendable`,
// `invocation_state_machine.rs:466,727`), the invoker only blocks marking an
// invocation suspendable for pending `ProposeRunCompletion` proposals when the
// SDK set `requested_ack = true`. When `requested_ack = false`, an invocation
// waiting on the partition processor to store its `ctx.run` result can be
// prematurely marked suspendable—amplifying partition CPU load whenever PP ack
// latency exceeds 200ms.
//
// ## How to model-check metastability cleanly
//
// A naive temporal liveness check (`eventuallyAllCompleted`) *passes* on a
// metastable system when finite timeouts exist, because throughput is `C/60s > 0`
// rather than strictly zero!
//
// We use two formal reductions that expose the bug crisply in TLC & Apalache:
//
//   1. **Infinite-timeout reduction (`ENABLE_INACTIVITY_TIMEOUT = false`):**
//      Removing the timeout escape hatch collapses the metastable attractor into
//      a *classical deadlock* (zero progress). Any genuine structural fix must be
//      deadlock-free and live even when `T_inact = infinity`.
//   2. **No-slot-inversion safety invariant (`noSlotInversion`):**
//      Even with finite timeouts enabled, we forbid reaching a state where all `C`
//      concurrency permits are held by idle `Awaiting` invocations while runnable
//      work is queued behind the same limit.
//
// ## The Fix: Permit Parking on `AwaitingOn` (Option A)
//
// Inspired by structured concurrency and coroutine schedulers (Go/Tokio/Erlang):
// **an invocation parked at an `await` point is not executing user code and
// should not hold a user concurrency permit.**
//
//   - When a V7+ preemptable handler reports `AwaitingOn(executing_side_effects=false)`
//     AND `journal_tracker` has **zero** unacked proposals (closing the Q3
//     `requested_ack = false` gap too!), the invoker **parks** (releases) the
//     `LimitKeyConcurrency` permit back to `ResourceManager` immediately while
//     keeping the HTTP/2 stream warm.
//   - When a completion notification arrives for that parked invocation, the
//     invoker synchronously tries to **re-acquire** a `LimitKeyConcurrency` permit
//     on the same partition thread:
//       * If capacity is available (`scopeUsage < C`): re-acquire and forward the
//         notification immediately (**zero replay!**).
//       * If the limit is full (`scopeUsage == C`): close `notifications_tx` so
//         the invocation cleanly transitions to `Suspended` and re-enqueues into
//         its vqueue (with no double-release of the already-parked permit).
//
// This single, purely in-memory change makes slot inversion and parent-child
// starvation **unrepresentable** for V7+ preemptable handlers, with zero
// RocksDB/WAL format changes and zero replay overhead when uncontended.
//
// ## Transition Summary (Permit Ownership Table)
//
// | Event                        | Pre-phase       | Post-phase                  | User Permit (`scopeUsage`)  |
// |------------------------------|-----------------|-----------------------------|-----------------------------|
// | `EvEnqueueParent`            | (new)           | `Queued`                    | 0 -> 0                      |
// | `EvScheduleFromQueue`        | `Queued`        | `Executing`                 | 0 -> +1 (requires `< C`)    |
// | `EvParentSpawnChildren`      | `Executing`     | `Executing` (+`k` `Queued`) | held -> held                |
// | `EvParentEnterAwait` (v1.8.2)| `Executing`     | `AwaitingHeld`              | held -> held (BUG!)         |
// | `EvParentEnterAwait` (Fix)   | `Executing`     | `AwaitingParked`            | held -> -1 (parked!)        |
// | `EvProposeRunCompletion`     | `Executing`     | `RunAckPending`             | held -> held                |
// | `EvBuggyAwaitingOnDuringRun` | `RunAckPending` | `RunAckPending`             | held -> held (guarded!)     |
// | `EvAckRunCompletion`         | `RunAckPending` | `Executing`                 | held -> held                |
// | `EvNonAwaitedNotify` (Fix)   | `AwaitingParked`| `Executing` (if `< C`)      | 0 -> +1 (warm re-acquire)   |
// |                              |                 | `Suspended` (if `== C`)     | 0 -> 0  (no double-release) |
// | `EvChildComplete`            | `Executing`     | `Completed`                 | held -> -1                  |
// | `EvNotifyParent` (Fix)       | `AwaitingParked`| `Executing` (if `< C`)      | 0 -> +1 (zero replay!)      |
// |                              |                 | `Queued` (if `== C`)        | 0 -> 0  (no double-release) |
// | `EvParentComplete`           | `Executing`     | `Completed`                 | held -> -1                  |
// | `EvInactivityTimeout` (Fix)  | `AwaitingParked`| `Suspended`                 | 0 -> 0  (no double-release) |
// | `EvParkedAttemptFailed` (Fix)| `AwaitingParked`| `Queued` (retry via sched)  | 0 -> 0  (no double-release) |
//
// ## Abstractions, Assumptions & Non-Modelled Behaviour
//
// Every formal model has a trust boundary. This spec exhaustively verifies
// permit conservation, hold-and-wait elimination, Q3 proposal gating, and
// absence of parent-child slot deadlock under the following explicit scope:
//
// - **Asynchronous wake vs synchronous waiter pop**: In Rust,
//   `ResourceManagerPermitParker::park_limit_key_permit` pops waiters from
//   `UserLimiter` immediately and signals `ResourceManagerUpdate::WakeParkedWaiters`.
//   To prevent a warm re-acquire from stealing a slot during that async wake
//   window, `try_reacquire_limit_key_permit` refuses re-acquisition whenever
//   `pending_woken` is non-empty or any ancestor level has queued waiters.
// - **Stale `AwaitingOn` staleness fence**: In Rust, `try_mark_suspendable`
//   (from #6339) and permit parking check `journal_tracker.acked_any_notification_in`
//   so a late `AwaitingOn` racing behind an already-forwarded notification never
//   suspends or parks actively running user code. The model assumes non-stale awaits.
// - **Unacked notifications and command acks**: Both the model (`unackedProposal`)
//   and Rust (`journal_tracker.has_unacked_notifications()` plus
//   `command_acks_to_propagate.is_empty()`) gate marking/parking on pending acks
//   from the partition processor.
// - **Node-wide `InvokerConcurrency` & eager suspension**: Warm parked streams
//   still hold a node-wide `InvokerConcurrency` slot and remain indexed for
//   `InvokerConcurrency` eager suspension (`EAGER_SUSPENSION_MIN_IDLE = 200ms`);
//   this model focuses on the per-scope `LimitKeyConcurrency` pool.
// - **SDK re-reporting `AwaitingOn` after non-awaited notifications**: Matches
//   the existing v1.8.2 assumption (`invocation_state_machine.rs:148-151`).
// - **Subsumption of `noSlotInversion`**: Under Option A (`PARK_PERMIT_ON_AWAIT
//   = true`), `noHoldAndWait` directly implies `noSlotInversion`; both remain
//   explicit so `v182_buggy` exhibits the slot-inversion counterexample while
//   `v182_fixed*` proves the stronger hold-and-wait invariant.
// =============================================================================

module permit_lifecycle {

  // ---------------------------------------------------------------------------
  // Model parameters
  // ---------------------------------------------------------------------------

  /// Shared scope concurrency limit `C` (e.g. `scope1 = C` in `UserLimiter`).
  const CONCURRENCY_LIMIT: int

  /// Number of parallel child calls each parent makes and awaits (`k`).
  const CHILDREN_PER_PARENT: int

  /// Upper bound on total root parent invocations spawned in a finite check.
  const MAX_PARENTS: int

  /// Feature flag: `false` reproduces Restate v1.8.2 (parent holds its user
  /// concurrency permit while awaiting children); `true` enables permit parking
  /// (release the execution permit on `AwaitingOn` while keeping stream warm).
  const PARK_PERMIT_ON_AWAIT: bool

  /// Feature flag (requires `PARK_PERMIT_ON_AWAIT = true`):
  ///   - `false` (Option 1 — global warm permit parking): any queued invocation
  ///     (child OR sibling parent) can use a parked slot. Eliminates slot
  ///     deadlock with zero replays, but allows `openParentStreams > C` (breaks
  ///     `siblingConcurrencyBound`, matching E2E `ConcurrencyLimitTest`).
  ///   - `true`  (Option 3 — parent-child slot lending / structured concurrency):
  ///     a parked parent lends its execution slot to children while still
  ///     counting against root-parent admission (`openParentStreams <= C`).
  ///     Satisfies BOTH `allSafetyInvariants` AND `siblingConcurrencyBound`!
  const SLOT_LENDING: bool

  /// Feature flag: `false` reproduces v1.8.2's `try_mark_suspendable` gap
  /// (only blocks when `requested_ack == true`); `true` checks all unacked
  /// proposed run completions (`journal_tracker`), regardless of `requested_ack`.
  const GUARD_ALL_PROPOSALS: bool

  /// Whether the `inactivity_timeout` fallback transition is enabled.
  /// Set to `false` for the infinite-timeout reduction (`T_inact = infinity`):
  /// any hold-and-wait metastability then manifests as a hard deadlock!
  const ENABLE_INACTIVITY_TIMEOUT: bool

  // ---------------------------------------------------------------------------
  // Domain types
  // ---------------------------------------------------------------------------

  /// Invocation role in the parent -> child call graph.
  type InvKind =
    | Parent
    | Child

  /// Lifecycle phase of an invocation across vqueue + invoker.
  ///
  /// Crucially, notice the split between:
  ///   - `AwaitingHeld`:   v1.8.2 behavior — waiting on children while STILL
  ///                       holding a `LimitKeyConcurrency` permit.
  ///   - `AwaitingParked`: Fixed behavior  — waiting on children on a warm
  ///                       HTTP/2 stream with its user permit RELEASED.
  type InvPhase =
    | Queued          // Sitting in its vqueue inbox, holds NO permit
    | Executing       // Running user code on deployment, HOLDS user permit
    | RunAckPending   // Sent ProposeRunCompletion, waiting for PP ack, HOLDS permit
    | AwaitingHeld    // Legacy: idle at await point, STILL HOLDS user permit
    | AwaitingParked  // Fixed:  idle at await point, warm stream, NO user permit
    | Suspended       // Stream closed, parked in Stage::Suspended, NO permit
    | Completed       // Finished, NO permit

  /// Record representing one invocation (parent or child) in the shared scope.
  type Invocation = {
    id: int,
    kind: InvKind,
    // Original creation order (`EntryKey.run_at` / `seq`), preserved across
    // suspend and `wake_up(..., run_at = None)` (`state_machine/mod.rs:5368`).
    createdOrder: int,
    phase: InvPhase,
    // Parent ID for children (`-1` for root parents).
    parentId: int,
    // Whether a parent has already spawned its `CHILDREN_PER_PARENT` children.
    childrenSpawned: bool,
    // How many of this parent's children have completed & notified it.
    childrenDone: int,
    // Whether this invocation has an unacked `ProposeRunCompletion` in flight
    // to the partition processor (`journal_tracker`).
    unackedProposal: bool,
    // Whether the SDK set `requested_ack = true` on `ProposeRunCompletion`.
    proposalRequestedAck: bool,
    // Whether the invoker currently considers this invocation suspendable
    // (`SuspendableMark` in `InvocationStateMachine`).
    markedSuspendable: bool,
    // Whether this parent has already received a non-awaited notification
    // (e.g. `CallInvocationIdCompletion` right after `CallCommand`) while waiting.
    nonAwaitedReceived: bool,
  }

  /// Observable transition event (used for both Quint -> Rust MBT replay and
  /// Rust -> Quint trace validation).
  type Event =
    | EvInit
    | EvEnqueueParent(int)
    | EvScheduleFromQueue({ vq: str, invId: int })
    | EvQueueBlocked(str)
    | EvParentSpawnChildren(int)
    | EvParentEnterAwait({ invId: int, parked: bool })
    | EvProposeRunCompletion({ invId: int, requestedAck: bool })
    | EvBuggyAwaitingOnDuringRunAck({ invId: int, marked: bool })
    | EvAckRunCompletion(int)
    | EvNonAwaitedNotify({ parentId: int, outcome: str })
    | EvChildComplete({ childId: int, parentId: int })
    | EvNotifyParent({ parentId: int, outcome: str })
    | EvParentComplete(int)
    | EvInactivityTimeout(int)
    | EvParkedAttemptFailed(int)

  // ---------------------------------------------------------------------------
  // State variables
  // ---------------------------------------------------------------------------

  /// All invocations indexed by ID (`1 .. nextId - 1`).
  var invs: int -> Invocation

  /// Parent vqueue inbox (`Q_p`), kept sorted by `createdOrder` ascending so
  /// resumed parents jump ahead of newer fresh parents (matching `EntryKey`).
  var parentQueue: List[int]

  /// Child vqueue inbox (`Q_c`), FIFO.
  var childQueue: List[int]

  /// `UserLimiter` scope-level FIFO waiter queue (`scope_node.waiters` in
  /// `user_limiter.rs:434,576,619`). Contains `"P"` and/or `"C"`.
  var waiters: List[str]

  /// Current `UserLimiter` concurrency counter for the shared scope.
  var scopeUsage: int

  /// Monotonic ID / creation-order allocator.
  var nextId: int

  /// Total root parents created so far (`<= MAX_PARENTS`).
  var parentsSpawned: int

  /// Most recent transition event (for bi-directional MBT & trace validation).
  var lastEvent: Event

  // ---------------------------------------------------------------------------
  // Pure helpers
  // ---------------------------------------------------------------------------

  /// Whether an invocation in `phase` currently holds a `LimitKeyConcurrency`
  /// permit from `UserLimiter`.
  pure def holdsUserPermit(phase: InvPhase): bool =
    match phase {
      | Executing      => true
      | RunAckPending  => true
      | AwaitingHeld   => true
      | Queued         => false
      | AwaitingParked => false
      | Suspended      => false
      | Completed      => false
    }

  /// Whether an invocation is still running/waiting on an open HTTP/2 stream.
  pure def hasOpenStream(phase: InvPhase): bool =
    match phase {
      | Executing      => true
      | RunAckPending  => true
      | AwaitingHeld   => true
      | AwaitingParked => true
      | Queued         => false
      | Suspended      => false
      | Completed      => false
    }

  /// Check if a string element is present in a list.
  pure def listContainsStr(xs: List[str], elem: str): bool =
    xs.foldl(false, (acc, x) => acc or x == elem)

  /// Remove the first occurrence of `elem` from a list of strings.
  pure def listRemoveStr(xs: List[str], elem: str): List[str] =
    xs.foldl([], (acc, x) => if (x == elem) acc else acc.append(x))

  /// Insert `invId` into `q` sorted ascending by `invs.get(id).createdOrder`.
  /// Mirrors `VQueue` `EntryKey` ordering (`entry.rs:49-57`), where `wake_up`
  /// preserves the original `run_at`/`seq` (`state_machine/mod.rs:5368`).
  pure def insertByCreatedOrder(
    q: List[int],
    invId: int,
    table: int -> Invocation
  ): List[int] = {
    val targetOrder = table.get(invId).createdOrder
    val before = q.select(id => table.get(id).createdOrder < targetOrder)
    val after  = q.select(id => table.get(id).createdOrder >= targetOrder)
    before.append(invId).concat(after)
  }

  /// Count how many invocations in `table` satisfy predicate `p`.
  pure def countInvs(table: int -> Invocation, p: Invocation => bool): int =
    table.keys().fold(0, (acc, id) => if (p(table.get(id))) acc + 1 else acc)

  /// Number of parent invocations currently holding an open HTTP/2 stream on
  /// the SDK endpoint (`Executing`, `RunAckPending`, `AwaitingHeld`, or
  /// `AwaitingParked`). Matches `concurrentBlocks` in E2E `ConcurrencyLimitTest`.
  pure def countOpenParentStreams(table: int -> Invocation): int =
    countInvs(table, inv => inv.kind == Parent and hasOpenStream(inv.phase))

  /// Helper: after freeing 1 execution slot without closing a parent stream
  /// (`parentEnterAwait` park or `childComplete`), wake the eligible waiter.
  /// Under `SLOT_LENDING`, if `openParents == limit`, `"P"` is still blocked on
  /// parent admission so only `"C"` can be woken.
  pure def wakeOnExecutionSlotFreed(ws: List[str], openParents: int, limit: int, lending: bool): List[str] =
    if (lending and openParents == limit) listRemoveStr(ws, "C")
    else popFrontWaiter(ws)

  /// Helper: whether a parked parent may synchronously re-acquire an execution
  /// slot on a warm stream without cutting ahead of eligible waiting vqueues.
  pure def canWarmReacquire(
    usage: int,
    openParents: int,
    ws: List[str],
    limit: int,
    lending: bool
  ): bool =
    usage < limit and (
      if (lending)
        not(listContainsStr(ws, "C")) and (openParents == limit or not(listContainsStr(ws, "P")))
      else
        ws.length() == 0
    )

  /// True if `UserLimiter`'s waiter queue grants turn priority to `vq`:
  /// - If `waiters` is empty, either non-empty queue is eligible.
  /// - If `waiters` is non-empty, only the FIFO head of `waiters` gets woken
  ///   when a permit is released (`user_limiter.rs:576`), OR a queue not
  ///   currently parked in `waiters` may acquire when `scopeUsage < C`.
  pure def canScheduleQueue(vq: str, ws: List[str]): bool =
    if (ws.length() == 0) true
    else ws.head() == vq or not(listContainsStr(ws, vq))

  /// Helper: after releasing 1 permit, pop the front waiter if any (mirroring
  /// `scope_node.waiters.pop_front()` in `user_limiter.rs:576`).
  /// Waiter stays eligible to run in `scheduleParent` / `scheduleChild`.
  pure def popFrontWaiter(ws: List[str]): List[str] =
    if (ws.length() == 0) [] else ws.tail()

  /// Mirrors `InvocationStateMachine::try_mark_suspendable`
  /// (`crates/invoker-impl/src/invocation_state_machine.rs:715-734`).
  ///
  /// - In v1.8.2 (`GUARD_ALL_PROPOSALS = false`): only rejects when
  ///   `unackedProposal and proposalRequestedAck` (corresponding to
  ///   `!run_completion_proposals_to_ack.is_empty()`).
  /// - In Fixed (`GUARD_ALL_PROPOSALS = true`): rejects whenever
  ///   `unackedProposal` is true (corresponding to checking `journal_tracker`).
  pure def canMarkSuspendable(inv: Invocation, guardAll: bool): bool =
    if (not(hasOpenStream(inv.phase))) false
    else if (guardAll) not(inv.unackedProposal)
    else not(inv.unackedProposal and inv.proposalRequestedAck)

  // ---------------------------------------------------------------------------
  // Initial state
  // ---------------------------------------------------------------------------

  action init = all {
    invs' = Map(),
    parentQueue' = [],
    childQueue' = [],
    waiters' = [],
    scopeUsage' = 0,
    nextId' = 1,
    parentsSpawned' = 0,
    lastEvent' = EvInit,
  }

  // ---------------------------------------------------------------------------
  // Actions (1-to-1 with Restate v1.8.2 + Option A transitions)
  // ---------------------------------------------------------------------------

  /// **1. Ingress arrives:** A new root parent invocation enters `Q_p`.
  action enqueueParent = {
    val id = nextId
    val inv = {
      id: id,
      kind: Parent,
      createdOrder: id,
      phase: Queued,
      parentId: -1,
      childrenSpawned: false,
      childrenDone: 0,
      unackedProposal: false,
      proposalRequestedAck: false,
      markedSuspendable: false,
      nonAwaitedReceived: false,
    }
    all {
      parentsSpawned < MAX_PARENTS,
      invs' = invs.put(id, inv),
      parentQueue' = parentQueue.append(id),
      childQueue' = childQueue,
      waiters' = waiters,
      scopeUsage' = scopeUsage,
      nextId' = nextId + 1,
      parentsSpawned' = parentsSpawned + 1,
      lastEvent' = EvEnqueueParent(id),
    }
  }

  /// **2a. Scheduler pops a parent from `Q_p`:**
  /// Acquires 1 scope concurrency permit (`scopeUsage < CONCURRENCY_LIMIT`).
  /// Under `SLOT_LENDING`, also enforces `openParentStreams < CONCURRENCY_LIMIT`
  /// so sibling parents never bypass the scope limit via parked parents.
  action scheduleParent = all {
    parentQueue.length() > 0,
    scopeUsage < CONCURRENCY_LIMIT,
    not(SLOT_LENDING) or countOpenParentStreams(invs) < CONCURRENCY_LIMIT,
    canScheduleQueue("P", waiters),
    {
      val id = parentQueue.head()
      val inv = invs.get(id)
      all {
        inv.phase == Queued,
        invs' = invs.put(id, { ...inv, phase: Executing, markedSuspendable: false }),
        parentQueue' = parentQueue.tail(),
        childQueue' = childQueue,
        waiters' = listRemoveStr(waiters, "P"),
        scopeUsage' = scopeUsage + 1,
        nextId' = nextId,
        parentsSpawned' = parentsSpawned,
        lastEvent' = EvScheduleFromQueue({ vq: "P", invId: id }),
      }
    }
  }

  /// **2b. Scheduler pops a child from `Q_c`:**
  /// Acquires 1 scope concurrency permit (`scopeUsage < CONCURRENCY_LIMIT`).
  action scheduleChild = all {
    childQueue.length() > 0,
    scopeUsage < CONCURRENCY_LIMIT,
    canScheduleQueue("C", waiters),
    {
      val id = childQueue.head()
      val inv = invs.get(id)
      all {
        inv.phase == Queued,
        invs' = invs.put(id, { ...inv, phase: Executing, markedSuspendable: false }),
        parentQueue' = parentQueue,
        childQueue' = childQueue.tail(),
        waiters' = listRemoveStr(waiters, "C"),
        scopeUsage' = scopeUsage + 1,
        nextId' = nextId,
        parentsSpawned' = parentsSpawned,
        lastEvent' = EvScheduleFromQueue({ vq: "C", invId: id }),
      }
    }
  }

  /// **2c. A non-empty queue attempts to schedule while blocked on capacity:**
  /// Joins the back of `UserLimiter`'s FIFO `waiters` list (`user_limiter.rs:619`).
  action blockQueue(vq: str): bool = all {
    not(listContainsStr(waiters, vq)),
    if (vq == "P")
      parentQueue.length() > 0
        and (scopeUsage == CONCURRENCY_LIMIT
          or (SLOT_LENDING and countOpenParentStreams(invs) == CONCURRENCY_LIMIT))
    else
      childQueue.length() > 0 and scopeUsage == CONCURRENCY_LIMIT,
    all {
      invs' = invs,
      parentQueue' = parentQueue,
      childQueue' = childQueue,
      waiters' = waiters.append(vq),
      scopeUsage' = scopeUsage,
      nextId' = nextId,
      parentsSpawned' = parentsSpawned,
      lastEvent' = EvQueueBlocked(vq),
    }
  }

  /// **3. Executing parent issues `CHILDREN_PER_PARENT` child calls (`CallCommand`):**
  /// Enqueues `k` children into `Q_c`. The parent remains `Executing` until it
  /// reaches its `await` point in `parentEnterAwait`.
  action parentSpawnChildren(parentId: int): bool = {
    val p = invs.get(parentId)
    val childIds = range(0, CHILDREN_PER_PARENT).foldl([], (acc, i) => acc.append(nextId + i))
    val updatedInvs = childIds.foldl(
      invs.put(parentId, { ...p, childrenSpawned: true }),
      (acc, cid) => acc.put(cid, {
        id: cid,
        kind: Child,
        createdOrder: cid,
        phase: Queued,
        parentId: parentId,
        childrenSpawned: false,
        childrenDone: 0,
        unackedProposal: false,
        proposalRequestedAck: false,
        markedSuspendable: false,
        nonAwaitedReceived: false,
      })
    )
    all {
      p.kind == Parent,
      p.phase == Executing,
      not(p.childrenSpawned),
      invs' = updatedInvs,
      parentQueue' = parentQueue,
      childQueue' = childQueue.concat(childIds),
      waiters' = waiters,
      scopeUsage' = scopeUsage,
      nextId' = nextId + CHILDREN_PER_PARENT,
      parentsSpawned' = parentsSpawned,
      lastEvent' = EvParentSpawnChildren(parentId),
    }
  }

  /// **4. Executing parent reaches `await` (`AwaitingOnMessage`):**
  ///
  /// THIS IS THE PIVOTAL TRANSITION comparing v1.8.2 vs Option A!
  ///
  /// - **Legacy v1.8.2 (`PARK_PERMIT_ON_AWAIT = false`):**
  ///   Parent moves to `AwaitingHeld` and **keeps its user concurrency permit**
  ///   (`scopeUsage` unchanged!). If all `C` slots end up here, children starve.
  ///
  /// - **Option A Fix (`PARK_PERMIT_ON_AWAIT = true`):**
  ///   Provided the parent has no unacked proposals (`canMarkSuspendable`), it
  ///   moves to `AwaitingParked` — **releasing its user concurrency permit
  ///   immediately** (`scopeUsage' = scopeUsage - 1`) and waking the front
  ///   waiter, while keeping its HTTP/2 stream warm!
  action parentEnterAwait(parentId: int): bool = {
    val p = invs.get(parentId)
    val canPark = PARK_PERMIT_ON_AWAIT and canMarkSuspendable(p, GUARD_ALL_PROPOSALS)
    all {
      p.kind == Parent,
      p.phase == Executing,
      p.childrenSpawned,
      p.childrenDone < CHILDREN_PER_PARENT,
      if (canPark) all {
        invs' = invs.put(parentId, { ...p, phase: AwaitingParked, markedSuspendable: true }),
        parentQueue' = parentQueue,
        childQueue' = childQueue,
        waiters' = wakeOnExecutionSlotFreed(waiters, countOpenParentStreams(invs), CONCURRENCY_LIMIT, SLOT_LENDING),
        scopeUsage' = scopeUsage - 1,
        nextId' = nextId,
        parentsSpawned' = parentsSpawned,
        lastEvent' = EvParentEnterAwait({ invId: parentId, parked: true }),
      } else all {
        invs' = invs.put(parentId, { ...p, phase: AwaitingHeld, markedSuspendable: true }),
        parentQueue' = parentQueue,
        childQueue' = childQueue,
        waiters' = waiters,
        scopeUsage' = scopeUsage,
        nextId' = nextId,
        parentsSpawned' = parentsSpawned,
        lastEvent' = EvParentEnterAwait({ invId: parentId, parked: false }),
      }
    }
  }

  /// **5a. Question 3 model — Executing invocation finishes a `ctx.run`:**
  /// Sends `ProposeRunCompletionMessage(requestedAck)` and waits for PP ack.
  /// Mirrors `handle_new_notification_proposal` (`invoker-impl/src/lib.rs:742`).
  action proposeRunCompletion(invId: int, reqAck: bool): bool = {
    val inv = invs.get(invId)
    all {
      inv.phase == Executing,
      not(inv.unackedProposal),
      invs' = invs.put(invId, {
        ...inv,
        phase: RunAckPending,
        unackedProposal: true,
        proposalRequestedAck: reqAck,
        markedSuspendable: false,
      }),
      parentQueue' = parentQueue,
      childQueue' = childQueue,
      waiters' = waiters,
      scopeUsage' = scopeUsage,
      nextId' = nextId,
      parentsSpawned' = parentsSpawned,
      lastEvent' = EvProposeRunCompletion({ invId: invId, requestedAck: reqAck }),
    }
  }

  /// **5b. Question 3 model — Buggy TS SDK (< 1.19.0) reports `AwaitingOn(suspendable=true)`
  /// while still in `RunAckPending`:**
  /// Invoker evaluates `try_mark_suspendable` (`invocation_state_machine.rs:715-734`):
  ///   - Under v1.8.2 (`GUARD_ALL_PROPOSALS = false`) with `requestedAck = false`,
  ///     `canMarkSuspendable` returns `true` -> BUG (`NoPrematureSuspend` violated)!
  ///   - Under Fixed (`GUARD_ALL_PROPOSALS = true`), `canMarkSuspendable` returns
  ///     `false` for both `requestedAck = true` and `requestedAck = false`!
  action buggyAwaitingOnDuringRunAck(invId: int): bool = {
    val inv = invs.get(invId)
    val allowed = canMarkSuspendable(inv, GUARD_ALL_PROPOSALS)
    all {
      inv.phase == RunAckPending,
      not(inv.markedSuspendable),
      invs' = invs.put(invId, { ...inv, markedSuspendable: allowed }),
      parentQueue' = parentQueue,
      childQueue' = childQueue,
      waiters' = waiters,
      scopeUsage' = scopeUsage,
      nextId' = nextId,
      parentsSpawned' = parentsSpawned,
      lastEvent' = EvBuggyAwaitingOnDuringRunAck({ invId: invId, marked: allowed }),
    }
  }

  /// **5c. Partition processor commits and acks `ProposeRunCompletion`:**
  /// Clears `unackedProposal` and `markedSuspendable`, returning invocation to
  /// `Executing`.
  action ackRunCompletion(invId: int): bool = {
    val inv = invs.get(invId)
    all {
      inv.phase == RunAckPending,
      invs' = invs.put(invId, {
        ...inv,
        phase: Executing,
        unackedProposal: false,
        proposalRequestedAck: false,
        markedSuspendable: false,
        nonAwaitedReceived: false,
      }),
      parentQueue' = parentQueue,
      childQueue' = childQueue,
      waiters' = waiters,
      scopeUsage' = scopeUsage,
      nextId' = nextId,
      parentsSpawned' = parentsSpawned,
      lastEvent' = EvAckRunCompletion(invId),
    }
  }

  /// **6a. Non-awaited notification arrives while parent is awaiting children**
  /// (e.g. `CallInvocationIdCompletion` echoed right after `CallCommand`,
  /// `entries/call_commands.rs:133-140`, before the awaited `CallCompletion`).
  ///
  /// - `AwaitingHeld`: already holds permit -> clears suspendable mark, returns
  ///   briefly to `Executing` (SDK immediately re-reports `AwaitingOn`).
  /// - `AwaitingParked`: tries synchronous permit re-acquire!
  ///     * If `scopeUsage < C` and no vqueues are waiting (`waiters == []`):
  ///       re-acquires permit, forwards notification, SDK re-sends `AwaitingOn`
  ///       and re-parks (zero replay!).
  ///     * If `scopeUsage == C` or `waiters != []` (never jump ahead of blocked
  ///       vqueues): cannot re-acquire -> closes warm stream cleanly to
  ///       `Suspended` (no double-release; parent stays parked in
  ///       `Stage::Suspended` until its awaited children complete!).
  action nonAwaitedNotify(parentId: int): bool = {
    val p = invs.get(parentId)
    all {
      p.kind == Parent,
      p.childrenSpawned,
      p.childrenDone < CHILDREN_PER_PARENT,
      not(p.nonAwaitedReceived),
      any {
        all {
          p.phase == AwaitingHeld,
          invs' = invs.put(parentId, {
            ...p,
            phase: Executing,
            markedSuspendable: false,
            nonAwaitedReceived: true,
          }),
          parentQueue' = parentQueue,
          childQueue' = childQueue,
          waiters' = waiters,
          scopeUsage' = scopeUsage,
          nextId' = nextId,
          parentsSpawned' = parentsSpawned,
          lastEvent' = EvNonAwaitedNotify({ parentId: parentId, outcome: "warm_held" }),
        },
        all {
          p.phase == AwaitingParked,
          canWarmReacquire(scopeUsage, countOpenParentStreams(invs), waiters, CONCURRENCY_LIMIT, SLOT_LENDING),
          invs' = invs.put(parentId, {
            ...p,
            phase: Executing,
            markedSuspendable: false,
            nonAwaitedReceived: true,
          }),
          parentQueue' = parentQueue,
          childQueue' = childQueue,
          waiters' = waiters,
          scopeUsage' = scopeUsage + 1,
          nextId' = nextId,
          parentsSpawned' = parentsSpawned,
          lastEvent' = EvNonAwaitedNotify({ parentId: parentId, outcome: "warm_reacquired" }),
        },
        all {
          p.phase == AwaitingParked,
          not(canWarmReacquire(scopeUsage, countOpenParentStreams(invs), waiters, CONCURRENCY_LIMIT, SLOT_LENDING)),
          // Limit full or waiters queued: close warm stream -> Suspended (no double-release!).
          invs' = invs.put(parentId, {
            ...p,
            phase: Suspended,
            markedSuspendable: false,
            nonAwaitedReceived: true,
          }),
          parentQueue' = parentQueue,
          childQueue' = childQueue,
          waiters' = if (SLOT_LENDING) listRemoveStr(waiters, "P") else waiters,
          scopeUsage' = scopeUsage,
          nextId' = nextId,
          parentsSpawned' = parentsSpawned,
          lastEvent' = EvNonAwaitedNotify({ parentId: parentId, outcome: "parked_suspended" }),
        },
      }
    }
  }

  /// **6b. Executing child completes (`Closed` -> `End`):**
  /// Immediately releases its user concurrency permit (`ReservedResources::drop`),
  /// wakes the front waiter if any, and increments `parent.childrenDone`.
  ///
  /// When the *last* child of a parent completes, the parent is notified
  /// atomically (or in `notifyCompletedParent` below, modeling the outbox +
  /// shuffle delay between `ReservedResources::drop` and `InvocationResponse`).
  action childComplete(childId: int): bool = {
    val ch = invs.get(childId)
    val p = invs.get(ch.parentId)
    val updatedInvs = invs
      .put(childId, { ...ch, phase: Completed, markedSuspendable: false })
      .put(ch.parentId, { ...p, childrenDone: p.childrenDone + 1 })
    all {
      ch.kind == Child,
      ch.phase == Executing,
      invs' = updatedInvs,
      parentQueue' = parentQueue,
      childQueue' = childQueue,
      waiters' = wakeOnExecutionSlotFreed(waiters, countOpenParentStreams(invs), CONCURRENCY_LIMIT, SLOT_LENDING),
      scopeUsage' = scopeUsage - 1,
      nextId' = nextId,
      parentsSpawned' = parentsSpawned,
      lastEvent' = EvChildComplete({ childId: childId, parentId: ch.parentId }),
    }
  }

  /// **7. Parent receives final child completion notification (`notifyParent`):**
  /// Models all three wake-up paths accurately:
  ///   - `AwaitingHeld` (legacy): already holds permit -> resumes `Executing`.
  ///   - `AwaitingParked` (Option A): synchronously calls `try_reacquire_permit`!
  ///       * If `scopeUsage < CONCURRENCY_LIMIT` and `waiters == []`: re-acquires
  ///         permit (`scopeUsage + 1`) and resumes `Executing` on the warm stream
  ///         (**zero replay!**).
  ///       * If `scopeUsage == CONCURRENCY_LIMIT` or `waiters != []`: cannot
  ///         re-acquire -> closes warm stream cleanly to `Suspended` and
  ///         immediately re-enqueues into `Q_p` at its original `createdOrder`
  ///         (no double-release!).
  ///   - `Suspended`: `VQueue::wake_up(..., run_at = None)` moves parent back to
  ///     `Q_p` at its original `createdOrder` (`state_machine/mod.rs:5368`).
  action notifyParent(parentId: int): bool = {
    val p = invs.get(parentId)
    all {
      p.kind == Parent,
      p.childrenSpawned,
      p.childrenDone == CHILDREN_PER_PARENT,
      any {
        all {
          p.phase == AwaitingHeld,
          invs' = invs.put(parentId, { ...p, phase: Executing, markedSuspendable: false }),
          parentQueue' = parentQueue,
          childQueue' = childQueue,
          waiters' = waiters,
          scopeUsage' = scopeUsage,
          nextId' = nextId,
          parentsSpawned' = parentsSpawned,
          lastEvent' = EvNotifyParent({ parentId: parentId, outcome: "warm_held" }),
        },
        all {
          p.phase == AwaitingParked,
          canWarmReacquire(scopeUsage, countOpenParentStreams(invs), waiters, CONCURRENCY_LIMIT, SLOT_LENDING),
          // Fast path: headroom exists and no eligible waiters queued -> re-acquire synchronously, zero replay!
          invs' = invs.put(parentId, { ...p, phase: Executing, markedSuspendable: false }),
          parentQueue' = parentQueue,
          childQueue' = childQueue,
          waiters' = waiters,
          scopeUsage' = scopeUsage + 1,
          nextId' = nextId,
          parentsSpawned' = parentsSpawned,
          lastEvent' = EvNotifyParent({ parentId: parentId, outcome: "warm_reacquired" }),
        },
        {
          // Contended path: limit full or waiters queued -> suspend warm stream & re-enqueue
          // into Q_p at original createdOrder (permit was already parked!).
          val nextInvs = invs.put(parentId, { ...p, phase: Queued, markedSuspendable: false })
          all {
            p.phase == AwaitingParked,
            not(canWarmReacquire(scopeUsage, countOpenParentStreams(invs), waiters, CONCURRENCY_LIMIT, SLOT_LENDING)),
            invs' = nextInvs,
            parentQueue' = insertByCreatedOrder(parentQueue, parentId, nextInvs),
            childQueue' = childQueue,
            waiters' = if (SLOT_LENDING) listRemoveStr(waiters, "P") else waiters,
            scopeUsage' = scopeUsage,
            nextId' = nextId,
            parentsSpawned' = parentsSpawned,
            lastEvent' = EvNotifyParent({ parentId: parentId, outcome: "parked_to_queue" }),
          }
        },
        {
          val nextInvs = invs.put(parentId, { ...p, phase: Queued, markedSuspendable: false })
          all {
            p.phase == Suspended,
            invs' = nextInvs,
            parentQueue' = insertByCreatedOrder(parentQueue, parentId, nextInvs),
            childQueue' = childQueue,
            waiters' = waiters,
            scopeUsage' = scopeUsage,
            nextId' = nextId,
            parentsSpawned' = parentsSpawned,
            lastEvent' = EvNotifyParent({ parentId: parentId, outcome: "suspended_wakeup" }),
          }
        },
      }
    }
  }

  /// **8. Parent finishes after all children have completed (`Closed` -> `End`):**
  /// Releases its user concurrency permit and wakes the front waiter if any.
  action parentComplete(parentId: int): bool = {
    val p = invs.get(parentId)
    all {
      p.kind == Parent,
      p.phase == Executing,
      p.childrenSpawned,
      p.childrenDone == CHILDREN_PER_PARENT,
      invs' = invs.put(parentId, { ...p, phase: Completed, markedSuspendable: false }),
      parentQueue' = parentQueue,
      childQueue' = childQueue,
      waiters' = popFrontWaiter(waiters),
      scopeUsage' = scopeUsage - 1,
      nextId' = nextId,
      parentsSpawned' = parentsSpawned,
      lastEvent' = EvParentComplete(parentId),
    }
  }

  /// **9. Optional `inactivity_timeout` fires on an awaiting parent:**
  /// Only enabled when `ENABLE_INACTIVITY_TIMEOUT = true`.
  ///   - On `AwaitingHeld`: closes stream AND releases its user permit!
  ///   - On `AwaitingParked`: closes warm stream only (user permit was ALREADY
  ///     released when parking, so `scopeUsage` does NOT decrement twice!).
  action inactivityTimeout(parentId: int): bool = {
    val p = invs.get(parentId)
    all {
      ENABLE_INACTIVITY_TIMEOUT,
      p.kind == Parent,
      p.phase == AwaitingHeld or p.phase == AwaitingParked,
      if (p.phase == AwaitingHeld) all {
        invs' = invs.put(parentId, { ...p, phase: Suspended, markedSuspendable: false }),
        parentQueue' = parentQueue,
        childQueue' = childQueue,
        waiters' = popFrontWaiter(waiters),
        scopeUsage' = scopeUsage - 1,
        nextId' = nextId,
        parentsSpawned' = parentsSpawned,
        lastEvent' = EvInactivityTimeout(parentId),
      } else all {
        // Already parked: closing the warm stream must NOT double-release!
        invs' = invs.put(parentId, { ...p, phase: Suspended, markedSuspendable: false }),
        parentQueue' = parentQueue,
        childQueue' = childQueue,
        waiters' = if (SLOT_LENDING) listRemoveStr(waiters, "P") else waiters,
        scopeUsage' = scopeUsage,
        nextId' = nextId,
        parentsSpawned' = parentsSpawned,
        lastEvent' = EvInactivityTimeout(parentId),
      }
    }
  }

  /// **10. Transient transport failure while parked (`AwaitingParked`):**
  /// If an open warm stream fails (e.g. TCP reset) while its user concurrency
  /// permit is parked, the invoker MUST NOT retry in-memory without a permit
  /// and MUST NOT double-release its already-parked permit. Instead it yields
  /// via the scheduler (`OnTaskError::RetryViaScheduler`), re-enqueuing into
  /// `Q_p` at its original `createdOrder` so the scheduler cleanly re-acquires
  /// a permit for the retry.
  action parkedAttemptFailed(parentId: int): bool = {
    val p = invs.get(parentId)
    val nextInvs = invs.put(parentId, { ...p, phase: Queued, markedSuspendable: false })
    all {
      PARK_PERMIT_ON_AWAIT,
      p.kind == Parent,
      p.phase == AwaitingParked,
      invs' = nextInvs,
      parentQueue' = insertByCreatedOrder(parentQueue, parentId, nextInvs),
      childQueue' = childQueue,
      waiters' = if (SLOT_LENDING) listRemoveStr(waiters, "P") else waiters,
      scopeUsage' = scopeUsage,
      nextId' = nextId,
      parentsSpawned' = parentsSpawned,
      lastEvent' = EvParkedAttemptFailed(parentId),
    }
  }

  /// Terminal stuttering step (only allowed once all `MAX_PARENTS` parents and
  /// all their children have completed). This ensures TLC's built-in deadlock
  /// checker fires if the system gets stuck BEFORE completing all work!
  action doneStutter = all {
    parentsSpawned == MAX_PARENTS,
    invs.keys().forall(id => invs.get(id).phase == Completed),
    invs' = invs,
    parentQueue' = parentQueue,
    childQueue' = childQueue,
    waiters' = waiters,
    scopeUsage' = scopeUsage,
    nextId' = nextId,
    parentsSpawned' = parentsSpawned,
    lastEvent' = lastEvent,
  }

  // ---------------------------------------------------------------------------
  // Next-state relation
  // ---------------------------------------------------------------------------

  action step = any {
    enqueueParent,
    scheduleParent,
    scheduleChild,
    blockQueue("P"),
    blockQueue("C"),
    nondet id = invs.keys().oneOf()
    any {
      parentSpawnChildren(id),
      parentEnterAwait(id),
      proposeRunCompletion(id, true),
      proposeRunCompletion(id, false),
      buggyAwaitingOnDuringRunAck(id),
      ackRunCompletion(id),
      nonAwaitedNotify(id),
      childComplete(id),
      notifyParent(id),
      parentComplete(id),
      inactivityTimeout(id),
      parkedAttemptFailed(id),
    },
    doneStutter,
  }

  // ---------------------------------------------------------------------------
  // Safety & Structural Properties
  // ---------------------------------------------------------------------------

  /// **Invariant 1: Exact Permit Accounting**
  /// `scopeUsage` ALWAYS equals the exact number of invocations whose phase
  /// holds a user concurrency permit, and never drops below 0 or exceeds `C`.
  /// (Catches double-release bugs when `AwaitingParked` times out or suspends!)
  val permitAccountingExact: bool = {
    val actualHeld = countInvs(invs, inv => holdsUserPermit(inv.phase))
    scopeUsage == actualHeld and scopeUsage >= 0 and scopeUsage <= CONCURRENCY_LIMIT
  }

  /// **Invariant 2: No Slot Inversion (the Metastability / Deadlock Detector!)**
  /// It must NEVER happen that all `C` concurrency slots are occupied by idle
  /// `AwaitingHeld` parents while runnable children are waiting in `Q_c`.
  ///
  /// - Violated on `v182_buggy` (proving the root cause of the incident!).
  /// - Holds exhaustively on `v182_fixed` (Option A).
  val noSlotInversion: bool = {
    val heldByAwaiting = countInvs(invs, inv => inv.phase == AwaitingHeld)
    not(heldByAwaiting == CONCURRENCY_LIMIT and childQueue.length() > 0)
  }

  /// **Invariant 3: Strong No-Hold-and-Wait (Option A Structural Guarantee)**
  /// Under `PARK_PERMIT_ON_AWAIT`, NO invocation ever enters `AwaitingHeld`.
  val noHoldAndWait: bool =
    invs.keys().forall(id => invs.get(id).phase != AwaitingHeld)

  /// **Invariant 4: No Premature Suspension During Unacked `ctx.run` (Question 3!)**
  /// An invocation with an unacked `ProposeRunCompletion` must NEVER be marked
  /// suspendable—regardless of whether `requested_ack` is `true` or `false`.
  ///
  /// - Violated on `v182_buggy` (`GUARD_ALL_PROPOSALS = false`, `requestedAck = false`).
  /// - Holds exhaustively on `v182_fixed` (`GUARD_ALL_PROPOSALS = true`).
  val noPrematureSuspend: bool =
    invs.keys().forall(id => {
      val inv = invs.get(id)
      inv.unackedProposal implies not(inv.markedSuspendable)
    })

  /// **Invariant 5: Queue & Waiter Integrity**
  /// Every ID in `parentQueue` / `childQueue` exists in `invs` with phase `Queued`,
  /// and `waiters` contains no duplicates.
  val queueIntegrity: bool = and {
    parentQueue.foldl(true, (acc, id) =>
      acc and invs.keys().contains(id) and invs.get(id).phase == Queued and invs.get(id).kind == Parent
    ),
    childQueue.foldl(true, (acc, id) =>
      acc and invs.keys().contains(id) and invs.get(id).phase == Queued and invs.get(id).kind == Child
    ),
    waiters.length() <= 2,
    waiters.length() < 2 or waiters[0] != waiters[1],
  }

  /// **Invariant 6: Explicit Progress / Deadlock-Freedom**
  /// Whenever any spawned invocation has not yet reached `Completed`, at least
  /// one genuine progress transition must be enabled (without relying on
  /// `doneStutter` or `blockQueue`):
  ///   - Some invocation is `Executing` or `RunAckPending`, OR
  ///   - Some `Queued` invocation can acquire a permit (`scopeUsage < C`), OR
  ///   - Some `Awaiting*`/`Suspended` parent already has all `k` children done, OR
  ///   - `ENABLE_INACTIVITY_TIMEOUT` can unblock an `Awaiting*` parent.
  ///
  /// Under `ENABLE_INACTIVITY_TIMEOUT = false` (the infinite-timeout reduction):
  ///   - VIOLATED on `v182_buggy` (proving hard deadlock / metastability!).
  ///   - HOLDS EXHAUSTIVELY on `v182_fixed` and `v182_fixed_contended`!
  val noProgressDeadlock: bool = {
    val allDone = invs.keys().forall(id => invs.get(id).phase == Completed)
    val hasActiveRunner = invs.keys().exists(id => {
      val ph = invs.get(id).phase
      ph == Executing or ph == RunAckPending
    })
    val canScheduleParent = parentQueue.length() > 0
      and scopeUsage < CONCURRENCY_LIMIT
      and (not(SLOT_LENDING) or countOpenParentStreams(invs) < CONCURRENCY_LIMIT)
    val canScheduleChild = childQueue.length() > 0 and scopeUsage < CONCURRENCY_LIMIT
    val canScheduleAny = canScheduleParent or canScheduleChild
    val hasReadyParent = invs.keys().exists(id => {
      val inv = invs.get(id)
      inv.kind == Parent and inv.childrenSpawned and inv.childrenDone == CHILDREN_PER_PARENT
        and (inv.phase == AwaitingHeld or inv.phase == AwaitingParked or inv.phase == Suspended)
    })
    val canTimeoutAny = ENABLE_INACTIVITY_TIMEOUT and invs.keys().exists(id => {
      val ph = invs.get(id).phase
      ph == AwaitingHeld or ph == AwaitingParked
    })
    allDone or hasActiveRunner or canScheduleAny or hasReadyParent or canTimeoutAny
  }

  /// **Invariant 7: Sibling Concurrency Bound (`ConcurrencyLimitTest` contract)**
  /// At most `CONCURRENCY_LIMIT` parent invocations may simultaneously hold open
  /// HTTP/2 streams on the SDK endpoint.
  ///
  /// - Violated by Option 1 (`v182_fixed_contended`, `SLOT_LENDING = false`),
  ///   reproducing the exact E2E `ConcurrencyLimitTest` failure (`3 <= 2`).
  /// - Holds exhaustively under Option 3 (`v182_slot_lending`, `SLOT_LENDING = true`).
  val siblingConcurrencyBound: bool =
    countOpenParentStreams(invs) <= CONCURRENCY_LIMIT

  /// Combined safety invariant verified on Option 1 (`v182_fixed*`).
  val allSafetyInvariants: bool = and {
    permitAccountingExact,
    noSlotInversion,
    noHoldAndWait,
    noPrematureSuspend,
    queueIntegrity,
    noProgressDeadlock,
  }

  /// Combined safety + sibling-bound invariant verified on Option 3 (`v182_slot_lending`).
  val allSafetyInvariantsAndSiblingBound: bool = and {
    allSafetyInvariants,
    siblingConcurrencyBound,
  }

  // ---------------------------------------------------------------------------
  // Bi-Directional Trace Validation Helpers (Rust -> Quint)
  // ---------------------------------------------------------------------------

  /// Apply a single observed implementation event to the formal model.
  action applyEvent(ev: Event): bool =
    match ev {
      | EvInit => init
      | EvEnqueueParent(expectedId) => all {
          nextId == expectedId,
          enqueueParent,
        }
      | EvScheduleFromQueue(r) =>
          if (r.vq == "P") all {
            parentQueue.length() > 0,
            parentQueue.head() == r.invId,
            scheduleParent,
          } else all {
            childQueue.length() > 0,
            childQueue.head() == r.invId,
            scheduleChild,
          }
      | EvQueueBlocked(vq) => blockQueue(vq)
      | EvParentSpawnChildren(pid) => parentSpawnChildren(pid)
      | EvParentEnterAwait(r) => parentEnterAwait(r.invId)
      | EvProposeRunCompletion(r) => proposeRunCompletion(r.invId, r.requestedAck)
      | EvBuggyAwaitingOnDuringRunAck(r) => buggyAwaitingOnDuringRunAck(r.invId)
      | EvAckRunCompletion(id) => ackRunCompletion(id)
      | EvNonAwaitedNotify(r) => nonAwaitedNotify(r.parentId)
      | EvChildComplete(r) => all {
          invs.get(r.childId).parentId == r.parentId,
          childComplete(r.childId),
        }
      | EvNotifyParent(r) => notifyParent(r.parentId)
      | EvParentComplete(pid) => parentComplete(pid)
      | EvInactivityTimeout(pid) => inactivityTimeout(pid)
      | EvParkedAttemptFailed(pid) => parkedAttemptFailed(pid)
    }

  /// Apply an observed event, assert the model produced the exact matching
  /// `lastEvent`, and assert `allSafetyInvariants` hold in the post-state.
  action checkedStep(ev: Event): bool =
    applyEvent(ev).expect(lastEvent == ev and allSafetyInvariants)
}

// =============================================================================
// Concrete Verification Instances
// =============================================================================

/// **Instance 1: Restate v1.8.2 (Legacy — Expected to FAIL verification!)**
///
/// Reproduces BOTH production failure modes with `C = 2, k = 2, MAX_PARENTS = 2`:
///   - `quint verify --backend=tlc --main=v182_buggy --invariant=noSlotInversion`
///     -> FAILS with the exact minimal parent-child slot-inversion trace!
///   - `quint verify --backend=tlc --main=v182_buggy --invariant=noPrematureSuspend`
///     -> FAILS with the exact `requested_ack = false` Q3 counterexample!
///   - `quint verify --backend=tlc --main=v182_buggy` (default deadlock check)
///     -> FAILS with a hard deadlock state (proving metastability under T_inact = inf)!
module v182_buggy {
  import permit_lifecycle(
    CONCURRENCY_LIMIT = 2,
    CHILDREN_PER_PARENT = 2,
    MAX_PARENTS = 2,
    PARK_PERMIT_ON_AWAIT = false,
    SLOT_LENDING = false,
    GUARD_ALL_PROPOSALS = false,
    ENABLE_INACTIVITY_TIMEOUT = false
  ).*
}

/// **Instance 2: Option 1 (Warm Permit Parking), Infinite-Timeout Reduction (Expected to PASS!)**
///
/// Exhaustively verifies with `C = 2, k = 2, MAX_PARENTS = 2` and NO inactivity
/// timeout fallback that:
///   - All safety invariants (`allSafetyInvariants`) hold in every reachable state,
///   - The system is 100% **deadlock-free** even with `T_inact = infinity`!
module v182_fixed {
  import permit_lifecycle(
    CONCURRENCY_LIMIT = 2,
    CHILDREN_PER_PARENT = 2,
    MAX_PARENTS = 2,
    PARK_PERMIT_ON_AWAIT = true,
    SLOT_LENDING = false,
    GUARD_ALL_PROPOSALS = true,
    ENABLE_INACTIVITY_TIMEOUT = false
  ).*
}

/// **Instance 3: Option 1 WITH Finite Inactivity Timeouts Racing (Expected to PASS!)**
///
/// Verifies that racing `inactivityTimeout` against `AwaitingParked` warm
/// streams never double-releases a concurrency permit (`permitAccountingExact`)
/// and never violates any safety invariant or deadlocks.
module v182_fixed_with_timeouts {
  import permit_lifecycle(
    CONCURRENCY_LIMIT = 2,
    CHILDREN_PER_PARENT = 2,
    MAX_PARENTS = 2,
    PARK_PERMIT_ON_AWAIT = true,
    SLOT_LENDING = false,
    GUARD_ALL_PROPOSALS = true,
    ENABLE_INACTIVITY_TIMEOUT = true
  ).*
}

/// **Instance 4: Option 1 under Contended Parent Queue (`MAX_PARENTS = 3 > C = 2`)**
///
/// Exercises the contended `parked_to_queue` path where a 3rd fresh parent
/// occupies `Q_p` while parents 1 & 2 finish their children and race to
/// re-acquire permits or re-enter `Q_p` ahead of newer fresh parents.
///
/// Also demonstrates the Option 1 tradeoff: `allSafetyInvariants` holds, while
/// `siblingConcurrencyBound` is VIOLATED (3 open parent streams on a limit-2
/// scope — matching E2E `ConcurrencyLimitTest`).
module v182_fixed_contended {
  import permit_lifecycle(
    CONCURRENCY_LIMIT = 2,
    CHILDREN_PER_PARENT = 2,
    MAX_PARENTS = 3,
    PARK_PERMIT_ON_AWAIT = true,
    SLOT_LENDING = false,
    GUARD_ALL_PROPOSALS = true,
    ENABLE_INACTIVITY_TIMEOUT = false
  ).*
}

/// **Instance 5: Option 3 (Parent-Child Slot Lending), Fast Contended (`MAX_PARENTS = 2 > C = 1`)**
///
/// Exhaustively verifies with `C = 1, k = 2, MAX_PARENTS = 2` (with inactivity
/// timeouts enabled) that parent-child slot lending satisfies BOTH:
///   - `allSafetyInvariants` (no slot inversion, no deadlock, exact accounting), AND
///   - `siblingConcurrencyBound` (`openParentStreams <= C`, preserving
///     `ConcurrencyLimitTest` semantics with zero replays!).
module v182_slot_lending_fast {
  import permit_lifecycle(
    CONCURRENCY_LIMIT = 1,
    CHILDREN_PER_PARENT = 2,
    MAX_PARENTS = 2,
    PARK_PERMIT_ON_AWAIT = true,
    SLOT_LENDING = true,
    GUARD_ALL_PROPOSALS = true,
    ENABLE_INACTIVITY_TIMEOUT = true
  ).*
}

/// **Instance 6: Option 3 (Parent-Child Slot Lending), Full Contended (`MAX_PARENTS = 3 > C = 2`)**
///
/// Exhaustively verifies with `C = 2, k = 2, MAX_PARENTS = 3` and NO inactivity
/// timeout fallback (~46M states, ~7.7M distinct states).
module v182_slot_lending {
  import permit_lifecycle(
    CONCURRENCY_LIMIT = 2,
    CHILDREN_PER_PARENT = 2,
    MAX_PARENTS = 3,
    PARK_PERMIT_ON_AWAIT = true,
    SLOT_LENDING = true,
    GUARD_ALL_PROPOSALS = true,
    ENABLE_INACTIVITY_TIMEOUT = false
  ).*
}

/// **Instance 7: Option 3 WITH Finite Inactivity Timeouts (`MAX_PARENTS = 3 > C = 2`)**
module v182_slot_lending_with_timeouts {
  import permit_lifecycle(
    CONCURRENCY_LIMIT = 2,
    CHILDREN_PER_PARENT = 2,
    MAX_PARENTS = 3,
    PARK_PERMIT_ON_AWAIT = true,
    SLOT_LENDING = true,
    GUARD_ALL_PROPOSALS = true,
    ENABLE_INACTIVITY_TIMEOUT = true
  ).*
}
