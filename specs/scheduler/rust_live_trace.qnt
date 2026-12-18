// Auto-generated from live Rust DRRScheduler + ResourceManager + UserPermitParker execution.
module rust_live_trace {
  import permit_lifecycle(
    CONCURRENCY_LIMIT = 2,
    CHILDREN_PER_PARENT = 2,
    MAX_PARENTS = 3,
    PARK_PERMIT_ON_AWAIT = true,
    SLOT_LENDING = false,
    GUARD_ALL_PROPOSALS = true,
    ENABLE_INACTIVITY_TIMEOUT = true
  ).* from "./permit_lifecycle"

  run rustSchedulerLiveTraceTest =
    init
      .then(checkedStep(EvEnqueueParent(1)))
      .then(checkedStep(EvEnqueueParent(2)))
      .then(checkedStep(EvEnqueueParent(3)))
      .then(checkedStep(EvScheduleFromQueue({ vq: "P", invId: 1 })))
      .then(checkedStep(EvScheduleFromQueue({ vq: "P", invId: 2 })))
      .then(checkedStep(EvQueueBlocked("P")))
      .then(checkedStep(EvParentSpawnChildren(1)))
      .then(checkedStep(EvParentEnterAwait({ invId: 1, parked: true })))
      .then(checkedStep(EvParentSpawnChildren(2)))
      .then(checkedStep(EvParentEnterAwait({ invId: 2, parked: true })))
      .then(checkedStep(EvScheduleFromQueue({ vq: "P", invId: 3 })))
      .then(checkedStep(EvScheduleFromQueue({ vq: "C", invId: 4 })))
      .then(checkedStep(EvParentSpawnChildren(3)))
      .then(checkedStep(EvParentEnterAwait({ invId: 3, parked: true })))
      .then(checkedStep(EvChildComplete({ childId: 4, parentId: 1 })))
      .then(checkedStep(EvScheduleFromQueue({ vq: "C", invId: 5 })))
      .then(checkedStep(EvScheduleFromQueue({ vq: "C", invId: 6 })))
      .then(checkedStep(EvChildComplete({ childId: 5, parentId: 1 })))
      .then(checkedStep(EvScheduleFromQueue({ vq: "C", invId: 7 })))
      .then(checkedStep(EvNotifyParent({ parentId: 1, outcome: "parked_to_queue" })))
      .then(checkedStep(EvChildComplete({ childId: 6, parentId: 2 })))
      .then(checkedStep(EvChildComplete({ childId: 7, parentId: 2 })))
      .then(checkedStep(EvScheduleFromQueue({ vq: "P", invId: 1 })))
      .then(checkedStep(EvScheduleFromQueue({ vq: "C", invId: 8 })))
      .then(checkedStep(EvParentComplete(1)))
      .then(checkedStep(EvChildComplete({ childId: 8, parentId: 3 })))
      .then(checkedStep(EvScheduleFromQueue({ vq: "C", invId: 9 })))
      .then(checkedStep(EvNotifyParent({ parentId: 2, outcome: "warm_reacquired" })))
      .then(checkedStep(EvParentComplete(2)))
      .then(checkedStep(EvChildComplete({ childId: 9, parentId: 3 })))
      .then(checkedStep(EvNotifyParent({ parentId: 3, outcome: "warm_reacquired" })))
      .then(checkedStep(EvParentComplete(3)))
      .expect(scopeUsage == 0 and invs.keys().forall(id => invs.get(id).phase == Completed))
}
