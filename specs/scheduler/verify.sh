#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

FULL=false
if [[ "${1:-}" == "--full" ]]; then
  FULL=true
elif [[ $# -gt 0 ]]; then
  echo "Usage: $0 [--full]" >&2
  exit 2
fi

SPEC="specs/scheduler/permit_lifecycle.qnt"

expect_violation() {
  local main="$1"
  local inv="$2"
  set +e
  local out
  out="$(quint verify --backend=tlc --main="$main" --invariant="$inv" "$SPEC" 2>&1)"
  local status=$?
  set -e
  if [[ $status -eq 0 ]]; then
    echo "ERROR: expected $main to violate $inv, but TLC succeeded" >&2
    exit 1
  fi
  if [[ "$out" != *"[violation]"* ]]; then
    echo "ERROR: quint verify failed for $main/$inv without reporting a [violation]:" >&2
    echo "$out" >&2
    exit 1
  fi
  echo "    [ok] $main counterexample found for $inv"
}

echo "==> 1. Quint typecheck"
quint typecheck "$SPEC"

echo "==> 2. Verify v182_buggy model VIOLATES noSlotInversion, noProgressDeadlock, noPrematureSuspend"
for inv in noSlotInversion noProgressDeadlock noPrematureSuspend; do
  expect_violation v182_buggy "$inv"
done

echo "==> 3. Verify Option 1 (global warm permit parking) safety + siblingConcurrencyBound tradeoff"
quint verify --backend=tlc --main=v182_fixed --invariant=allSafetyInvariants "$SPEC"
quint verify --backend=tlc --main=v182_fixed_with_timeouts --invariant=allSafetyInvariants "$SPEC"
expect_violation v182_fixed_contended siblingConcurrencyBound
if [[ "$FULL" == "true" ]]; then
  echo "==> 3b. Exhaustively verify Option 1 contended multi-parent model (--full)"
  quint verify --backend=tlc --main=v182_fixed_contended --invariant=allSafetyInvariants "$SPEC"
fi

echo "==> 4. Exhaustively verify Option 3 (parent-child slot lending) satisfies ALL safety + siblingConcurrencyBound"
quint verify --backend=tlc --main=v182_slot_lending_fast --invariant=allSafetyInvariantsAndSiblingBound "$SPEC"
if [[ "$FULL" == "true" ]]; then
  echo "==> 4b. Exhaustively verify Option 3 contended multi-parent model (--full)"
  quint verify --backend=tlc --main=v182_slot_lending --invariant=allSafetyInvariantsAndSiblingBound "$SPEC"
fi

echo "==> 5. Canonical trace validation"
quint test --max-samples=1 specs/scheduler/trace_validator.qnt

echo "==> 6. Direction 1 (Quint -> Rust MBT): replay ITF traces against real invoker-impl"
cargo nextest run -p restate-invoker-impl permit_parking_tests

echo "==> 7. Direction 2 (Rust -> Quint Trace Validation): live DRRScheduler trace"
QUINT_TRACE_OUT="$ROOT/specs/scheduler/rust_live_trace.qnt" \
  cargo nextest run -p restate-vqueues rust_scheduler_trace_matches_quint_spec
quint test --max-samples=1 specs/scheduler/rust_live_trace.qnt

echo "==> 8. Real DRRScheduler bistability repro vs Option 1 recovery"
cargo nextest run -p restate-vqueues parent_child_shared_limit_bistability_repro_and_option_a_fix

echo "==> All formal & Rust checks passed!"
