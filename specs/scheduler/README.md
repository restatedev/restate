# Restate Scheduler & Invoker Permit Lifecycle Specification

A literate [Quint](https://quint-lang.org/) specification of:
1. The Restate v1.8.2 parent–child concurrency-limit starvation bug (metastable throughput collapse),
2. The pre-ack `ProposeRunCompletion(requested_ack = false)` eager-suspension guard gap, and
3. The design tradeoff between **Option 1 (global warm permit parking)** and **Option 3 (parent–child slot lending / structured concurrency)** with respect to the `siblingConcurrencyBound` invariant enforced by E2E `ConcurrencyLimitTest`.

## Model Matrix

| Configuration | `PARK_PERMIT_ON_AWAIT` | `SLOT_LENDING` | `noSlotInversion` / `noProgressDeadlock` | `noPrematureSuspend` | `siblingConcurrencyBound` (`openParentStreams <= C`) |
|---|:---:|:---:|:---:|:---:|:---:|
| `v182_buggy` | `false` | `false` | **Violated** (TLC counterexample) | **Violated** (TLC counterexample) | Holds |
| `v182_fixed*` (Option 1: global warm park) | `true` | `false` | **Holds** (exhaustive TLC) | **Holds** | **Violated** on `v182_fixed_contended` (`3 > 2`, matching `ConcurrencyLimitTest`) |
| `v182_slot_lending*` (Option 3: slot lending) | `true` | `true` | **Holds** (exhaustive TLC) | **Holds** | **Holds** (exhaustive TLC: 46.2M states / 7.7M distinct) |

## Files

- [`permit_lifecycle.qnt`](./permit_lifecycle.qnt) — Literate specification with narrative overview, permit-ownership transition table, exact Restate source mappings, safety/progress invariants, and verification modules (`v182_buggy`, `v182_fixed`, `v182_fixed_with_timeouts`, `v182_fixed_contended`, `v182_slot_lending_fast`, `v182_slot_lending`, `v182_slot_lending_with_timeouts`).
- [`trace_validator.qnt`](./trace_validator.qnt) — Hand-crafted full-coverage trace covering warm re-acquire, contended fallback, `requested_ack = false` guard, non-awaited notifications, and inactivity timeout on warm parked streams.
- [`traces/`](./traces/) — Unmodified Quint `--out-itf` JSON traces exported from `permit_lifecycle.qnt` for Rust model-based conformance replay.
- [`verify.sh`](./verify.sh) — Runs Quint typecheck, expected violation checks, exhaustive TLC proofs, and trace validation (`--full` adds the multi-million-state `v182_fixed_contended` and `v182_slot_lending` proofs).

## Quick Start

```bash
# Default verification (~20s):
./specs/scheduler/verify.sh

# Full exhaustive verification including contended 3-parent models (~2 min):
./specs/scheduler/verify.sh --full
```

> **Note:** Run Quint TLC/Apalache commands sequentially rather than in parallel, because `quint verify` manages a local Apalache RPC server on port `8822`.
