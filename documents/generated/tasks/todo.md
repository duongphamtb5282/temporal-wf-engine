# Tasks: core engine, phases P0 and P1

Details and acceptance criteria are in [plan.md](plan.md). Status: approved by the user on 2026-12-26. Test cases: [test-cases.md](../qa/test-cases.md).

## Phase 1: Safety net

- [x] T01: One command runs every check (S, risk: low; after nothing)
- [x] T02: Reading a run needs permission (finding M-02) (S, risk: high; after T01)
- [x] T03: Conformance suite describes today's engine (M, risk: low; after T01)
- [ ] Checkpoint: All checks pass with one command. The conformance suite passes on unchanged engine code.

## Phase 2: Semantics core

- [ ] T04: Step evaluation moves to a pure package (M, risk: medium; after T03)
- [ ] T05: Retry and join decisions become pure (M, risk: medium; after T04)
- [ ] T06: Runs carry a semantics version (M, risk: high; after T05)
- [ ] T07: The core runs in Temporal's sandbox (S, risk: low; after T05)
- [ ] Checkpoint: Conformance results are identical before and after. The core imports no Django.

## Phase 3: Safe undo

- [ ] T08: One function ends a run (M, risk: medium; after T06)
- [ ] T09: A failed save rolls the action back (S, risk: medium; after T08)
- [ ] T10: Requests are written down before they are sent (M, risk: high; after T08)
- [ ] T11: Uncertain requests are undone (M, risk: high; after T10)
- [ ] T12: `confirm` settles an uncertain request (M, risk: high; after T11)
- [ ] T13: Undo keeps trying for 24 hours (S, risk: medium; after T11)
- [ ] T14: Point of no return (M, risk: high; after T12, T13)
- [ ] T15: Authors declare how each effect is undone (S, risk: medium; after T14)
- [ ] Checkpoint: Every undo test in reliability-guarantees.md section 7 that needs no Temporal passes. Version 1 flows behave as before.

## Phase 4: Sealed audit trail

- [ ] T16: Every finished run is sealed (M, risk: high; after T08, T06)
- [ ] T17: Reading the trail of a run (S, risk: high; after T16)
- [ ] T18: Audit partitions are created and dropped (S, risk: critical; after T16)
- [ ] Checkpoint: Every finished run has exactly one trail, also under concurrency. Its size is measured.

## Phase 5: Change history and approval

- [ ] T19: Every change to a flow is recorded (M, risk: high; after T16)
- [ ] T20: Submit a draft for approval (M, risk: high; after T19, T15)
- [ ] T21: Existing live flows count as approved (S, risk: critical; after T20)
- [ ] T22: A second person approves (M, risk: high; after T20, T21)
- [ ] T23: An unapproved version cannot run (M, risk: high; after T22)
- [ ] T24: Disable, enable and restore (S, risk: high; after T22)
- [ ] T25: See what changes before approving (S, risk: medium; after T20)
- [ ] T26: Connector and run-permission changes need approval (M, risk: high; after T22)
- [ ] T27: Limited authors (S, risk: high; after T20)
- [ ] T28: The audit can be shown to be unchanged (M, risk: high; after T19, T17)
- [ ] Checkpoint: A permission matrix test shows no way to publish alone through the API, service, admin or command.

## Phase 6: One run at a time per record

- [ ] T29: Refuse a second run for the same record (M, risk: high; after T08, T06, T14)
- [ ] T30: Later runs wait their turn (M, risk: high; after T29)
- [ ] T31: Keep only the newest, cancel and signal while waiting (M, risk: high; after T30)
- [ ] T32: Runs that need attention hold their key (S, risk: high; after T30, T19)
- [ ] Checkpoint: 100 simultaneous starts for one key never overlap, on real Postgres with real threads.

## Phase 7: Changing rules safely

- [ ] T33: The audit names the build that ran (S, risk: high; after T16)
- [ ] T34: Changed actions are caught (M, risk: medium; after T01)
- [ ] T35: Publish only what every worker can run (M, risk: high; after T22, T24, T34)
- [ ] T36: List and cancel the open runs of a version (M, risk: high; after T22, T14)
- [ ] T37: Replace the open runs of a version (M, risk: high; after T36, T31, T32)
- [ ] T38: Upgrade guide and release (S, risk: low; after T28, T35, T37, T33, T26, T27, T25, T18, T09)
- [ ] Checkpoint: A rolling deploy with a publish in the middle causes no failed step.

