# Loop Ledger — `restructure-flow-packages-review`

## Contract

```yaml
loop:
  goal:     rule_engine and rule_engine_temporal become root flow_* packages with unchanged behaviour, passing scripts/check.sh and an independent review with every acceptance criterion met
  producer: nexus-engineer (Amelia)
  oracle:   scripts/check.sh (lint, migrations, actions lock, pytest) + nexus-eval peer gate
  delta:    failing checks and the reviewer's JSON findings only
  ratchet:  full suite passing (baseline before any move: 2006 passed, 1 flaky); unmet or unverified acceptance criteria
  budget:   3 review rounds; plateau after 2 without fewer unmet criteria
  exit:     converged → the user approves and commits; otherwise escalate to the user
```

## Iterations

| Iter | Oracle result | Ratchet | Notes |
|------|---------------|---------|-------|
| 0 (baseline) | check.sh green except one flaky planner test | 2006 passed | Before the layered move (rule_engine/domain, execution …) |
| 1 | Layered layout inside rule_engine; check.sh green (1982 passed); review stopped by the author | n/a | The user then asked for root packages, so the review would have checked a layout that was about to change |
| 2 | Root flow_* packages; check.sh 1981 passed, 1 flaky; review FAIL (3 medium, 5 low) | criteria unmet 1, unverified 2 | Gate 5db79b91 DLQ: stale README imports, incomplete moved-module list, import rules not under test |
| 3 | check.sh 1985 passed, 32 skipped; second review PASS, 2 low (gate 4fdcc6e6) | all criteria met | All 8 findings fixed; tests/test_layout.py proved by a mutation check; migrations byte-identical to HEAD |

## Exit

- **Reason:** converged (round-2 review passed, the user approved in the gate)
- **Final ratchet:** 1985 passed (the reviewer saw 1984 and the known clock-skew failure)
- **Escalation (if any):** none yet
