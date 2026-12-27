# Loop Ledger — `rename-flow-names-review`

## Contract

```yaml
loop:
  goal:     no rule_engine name is left, one initial migration gives the same schema, behaviour unchanged; passes scripts/check.sh and an independent review with every acceptance criterion met
  producer: nexus-engineer (Amelia)
  oracle:   scripts/check.sh + pg_dump schema comparison + nexus-eval peer gate
  delta:    failing checks, schema differences and the reviewer's JSON findings only
  ratchet:  full suite passing; schema differences beyond generated names; unmet criteria
  budget:   3 review rounds; plateau after 2 without fewer unmet criteria
  exit:     converged → the user approves and commits; otherwise escalate to the user
```

## Iterations

| Iter | Oracle result | Ratchet | Notes |
|------|---------------|---------|-------|
| 0 (baseline) | check.sh green at 449c96c | 1985 passed | Before the rename |
| 1 | check.sh 1952 passed; schema equal except generated names, column order and semantics_version DEFAULT 1; review FAIL (1 high, 1 medium, 4 low) | 1 criterion unmet | Gate a91c9db8 DLQ: README contradicted the rename; inconsistent database defaults |
| 2 | check.sh 1953 passed, 32 skipped; DEFAULT 1 restored, defaults pinned by a test; review FAIL (1 high, 4 low) | 2 criteria unmet | Gate a7e9ee8d DLQ: README still described the removed migrate backfill; leftovers in tests |
| 3 | check.sh 1953 passed, 32 skipped; review FAIL, 5 low only (gate 69e5de59 DLQ) | 1 criterion unmet (an unused constant) | High and medium findings went 1+1 -> 1+0 -> 0+0 |
| 4 (allowed by the user) | lints clean, no model changes; suite 1953/1952 passed (planner flake in 2 of 3 runs); fourth review PASS, 2 low (gate 79ad60cd) | all criteria met | All five low findings handled; scripted scan for release wording clean |

## Exit

- **Reason:** converged in round 4, which the user allowed after the budget of 3; the user approved in the gate
- **Final ratchet:** 1953 passed, 32 skipped
- **Escalation (if any):** to the user on 2026-12-27; the user allowed a fourth and final round
