# Loop Ledger — `tmp-04-activities-review`

## Contract

```yaml
loop:
  goal:     TMP-04 activities pass scripts/check.sh and an independent nexus-review with no critical/high finding and every AC met
  producer: nexus-engineer (Amelia)
  oracle:   scripts/check.sh (lint, migrations, actions lock, pytest) + nexus-eval peer gate
  delta:    failing tests and the reviewer's JSON findings only
  ratchet:  tests passing in scripts/check.sh (baseline 1960 passed, 1 flaky failure)
  budget:   3 review rounds; plateau after 2 without fewer high findings
  exit:     converged → commit by the user; otherwise escalate to the user
```

## Iterations

| Iter | Oracle result | Ratchet | Notes |
|------|---------------|---------|-------|
| 0 (baseline) | check.sh: 1 failed (test_claim_reads_only_indexes_without_runs_of_other_runtimes) | 1960 passed | Before any change. The failing test depends on the Postgres plan. |
| 1 | check.sh green; peer review FAIL (2 high, 5 medium, 2 low) | 1995 passed | Gate DLQ. High: late answer overwrote a settled receipt (R10); outage extension subtracted run-wide credit (AD-35). |
| 2 | check.sh: 2006 passed, 1 failed (same flaky plan test, 4/4 green alone); second review PASS (6 low) | 2006 passed | All nine findings fixed, with a test each. Mutation check proves the late-answer test. |

## Exit

- **Reason:** converged (round-2 review passed, user approved in the gate)
- **Final ratchet:** 2006 passed
- **Escalation (if any):** none yet
