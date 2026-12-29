# The morning AML review queue

Author: Amirhossein Jahangirian. Maximum five pages. Replace every <...> with your own measured result.

## 1. Architecture

```mermaid
flowchart LR
  F[CSV deliveries] --> B[Bronze] --> S[Silver] --> Q{Quality gate}
  S --> X[Quarantine]
  Q -->|pass| G[Gold] --> P[Versioned, masked publication] --> A[Analyst]
  Q -->|fail| K[Previous version stays current]
  AF[Airflow DAG] -.orchestrates.-> B
  C[Spark master + 2 workers] -.runs.-> S
```

## 2. Rules and evaluation
<signals, thresholds, weights and why; the Git tag of the frozen rules>

| Date | Limit | True positives | False positives | Precision | Recall |
|---|---|---|---|---|---|
| <> | 20 | <> | <> | <> | <> |
| <> | 50 | <> | <> | <> | <> |

Recommended limit: <> because <>. One mistake, using only history available then: <>.

## 3. Experiments
| # | Input change | Expected | Observed | Proof | Run ID |
|---|---|---|---|---|---|
| 1-8 | <from results/experiments.json> | | | | |

## 4. Performance
| Setup | Seconds (3 runs) | Shuffle bytes | Cores, memory, partitions | Same output |
|---|---|---|---|---|
| 1 worker, default | <> | <> | <> | <> |
| 2 workers, default | <> | <> | <> | <> |
| 2 workers, by account | <> | <> | <> | <> |

Evidence that both workers ran tasks: <executor table / Spark UI>. Why runtime changed: <use the plan>.

## 5. Governance and analyst note
<denied-read output, manifest of one published version, the note about the rank-50 case>

## 6. Limits
<what you did not test or would change>
