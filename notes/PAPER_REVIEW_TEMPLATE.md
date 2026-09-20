# LearnDB paper and experiment review

Copy this template for an anchor paper from the [PhD study plan](../docs/PHD_STUDY_PLAN.md). Leave observations blank until measured. Record uncertainty explicitly.

## Identity and scope

- Paper / authors / venue / year / primary-source link:
- Read sections, date, time spent:
- Related LearnDB example and commit:
- What I understood / what remains unresolved:

## Argument reconstruction

1. Problem, workload, and objective:
2. Baseline mechanism and its bottleneck:
3. Proposed mechanism, drawn as a request/data/state path:
4. Assumptions: hardware, data distribution, failure model, semantics:
5. One invariant or derivation, with symbols and units:
6. One concrete trace and one counterexample or boundary case:
7. Alternatives rejected by the authors; an alternative I would test:

## Evidence critique

- Author claim and exact supporting section/figure:
- Baselines, hardware, data, budgets, and timing boundaries:
- Which ablation supports causation? Which confound remains?
- What is hidden by an average or aggregate metric?
- Under what changed workload could the conclusion fail?
- Separate: author result / my inference / my local measurement.

## Proposed LearnDB experiment

- Falsifiable hypothesis and competing explanation:
- Mechanism being modeled; parts of the paper not reproduced:
- Baseline / intervention / negative control:
- Correctness oracle, duplicates/NULLs/order/numeric rules:
- Independent variable / controlled variables / observed metrics:
- Instrumentation boundaries and overhead:
- Build, data, cache policy, run order, repetition plan:
- Decision rule, failure criterion, and timeout treatment:
- Raw result paths and all observations, including failures:
- Analysis, uncertainty, and conclusion:

## Research extension and defense

- What unresolved question remains after the evidence?
- Closest prior work and why this is more than a parameter change:
- Smallest experiment that could refute the idea:
- Two-minute explanation without notes:
- Three follow-up questions I cannot yet answer:
- Next action; evidence required before calling this understood:
