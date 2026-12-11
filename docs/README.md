# Documentation guide

Start with the overview in the [repository README](../README.md), then choose
the reference that fits your task.

| Read | Purpose |
| --- | --- |
| [Architecture decisions](0001-architecture-decisions.md) | System boundaries and lifecycle policy |
| [Scheduler design](0002-wdrr-scheduler-design.md) | Active library behavior and correctness contract |
| [Delivery roadmap](0003-implementation-plan.md) | Completed milestones and remaining acceptance work |
| [Implementation inventory](implementation-status.md) | Requirement-by-requirement source and test evidence |
| [Operator runbooks](operations/README.md) | Diagnosis, recovery, bounded repair and maintenance |
| [Decision index](decisions/README.md) | Detailed rationale collected by topic, with stable decision IDs |
| [Agent guides](../.github/agent-guides/README.md) | Coding, migrations, verification and branching conventions |

The library is functionally verified within the [delivery scope](decisions/delivery.md#decision-0109).
The [completion audit](decisions/delivery.md#decision-0110) records the actual
verification matrix. These records do not establish production acceptance.
Load/performance/storage validation is deferred under
[0094](decisions/delivery.md#decision-0094); applications own deployment and provider integration.

## Maintaining these docs

Keep current behavior in the active design and implementation evidence in the
inventory. Keep the roadmap concise; remove incremental progress narration once
its outcome is recorded. Record substantial new decisions as sections in the
appropriate [topic collection](decisions/README.md), using the next unused
four-digit ID and an explicit `decision-NNNN` anchor. IDs are never reused;
0108 is retired and the next ID is 0114. Update the topic index and relevant
guides when conventions change. Git history retains the former individual files.

The [archived proposal](archive/0000-postgres-fair-queue-scheduler-design.md)
is historical context and cannot override the active design.
