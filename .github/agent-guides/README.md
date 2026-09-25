# Agent guides

These are the detailed, tool-neutral working guides for this repository.
`AGENTS.md` routes tasks here. `CLAUDE.md` and
`.github/copilot-instructions.md` are compatibility pointers; they must not
define separate policy. No repository-specific agent skill is needed while the
project is still a scaffold.

| Guide | Use it for |
| --- | --- |
| [Implementation](implementation.md) | Current repository layout, public crate boundaries, milestone scope, and documentation hygiene |
| [Workspace evolution](workspace.md) | Workspace boundaries and when to add another Cargo member |
| [Migrations](migrations.md) | Naming, writing, applying, and verifying PostgreSQL schema migrations |
| [Correctness](correctness.md) | WDRR, database transactions, replicas, leases, rate, lifecycle, cache, and outbox review |
| [Verification](verification.md) | Choosing and running checks that prove behavior and documentation changes |
| [Branching and releases](branching.md) | Feature-level PR branches, small commits, milestone integration, document ID collisions, and releases |

The [ordered documentation index](../../docs/README.md) identifies the active
technical design, architecture decisions, milestone plan, and archived
proposals. Read the active design as the product contract.

Update the relevant guide when an implementation convention changes. Keep
guides about how to work; put product decisions and detailed algorithms in the
active design. For material changes to a decision or guarantee, create the
next numbered document and update the index. Check that links and commands
still match the repository after editing guidance.
