# How work is tracked

This is a solo portfolio project, so the process is deliberately small. It is
still run like product work rather than a personal script collection: decisions
are written down, work is scoped as issues with acceptance criteria, and
milestones describe outcomes instead of file changes.

## Where things live

| Thing | Location |
| --- | --- |
| Problem framing, users, source model | [product/PRODUCT_MAP.md](product/PRODUCT_MAP.md) |
| Decision records (accepted, design, open) | [product/DECISIONS.md](product/DECISIONS.md) |
| Milestones and sequencing | [product/ROADMAP.md](product/ROADMAP.md), GitHub milestones |
| Scoped work | GitHub issues with user stories and acceptance criteria |

## Issue conventions

Every issue answers four questions before any code is written:

1. **Story** — who wants this and why, in one sentence.
2. **Acceptance criteria** — observable behaviour, written so a reviewer can
   check it without reading the implementation.
3. **Out of scope** — what this issue deliberately does not cover, so scope
   creep is visible.
4. **Risk / open question** — what could make this wrong, and what would change
   the decision.

Bugs get the same treatment. A bug report that says "deletion removed the wrong
thing" is not actionable until it names the state that produced it.

## Milestones

Milestones are outcomes, not releases of convenience:

- **v0.3.0 — Politeness and quality.** Request pacing that behaves, and audio
  quality that is measured rather than assumed.
- **v0.4.0 — Multi-channel union.** Two channels become one library without
  duplicate files.
- **Future / exploration.** Ideas that are documented so they are not lost, but
  explicitly not built yet.

## What a reviewer should look for

- Every shipped behaviour in the README has a test or a command that proves it.
- Anything not built is described as designed or open, never implied to work.
- Decisions that were reversed keep their original rationale in
  [product/DECISIONS.md](product/DECISIONS.md) rather than being silently
  rewritten.
