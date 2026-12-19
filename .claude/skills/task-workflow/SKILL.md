---
name: task-workflow
description: Use when starting or resuming a task that needs design decisions, implementation cycles, or implementation and review delegated to subagents. Gives where the task documents go, what each one holds, the flow from settling the design to committing, and how to ask subagents.
---

## Task documents

For each task (= a unit of request from the user, such as one GitHub issue), create a directory `.claude/<session-id>/<task-name>/` and keep the task's documents there. `<session-id>` is the ID of the Claude Code session that starts the task. These directories are not committed. A large task is split into several implementation cycles (= one round of: settle the design → implement → review → commit).

| File                                                     | Role                                                                                                                                                                 | How it is updated                                            |
| -------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------ |
| `status.md`                                              | State: current cycle / step / next action / blockers, plus a cycle history table (results and commit hashes)                                                         | Always overwritten (only the current state)                  |
| `discussion.md`                                          | Decision record: issue → options → evaluation → decision. Includes the reasons, alternatives considered, deferred concerns, and references to where they were closed | Append only (kept as history)                                |
| `plan.md`                                                | Overall plan: scope / settled design / cycle split / invariants                                                                                                      | Stable once settled (changes go through the decision record) |
| `<cycle>-plan.md`                                        | Cycle plan (skill: write-impl-plan)                                                                                                                                  | Same as above                                                |
| `<cycle>-request.md` / `<cycle>-report.md`               | Implementation request / completion report                                                                                                                           | Not changed after creation                                   |
| `<cycle>-review-request.md` / `<cycle>-review-report.md` | Review request (skill: write-review-request) / review report                                                                                                         | Not changed after creation                                   |

Information that must last goes to the permanent documents of the repository (specifications, design documents, ADRs), not to task documents, because nobody reads task documents after the task ends.

## Flow

```txt
Start the task
  → List the issues (create discussion.md; includes reading the InnoDB source)
  → [Design loop] Settle the issues with the user one at a time
      Write the specification in the permanent documents and ask for review; record how the decision was reached in discussion.md (and an ADR if needed)
  → Settle the overall plan (plan.md) (cycle split; one cycle for a small task)
  → [Implementation cycle] × N:
      1. Settle the cycle's issues with the user and write the cycle plan
      2. Implement. Write the implementation request and ask an implementation agent through the Agent tool
         (see "Requests to subagents" below. If the user hands you an implementation request, implement it yourself)
      3. Review. Write the review request (skill: write-review-request) and ask a review agent through the Agent tool
         (if the user hands you a review request, review it yourself).
         Verify the completion report with skill: review-report
      4. Handle the findings. Fix what a fix closes; send findings that affect the design back to the design loop
         (= add them to discussion.md as issues, settle them with the user, then fix)
      5. Carry settled points and deferred concerns back to discussion.md, commit and push, and update status.md
  → End the task (move remaining concerns to places that are read later, and close status.md)
```

When each step ends (and when work is interrupted across conversations), overwrite status.md with the current state so that "what to do next" can always be read from it.

## Requests to subagents

In an implementation cycle, the main agent starts subagents with the Agent tool for implementation and review:

- Implementation agent (including fixes for review findings): specify `model: "opus"`
- Review agent: do not specify `model` (= it inherits the main session's model)
- Keep the request prompt compact (= the request file path + a 1–2 line summary of the work + "follow the Pre-Reads / strict rules / output format"). The request file is the source of truth for the work and the strict rules; do not write the same content in two places
- The strict rules in the request file include "the agent that receives the request does not start subagents and completes the work by itself" and "do not run operations that change git state (add / commit / stash, etc.); only read-only status / diff / log are allowed"
- Ask only after the design decisions are settled with the user. Do not delegate issue analysis or design decisions to subagents

## Invariants (whatever the size of the task)

- Design decisions go into plans and implementation only after they are settled with the user
- Every deferred concern has a written place where it is recorded (verbal notes or completion reports alone are not enough)
- A request file is written as a standalone document that does not depend on the conversation
- Some review (at least a self-review) is done before a commit

## Lighter process by task size

| Kind of task                                                                                | discussion.md | plan.md  | status.md | Independent review                                |
| ------------------------------------------------------------------------------------------- | ------------- | -------- | --------- | ------------------------------------------------- |
| With design decisions (public API or file additions, layout or specification changes, etc.) | Required      | Required | Required  | Required                                          |
| No design decisions, spans several conversations or commits                                 | Optional      | Optional | Required  | User decides                                      |
| No design decisions, done in one conversation and one commit (typo, obvious bug fix, etc.)  | Optional      | Optional | Optional  | Optional (self-review + the user checks the diff) |

Omission makes documents and steps lighter; it is not a rule for skipping checks. Even a task started light gets a discussion.md and goes to the user for decisions as soon as one design decision comes up.
