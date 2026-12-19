---
name: write-review-request
description: Always use this when creating a review request that asks another agent to independently review an implementation. Provides the structure of the review perspectives, the collection of known items, the severity classification, and the output format.
---

A review request is a document for having an independent pair of eyes verify an implementation before it is committed. Write it as an independent document that the review agent can complete without conversation context. The quality of the request determines the quality of the review: if the verification items are vague the review becomes superficial, and if the known items are missing from the description, the result is noise from re-flagging settled items.

The review report **doubles as a fix request**: have it write only what needs fixing, and have it output in a form that can be handed to the fix agent as is (= the output format described later).

## Steps

1. Settle the review target — check the changed files with `git status --short` and cross-check them with the implementation plan and the completion report. In the request, instruct a "three-way reconciliation" (= confirming that git status / the plan / the completion report agree) instead of a fixed list, and write that a change outside the expected range is "flagged unless the reason can be identified"
2. Collect the known items — pick out the transitional items, issues deferred to later phases, and out-of-scope items from the issue summary document (= equivalent of discussion.md) and the plan, and put them in the "no need to re-flag (= but objections to their validity are welcome)" list
3. State how to prevent false findings — identify the settled design decisions that are "different from InnoDB but intentional" and the known transitional divergences between doc and implementation, and state explicitly "do not flag on this ground", with the grounds (= the number of the settled issue and where it is recorded)
4. Specify the InnoDB references — settle, by actually reading them yourself, the InnoDB functions and line numbers you want the review to compare against, and include them in the Pre-Reads
5. Create the request at `.claude/<session-id>/<task-name>/<cycle>-review-request.md` (= the output destination is `<cycle>-review-report.md`. If the task is already in progress with a different layout, follow that task's existing layout and naming)
6. Ask by starting a review agent (= no `model` specified; it inherits the main session's model) with the Agent tool (= the request prompt is the template described later. The request is the source of truth for the work content and strict rules, and they are not written twice in the prompt)

## Structure of the request

| Section              | Content                                                                                                                                                                                                                                                                                                                                         |
| -------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Background           | A 1-sentence description of the project + a summary of the implementation under review. State "uncommitted", "independent review before commit", and "perform the review only and do not modify any code"                                                                                                                                       |
| Review target        | The instruction for the three-way reconciliation + a list of the expected change range + an instruction to check the diff for unintended changes to existing parts                                                                                                                                                                              |
| Pre-Reads            | The implementation request (= **the reference for reconciliation in the review**) / the implementation plan / the completion report (= state that it is **the target whose claims are verified independently, not taken at face value**) / the relevant sections of the issue summary / related docs / the relevant places of the InnoDB source |
| Review perspectives  | The 7 perspectives described later                                                                                                                                                                                                                                                                                                              |
| Known recorded items | The no-need-to-re-flag list (= state that technical objections to the recorded decisions themselves are welcome with grounds)                                                                                                                                                                                                                   |
| Strict rules         | The mandatory items described later                                                                                                                                                                                                                                                                                                             |
| Output               | The output destination path and format of the report                                                                                                                                                                                                                                                                                            |

## Review perspectives (= 7 perspectives)

| #   | Perspective                                                     | How to write                                                                                                                                                                                                                                                                          |
| --- | --------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1   | Consistency with the plan and the request                       | List them in a mechanically checkable form (= number of replaced locations, conditions to be reproduced with grep, number of assert locations, agreement with the settled form of the signatures)                                                                                     |
| 2   | Consistency with the docs                                       | The content and conventions of the updated docs (= no bold, no function names, logic level, a space between full-width and half-width characters) + state that **transitional divergences must not be falsely flagged**                                                               |
| 3   | Consistency with InnoDB                                         | An instruction to **always Read the actual InnoDB code** and compare + the functions and line numbers to refer to + a ban on flagging settled intentional differences                                                                                                                 |
| 4   | Code quality                                                    | Apply the 9 perspectives of `.claude/skills/review-go/SKILL.md` + list the points to watch especially in this phase + distinguish whether an improvement proposal falls under "fix instructions" or "items for user decision"                                                         |
| 5   | Test quality                                                    | Correctness of test follow-up (= literal shifts, handling of tests of deleted APIs, coverage decrease), effectiveness of the assertions of new tests, GIVEN / WHEN / THEN, existing conventions (= 1 function = 1 Test function, implementation definition order, scenarios in t.Run) |
| 6   | Mechanical confirmation of constraint compliance                | grep for internal-plan context (= "Phase", "Group", "issue number", "plan", etc.), godoc conventions, **self-running** `vp run test` / `vp run lint` (= do not trust the execution results in the completion report)                                                                  |
| 7   | Independent verification of the claims of the completion report | Have them independently check the claims of the list of changed files, public API diff, grep results, and verification results, down to the grounds (= the actual state of the file / line / function). Include "are there other concerns that have not been raised"                  |

## Items that must be included in the strict rules

- Review only. Do not modify, add, or delete any code
- Do not start subagents; complete the work with your own hands (= Read / grep / Bash, etc.). Do not perform operations that change the git state (= add / commit / stash, etc.)
- Always confirm any comparison with InnoDB by Read / grep of the actual source before writing it. If it could not be confirmed, state "unconfirmed" explicitly
- Always attach `file path:line number` and the grounds to a finding, and write the concrete fix
- Divide the findings into two: "fix instructions" (= what needs fixing) and "items for user decision" (= what involves a design decision, where the user decides whether and how to fix it). Write only what needs fixing in the fix instructions, and do not mix in confirmation results, impressions, or proposals whose necessity is ambiguous
- Carry out all perspectives without omission, and in the review execution summary report, one line per perspective, what was done and whether there were findings (= leave evidence of execution even for perspectives with zero findings)

## Output format (= written in the request. Review report = fix request)

1. Fix instructions — numbered. Each item has "Target (= `file path:line number`) / Problem and grounds / Fix (= concrete change) / Whether test follow-up is needed". Write it at a granularity that the fix agent can carry out without conversation context. **Write only what needs fixing** (= do not write confirmation results or impressions where there was no problem)
2. Items for user decision — findings that involve a design decision (= where the user decides whether and how to fix). Do not mix them into the fix instructions. If there are none, write "None"
3. Review execution summary — one line for each of perspectives 1 to 7 (= what was confirmed and whether there were findings) + the execution results of `vp run test` / `vp run lint`
4. Conclusion — "OK to commit" if both the fix instructions and the items for user decision are zero, otherwise "Fixes needed" (= do not write only "the tests are green so OK")
5. Strict rules when fixing — have a standard block for the fix agent included at the end of the report: change only the range listed in the fix instructions (= minimal diff) / do not change settled design decisions / do not write internal-plan context in the code / no bulk replacement scripts / confirm `vp run test` / `vp run lint` are green / the path of the destination of the fix completion report

## Template of the request prompt

```text
Read `<path of the review request>` and carry out the review as written.

This is a pre-commit independent review of <summary of the implementation> of minesql (an RDB written in Go). Perform the review only and do not modify any code.

- Read all of the "Pre-Reads" of the request before starting
- Follow the "Review perspectives" and "Strict rules" of the request strictly
- Create the review report at `<path of the review report>` according to the "Output" format of the request
```

## Prohibitions

- Do not skip the collection of known items (= step 2) and the statement on preventing false findings (= step 3). If skipped, noise comes back in the form of re-flagging of settled items and false findings on intentional differences
- Do not drop perspective 7 (= independent verification of the completion report). Always instruct the reproduction of the report's claims (= re-running grep, running the tests yourself)
- Do not write the InnoDB references of the Pre-Reads without actually reading them yourself (= the line numbers written in the request must also be verified)
- Do not leave dependence on conversation context in the request (= "as discussed earlier", etc.). Write all references as file paths
- Do not let design-decision findings enter the fix instructions. Because the fix request is handed to the fix agent as is, an item that enters the fix instructions is reflected in the implementation without going through user confirmation (= separating them into the items for user decision prevents findings that affect the design from bypassing the design settlement loop)
