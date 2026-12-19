---
name: review-report
description: Always use this when receiving the completion report of another agent (a completion report for an implementation instruction document such as impl-step / impl-arch), or when self-evaluating a completion report you issued yourself. The purpose is not to take the report's claims at face value but to check all changes with your own eyes.
---

When you receive the completion report of another agent, always review it in the following order. The purpose is not to take the report's claims at face value but to check all changes with your own eyes.

## Steps

1. Grasp all changed files — run `git status --short` and `git diff --stat` and check the list of changed files and the line counts. Reconcile them with the list of changed files in the report
2. Check the diff of every changed file in order — run `git diff` in order for every file listed in the report, and read the content. Do not miss any of the "implementation files / test files / doc files". There is no file you may skip (this prevents failures such as looking only at 5 internal implementation files + 3 test files and overlooking 3 doc files and 1 caller-follow-up file)
3. Confirm consistency with the design intent — for each diff, verify with the code as evidence whether "it follows the Non-Negotiables / Verification Requirements of the instruction document", whether "there is any side effect (a missed caller follow-up, a deadlock risk, a ripple into existing specifications)", and whether "the claims of the report match the actual code". When the report presents a "result of examination" (= "after examining other tests, none apply", "after checking other paths of the same kind, leave them untouched", "the Commit path structurally cannot occur", etc.), also verify that examination independently with grep / Read. Even if the logic of the report looks clear, the individual grounds (= the actual state of the file / line / function) may diverge from the description
4. Run the tests — run `vp run test` and confirm that all tests are green. Even if the tests are green, do not skip 1-3 above (green only means "it compiled and the existing tests passed", and does not guarantee that there are no new bugs or oversights)
5. Confirm compliance with the doc conventions — if docs were changed, check "no bold / no function names, struct names, or method names / logic-level description"
6. Report minor concerns and decisive concerns separately — state explicitly "OK to commit / fix needed / user decision". Do not write only "the tests are green so OK"

## Prohibitions

"Checked the diff of a few files picked from the list of changed files listed in the report" does not satisfy step 2. Check all files in order. Do not skip steps 1-5.

Accepting a report that claims a "result of examination" without verifying that examination independently does not satisfy step 3. Do not skip it with "the logic is clear so OK" or "the explanation in the report is enough". Independently check the grounds claimed by the report (= file / line / function) with grep / Read.

"Leaving 'I did not verify this independently' as a minor concern" is a compromise; verify first. Even when the verification cost is high, try at least a minimum check before compromising. Even if the user has not stated "thoroughly", detailed verification is expected by default.

Judging the behavior of a function only from the range displayed by grep `-A N` (= display limited to a fixed number of lines) does not satisfy step 3. Always be aware that the function body may exceed `-A N`, and when judging on the basis of "the behavior of the function (= side effects, internal calls, `MarkModified`, lock release, etc.)", confirm the whole function with Read. Before asserting "I checked the actual code", recheck whether the check is complete "for the whole function" (= claiming an "implementation fact" while the grep display range does not reach the end of the function leads to a factual error, and causes misjudgments and unnecessary fix requests).

## Recording concerns judged to be handled in another Phase / another issue

When you find a "**concern that is not a commit blocker but should be handled in the future**" in the review conclusion (= e.g. unifying the signatures of related APIs, correcting the explanation of the grounds of a derived issue, a leak path in existing code, follow-up outside the Phase scope), always **record it in writing** in one of the following. Do not end by only saying verbally "will be handled in another Phase / another issue" (= the traceability of the discussion history is lost, the same concern is rediscovered in the future, and the grounds of past decisions can no longer be traced).

### Choosing where to record

| Kind of concern                                                                                                                                                    | Where to record                                                                                                                                                                                                        |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Correction of the explanation of the grounds of a derived issue (= it turned out that the grounds of a past decision were wrong, but the decision itself is valid) | Add a "correction subsection" to the derived-issues section of the relevant `discussion.md` + also correct the quoted passages in the related plan (= detailed instruction document)                                   |
| Unifying the signature of a related API outside the Phase scope (= e.g. "`fetchSecondaryIndexRecords` should also take a `*Transaction` argument in the future")   | Describe it in the "Concerns" field of the completion report of that Phase + aggregate it into a list of remaining issues in the request / report of the Phase that completes the Group (= the integration test Phase) |
| Leak path in existing code (= e.g. "latch leak when `mtr.Commit()` errors")                                                                                        | The "Concerns" field of the completion report of that Phase + describe it as a bug / leak path in the related ADR / architecture doc                                                                                   |
| Design decision carried over to another Group / another ADR                                                                                                        | Describe it in a roadmap document or a new ADR                                                                                                                                                                         |

### Prohibitions

- Do not record by only saying verbally "will be handled in another Phase"
- Leaving it only in the completion report with "it is written in the report's concerns field so OK" is insufficient (= if there is a concern that the report will no longer be referenced after the Phase is complete, transfer it to a place that continues to be referenced, such as a roadmap / ADR / discussion.md)
- Do not rely on "I will remember it when the next Phase starts" (= anything handled in another Group / another issue is explicitly written in a place that continues to be referenced)
