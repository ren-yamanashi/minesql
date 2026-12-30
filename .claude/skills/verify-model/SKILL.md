---
name: verify-model
description: Use when a change to the specification of a module (`spec/docs/`), to its model (`spec/model/models/`) or to its TLA+ descriptions (`spec/model/tla/`) is finished and about to be merged, or when `vp run check:review` reports that no review of a model is recorded. Gives the steps for an AI agent other than the author of the change to review the changed items of the model against the lines of the specification that the items cite, and the definitions in TLA+ against the items that they name, and to record the review.
argument-hint: [models/<module>]
---

Review the model of a module against the specification of the module, and the TLA+ descriptions of the module, when it has any, against the model.

Module: $ARGUMENTS (if empty, each module that `vp run check:review` reports)

`vp run check` finds a line of the specification that no item of the model cites. It does not find what a citing item leaves out or adds, which this review finds.

## Who reviews, and when

- An AI agent other than the agent that wrote the change reviews. If you wrote the change, start another agent and give it this skill
- Review once for a pull request, when the change to the specification, the model and the TLA+ descriptions is finished. Do not review for each commit or push: `vp run check:review` blocks only the merge, and the other checks do not need the record

## Steps

Run the commands in `spec/model`.

1. Find what changed since the last recorded review
   - The record of a module is `reviewed/model-review-<module>.json`, with `-` for each `/` and `_` of `<module>` (e.g. `reviewed/model-review-011-storage-003-buffer.json`). `git log -1 --format=%H -- <record>` gives the commit that made the record, and `git diff <commit> -- models/<module> tla/<module> ../../<file of the specification>` gives the changed lines of the specification, the changed items of the model and the changed definitions in TLA+
   - A module with no record is reviewed as a whole
2. Write the sheet of the sections of the specification that hold a changed line or a changed item, with `go run ./cmd/spec-model review sheet models/<module> <section> ...`. The sheet lists each item of the model below the lines of the specification that the item cites, and then the lines that the model leaves out
   - An item that cites no line is only in the sheet of the whole module (`review sheet models/<module>`)
3. Read the changed items, and the items that cite a changed line, and report each of these with its line number
   - a statement of a cited line that no field of the item holds
   - a statement of the item that the cited lines do not make
   - a statement held as a sentence (e.g. in `notes`) though `schema.cue` has a field for it (e.g. a condition, an exception, a case)
   - something the cited lines refer to that another item holds (e.g. the rule that a step of a flow applies), which the item does not name
   - a statement that `schema.cue` has no field for, so that it can only be held as a sentence
   - a line in `excluded` that the reason does not hold for
   - a mark of what differs from MySQL (`differsFromMySQL`) that does not hold: an item without the mark though a line of the specification states that MySQL does otherwise, an item with the mark though neither a line of the specification nor the source of MySQL shows a difference, or a mark that names another part than the one that differs
   - a sentence about what MySQL does (`inMySQL`) that says otherwise than the lines that the item cites
4. When the module has TLA+ descriptions (`tla/<module>/*.tla`), read the changed definitions, and the definitions whose comment names a changed item (e.g. `"rules.merge-right"`), and report each of these with its line number
   - a definition that does something else than the named item or part states
   - a statement of the named item or part that the definition leaves out, unless a comment says that it is left out or the description has nothing that the statement is about (e.g. a description without a crash, and a statement about the redo log)
   - a definition that does what an item states, and whose comment does not name the item
5. The author of the change fixes the model or the TLA+ description for each finding, adding the field to `schema.cue` first when the model has none. Review the items and the definitions that the fix changed
6. When the review ends with no finding, record it with `go run ./cmd/spec-model review set models/<module>`, and commit the record together with the specification, the model and the TLA+ descriptions that were reviewed
