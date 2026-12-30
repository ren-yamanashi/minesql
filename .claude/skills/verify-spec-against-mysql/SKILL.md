---
name: verify-spec-against-mysql
description: Use when a change to the specification of a module that has a model (`spec/docs/`) is finished and about to be merged, or when `vp run check:review` reports that no review is recorded under a key that starts with `mysql-review-`. Gives the steps for an AI agent other than the author of the change to compare the changed sentences of the specification with the source of MySQL, and to record the review.
argument-hint: [models/<module>]
---

Compare the specification of a module with the source of MySQL.

Module: $ARGUMENTS (if empty, each module that `vp run check:review` reports under a key that starts with `mysql-review-`)

The specification follows MySQL, and states each point where MineSQL differs under `MineSQL 特有の仕様`. No tool finds a sentence that states something else than MySQL does, which this review finds.

## Who reviews, and when

- An AI agent other than the agent that wrote the change reviews. If you wrote the change, start another agent and give it this skill
- Review once for a pull request, when the change to the specification is finished. Do not review for each commit or push: `vp run check:review` blocks only the merge, and the other checks do not need the record

## Steps

Run the commands in `spec/model`. The source of MySQL is the local checkout that `.claude/CLAUDE.md` names.

1. Confirm that the checkout of the source of MySQL is at the commit that `.claude/CLAUDE.md` names
   - `git -C <checkout> rev-parse HEAD` gives the commit of the checkout. If it is another commit, check out the tag that `.claude/CLAUDE.md` names
   - If the checkout has changes that are not committed, do not check out the tag. Stop the review and report the changes
2. Find the sentences that changed since the last recorded review
   - `vp run check:review` prints the key of the review of the module, and the record is `reviewed/<key>.json`. `git log -1 --format=%H -- <record>` gives the commit that made the record, and `git diff <commit> -- ../../<file of the specification>` gives the changed lines
   - A module with no record is reviewed as a whole
3. For each changed sentence that states a behavior, find the code of MySQL that does what the sentence states, and read the whole function
   - The reference of the module (`reference/` next to the specification) links the sentences to the source, and is a place to start from
   - For a sentence under `MineSQL 特有の仕様`, compare what the sentence says MySQL does (e.g. that MySQL does not increment the modify clock of the page of the right sibling node)
4. Open the report with the commit of the source that was read. Report each of these with the line of the specification, and the file and the line of the source
   - a sentence that states something else than the code does (e.g. the order of two steps, a condition, a value)
   - a sentence outside `MineSQL 特有の仕様` that the code of MySQL does not do
   - a sentence whose code was not found. Say that it was not found, and do not guess
5. The author of the specification decides the fix for each finding. Compare the sentences that the fix changed
6. When the review ends with no finding, record it with the command that `vp run check:review` prints (`go run ./cmd/spec-model review set <key>`), and commit the record together with the specification that was reviewed
