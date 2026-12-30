---
name: verify-properties
description: Use when a change to the model of a module (`spec/model/models/`) or to the property-based tests of its simulation (`spec/visualize/`) is finished and about to be merged, or when `vp run check:review` reports that no review is recorded under a key that starts with `property-review-`. Gives the steps for an AI agent other than the author of the change to review whether the properties state what the rules of the model state and whether a rule lacks a property, and to record the review.
argument-hint: [models/<module>]
---

Review the properties that the property-based tests of a module check against the rules of the model of the module.

Module: $ARGUMENTS (if empty, each module that `vp run check:review` reports under a key that starts with `property-review-`)

A property-based test verifies that the simulation keeps a property after any sequence of operations. No tool finds a property that states something else than the model does, or a rule that no property checks, which this review finds.

## Who reviews, and when

- A module without a simulation has no property to review, and `vp run check:review` asks for no record of this review for it. The change that adds the simulation (a page of the module with a directory `simulate`) adds the gate of this review in `.markgate.yml`
- An AI agent other than the agent that wrote the change reviews. If you wrote the change, start another agent and give it this skill
- Review once for a pull request, when the change to the model and the tests is finished. Do not review for each commit or push: `vp run check:review` blocks only the merge, and the other checks do not need the record

## Steps

Run the commands in `spec/model`.

1. Find what changed since the last recorded review
   - `vp run check:review` prints the key of the review of the module, and the record is `reviewed/<key>.json`. `go tool markgate verify <key> --hash files --explain` lists the files of the review: the model of the module and the tests that hold its properties
   - `git log -1 --format=%H -- <record>` gives the commit that made the record, and `git diff <commit> -- <files of the review>` gives the changed rules and the changed properties
   - A module with no record is reviewed as a whole
   - When the diff changes no rule and no property (e.g. only a note of a flow), go to step 5
2. For each changed property, name the rules of the model that the property states, and report each of these with the file and the line of the test
   - a property that states something no rule states, or the opposite of a rule
   - a property that cannot fail: the generated operations never reach the state that the property is about (e.g. a property of an eviction, with a buffer pool that never becomes full)
     - To find it, break the code of the simulation that the property is about (e.g. leave out one latch), run the tests of the property, and restore the code. A property that still passes is a finding
3. For each changed rule, name the properties that check the rule, and report a rule that no property checks though one could
   - A rule can be checked as an invariant when the rule states what holds in every state (e.g. that every dirty page is in the flush list)
   - A rule can be checked against a simple implementation when the rule states the result of an operation (e.g. the records of a B+Tree against an ordered map)
   - A rule that states neither (e.g. the reason for a choice) needs no property
4. The author of the change fixes the tests or the model for each finding. Review the rules and the properties that the fix changed
5. When the review ends with no finding, record it with the command that `vp run check:review` prints (`go tool markgate set <key> --hash files`), and commit the record together with the model and the tests that were reviewed
