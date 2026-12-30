---
name: verify-properties
description: Use when a change to the model of a module (`spec/model/models/`) or to its simulation or the property-based tests of the simulation (`spec/visualize/`) is finished and about to be merged, or when `vp run check:review` reports that no review is recorded under a key that starts with `property-review-`. Gives the steps for an AI agent other than the author of the change to review whether the properties state what the rules of the model state and whether a rule lacks a property, to break the changed code of the simulation and see whether a test fails, and to record the review.
argument-hint: [models/<module>]
---

Review the properties that the property-based tests of a module check against the rules of the model of the module.

Module: $ARGUMENTS (if empty, each module that `vp run check:review` reports under a key that starts with `property-review-`)

A property-based test verifies that the simulation keeps a property after any sequence of operations. No tool finds a property that states something else than the model does, or a rule that no property checks, which this review finds.

## Who reviews, and when

- A module without a simulation has no property to review, and `vp run check:review` asks for no record of this review for it. The change that adds the simulation (a page of the module with a directory `simulate`) adds the list of the files of this review, `spec/visualize/property-files/<module>.json`
- An AI agent other than the agent that wrote the change reviews. If you wrote the change, start another agent and give it this skill
- Review once for a pull request, when the change to the model, the simulation and the tests is finished. Do not review for each commit or push: `vp run check:review` blocks only the merge, and the other checks do not need the record

## Steps

Run the commands in `spec/model`.

1. Find what changed since the last recorded review
   - `vp run check:review` prints the key and the files of the review of the module (the model of the module, the code of its simulations and the tests that hold its properties), and the record is `reviewed/<key>.json`
   - `git log -1 --format=%H -- <record>` gives the commit that made the record, and `git -C ../.. diff <commit> -- <files of the review>` gives the changed rules, the changed code and the changed properties. The printed paths start at the root of the repository, so without `-C ../..` the diff is empty
   - A module with no record is reviewed as a whole
   - When the diff changes no rule, no code of a simulation and no property (e.g. only a note of a flow), go to step 6
2. For each changed property, name the rules of the model that the property states, and report each of these with the file and the line of the test
   - a property that states something no rule states, or the opposite of a rule
   - a property that cannot fail: the generated operations never reach the state that the property is about (e.g. a property of an eviction, with a buffer pool that never becomes full)
     - To find it, break the code of the simulation that the property is about (e.g. leave out one latch), run the tests of the property, and restore the code. A property that still passes is a finding
3. For each changed rule, name the properties that check the rule, and report a rule that no property checks though one could
   - A rule can be checked as an invariant when the rule states what holds in every state (e.g. that every dirty page is in the flush list)
   - A rule can be checked against a simple implementation when the rule states the result of an operation (e.g. the records of a B+Tree against an ordered map)
   - A rule that states neither (e.g. the reason for a choice) needs no property
4. When the diff changes the code of a simulation, break the changed lines one place at a time with `node scripts/break-simulation.ts <commit> <page> ...` in `spec/visualize`, with the commit of step 1 (`origin/main` for a module with no record) and the pages of the changed simulations (e.g. `buffer-operate`). Run `node scripts/export-model.ts` there first, since the tests read the exported models
   - The script changes no file. It prints `not found` for each break after which every test still passes. For each of these breaks, report the test that is missing, or say why none is needed: the break changes nothing that a rule states (e.g. only a text or a color), or gives the same result as the code
   - Run the script once for a pull request, and once more on the lines that a fix changed. Its time grows with the changed lines: a break takes about 1 second in the buffer pool, and longer in the B+Tree and the tablespace, whose tests are longer
5. The author of the change fixes the tests, the simulation or the model for each finding. Review the rules, the code and the properties that the fix changed
6. When the review ends with no finding, record it with the command that `vp run check:review` prints (`go run ./cmd/spec-model review set <key>`), and commit the record together with the model, the code and the tests that were reviewed
