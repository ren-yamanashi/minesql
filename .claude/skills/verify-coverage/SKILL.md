---
name: verify-coverage
description: Use when a change to the model of a module (`spec/model/models/`) or to the table of the pages that show its items (`spec/visualize/coverage/`) is finished and about to be merged, or when `vp run check:review` reports that no review is recorded under a key that starts with `coverage-review-`. Gives the steps for an AI agent other than the author of the change to review whether each changed row of the table names pages that show the item, or gives a reason that holds, and to record the review.
argument-hint: [models/<module>]
---

Review the table of the pages that show the items of the model of a module against the pages of the module.

Module: $ARGUMENTS (if empty, each module that `vp run check:review` reports under a key that starts with `coverage-review-`)

`vp run check` finds an item of the model that has no row in the table. It does not find a row that names a page that does not show the item, or a reason that does not hold, which this review finds.

## The table

- The table of a module is `spec/visualize/coverage/<module>.json`. It has one row for each item of the model, except the references and the lines left out, under the name of the item (e.g. `rules.evictable`)
- A module needs its table from its first page that a row can name. A module without such a page has no table, and `vp run check:review` asks for no record of this review for it. The change that adds the first such page adds the table
- A row has either `pages`, one or more pages that show the item, or `reason`, why no page shows it. A row need not name every page that shows the item
- A page shows an item when a reader of the page can read what the item states: the text of the item, or a figure, a step or a sentence of the page that states the same
  - A page that states a part of the item shows the item when the part is what the item is about (e.g. what an element is, without each of its attributes)
  - It does not show the item when the part leaves out what the item adds (e.g. the claim of a rationale without its reason, or a rule without the subject that the rule holds for)
  - The form does not matter (e.g. a rule about which node has a field is shown by the condition under that field of a layout that the page draws). A list of titles or links to another page (e.g. the search of the questions page) shows no item
- A reason states a fact that the review can check against the pages or the model, and opens with one of two phrases. A sentence that only says that no page shows the item is not a reason
  - `Left out: ` when a page says that it leaves the subject of the item out (e.g. a step of the simulation says that it takes a value as 0). The reason says what the page says
  - `Not shown yet: ` otherwise. The reason says what the pages show instead, or where they stop (e.g. the rule without the reason that the item adds)
- A row names only the pages that choose the items they show (e.g. the overview, the simulation, the questions), of this module or of another (e.g. the simulation of the checkpoint of the redo log shows rules of the buffer pool). A page that lists every item of a collection (the model, and for the modules they cover the rules, the terms and the layouts) is named in no row, since such a row would say nothing about the item. An item that only such a page shows has a row with a reason
- The author of a change to the model adds, removes or corrects the rows of the changed items, so that `vp run check` passes. `node scripts/check-coverage.ts names <module>`, run in `spec/visualize`, lists the pages whose code writes the ID of each item. It is a hint: a page can show an item without writing its ID (e.g. by following a link of the model from another item), and a page can write the same word for something else (e.g. the name of a CSS class)

## Who reviews, and when

- An AI agent other than the agent that wrote the change reviews. If you wrote the change, start another agent and give it this skill
- Review once for a pull request, when the change to the model and the table is finished. Do not review for each commit or push: `vp run check:review` blocks only the merge, and the other checks do not need the record
- A change to the code of a page does not ask for the review. A page that stops showing an item is found at the next review of the item

## Steps

Run the commands in `spec/model`.

1. Find what changed since the last recorded review
   - `vp run check:review` prints the key and the files of the review of the module (the model of the module and its table), and the record is `reviewed/<key>.json`
   - `git log -1 --format=%H -- <record>` gives the commit that made the record, and `git -C ../.. diff <commit> -- <files of the review>` gives the changed items and the changed rows. The printed paths start at the root of the repository, so without `-C ../..` the diff is empty
   - A module with no record is reviewed as a whole
   - When the diff changes no row and nothing that an item states (e.g. only the lines that an item cites), go to step 4
2. For each changed row, and for the row of each item whose statement changed, read the code of the pages (`spec/visualize/src/pages/<page>/`) and report each of these with the name of the item
   - a row that names a page that does not show the item
   - a row with a reason, though a page of the module that a row can name shows the item
   - a reason that does not hold: the fact is not so, the reason opens with `Left out: ` though no page says so, or the reason only says that no page shows the item
3. The author of the change fixes the table, or the page, for each finding. Review the rows that the fix changed
4. When the review ends with no finding, record it with the command that `vp run check:review` prints (`go run ./cmd/spec-model review set <key>`), and commit the record together with the model and the table that were reviewed
