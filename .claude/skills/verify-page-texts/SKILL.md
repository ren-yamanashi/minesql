---
name: verify-page-texts
description: Use when a change to the Japanese texts that a page shows (the sentences of a model in `spec/model/models/`, or the texts in the code of `spec/visualize/src/`) is finished and about to be merged, or when `vp run check:review` reports that no review is recorded under a key that starts with `text-review-`, or before a pull request that changes such a text takes in or is merged into `main`. Gives the steps for an AI agent other than the author of the change to review whether the changed texts call one thing by one word and say what each verb acts on, to record the review, and to compare the new words of the pull request with those of `main`.
---

Review the changed Japanese texts of the pages.

`vp run check` finds a word that the glossary (`spec/docs/glossary.md`) tells not to use. It does not find two words for one thing that the glossary does not have, or a sentence that leaves out what its verb acts on, which this review finds.

## The texts

- `spec/visualize/texts/` has one list for each module (`<module>.json`) and one for the files that every module uses (`shared.json`). Each list has its own record
- A list has the texts under the place that has them: an item of a model (e.g. `011_storage/003_buffer:rules.evictable`), or a file of the code (e.g. `src/pages/buffer-overview/parts.ts`)
- `{…}` in a text stands for a value that the code puts there
- `vp run write-texts`, run in `spec/visualize`, writes the lists. `vp run check` fails when a list differs from the texts

## Who reviews, and when

- An AI agent other than the agent that wrote the change reviews. If you wrote the change, start another agent and give it this skill
- Review once for a pull request, when the change is finished. Do not review for each commit or push: `vp run check:review` blocks only the merge, and the other checks do not need the record

## Steps

Run the commands in `spec/model`.

1. `go run ./cmd/page-texts changed` writes the texts of all the lists that changed since the last recorded review of their list. For a list without a record, it writes all the texts. When it writes nothing (e.g. a text was only removed), go to step 6
2. `go run ./cmd/page-texts words` writes the words that only the changed texts use, each with a text that uses it, and then the words that the other texts of all the lists use. For each word of the first list, judge whether a word of the second list, another word of the first list, or a word of the glossary names the same thing
3. `go run ./cmd/page-texts clauses` writes the clauses of the changed texts that end with a verb that takes an object and have no object. For each clause, judge whether a reader can tell the object from the text itself, from the texts beside it in the list, or from the page (`spec/visualize/src/`)
4. Read the changed texts, and report each of these with the place and the text
   - a word that names the same thing as another word of the texts or of the glossary (e.g. 規則 and 決まり)
   - a word of the column 機械が探さない言い換え of the glossary, used for the thing that the row tells not to use it for (e.g. 固定 for a Pin)
   - a sentence that does not say what its verb acts on, or what acts, when a reader cannot tell it either (e.g. ディクショナリの定義が持つ, without what the definition holds)
   - Do not report a text only because it is hard to read, or a label whose object is the heading or the picture beside it
5. The author of the change fixes the text for each finding. When two words name the same thing, the author keeps one word and adds the other to the glossary as a word not to use, so that `vp run check` finds it from then on. A sentence of a model follows the specification, so the author changes the specification first when the sentence comes from it. Review the texts that the fix changed
6. When the review ends with no finding, record it with the commands that `vp run check:review` prints, one for each list that changed (`go run ./cmd/spec-model review set <key>`), and commit the records together with the lists that were reviewed

## Before the pull request takes in main or is merged

Two pull requests that change the lists of different modules do not conflict, and neither review sees the texts of the other. So compare the words that the two began to use, before `main` is taken into the branch, or before the merge when it is not taken in. After `main` is taken in, the command no longer finds them.

1. Run `git fetch origin main`, then `go run ./cmd/page-texts new-words origin/main` in `spec/model`. It writes the words that this branch began to use since it left `main`, and the words that `main` began to use since then, each with a text that uses it
2. When it writes `nothing to compare`, one of the two has no new word, and nothing is left to do
3. Otherwise an AI agent other than the author judges whether a word of one list names the same thing as a word of the other, and reads nothing else. When two words do, the author keeps one word as in step 5 above, and the texts that this changes are reviewed as above
4. No record is made of this comparison
