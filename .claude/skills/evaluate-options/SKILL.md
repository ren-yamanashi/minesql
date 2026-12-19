---
name: evaluate-options
description: Always use this when comparing and evaluating multiple options (proposals) on a design decision issue, including building the evaluation-axis table, presenting a recommended option, evaluating the Context of an ADR, and discussing a review finding that is sent back to design. Provides a format that prevents confirmation bias through evidence categories, deciding-factor cells and steelman.
---

Follow the format below when comparing and evaluating multiple options.

## Why constrain by "format"

Prohibitions based on intent, such as "evaluate fairly" or "no cherry-picking", do not work. The reason is that whoever is generating the evaluation believes at that moment that they are being fair. The failures that actually happen are not deliberate omissions but (1) generating confirmatory evidence after the recommendation has already been decided (= writing claims favorable to the recommendation without verifying them), and (2) asymmetric verification (= actually reading only the code that supports the recommendation, and not reading the side that could refute it). A past example: the cost of a non-recommended option was written as "unrealistic" without a derivation, and the absence claim "there is no specific branch" was written without looking for files on the refuting side; as a result a wrong recommendation was presented and was overturned by the user's objection.

Therefore every obligation of this skill is defined in a form whose compliance can be judged mechanically from the appearance of the deliverable. Do not present a table that does not meet the obligations.

## Structure of the evaluation axes

- Write it as a table with rows = evaluation axes and columns = options
- Always include these evaluation axes: 1. Consistency with InnoDB 2. Appropriateness of the implementation as an RDB 3. Others (= added per issue)
- For each axis, write both the advantages and the disadvantages as facts
- Do not include process-side axes (= ease of review, implementation size, phase management cost). Evaluate only on the correctness of the design
- Do not revive a policy that was rejected in the past by rewording it or placing it in another context. If the premise has changed, state the change explicitly and reconfirm

## Obligation 1: per-cell evidence category

For every cell of the table, attach an evidence category to each claim in the cell.

| Category   | Meaning                                                                        | Notation example       |
| ---------- | ------------------------------------------------------------------------------ | ---------------------- |
| Read       | Implementation fact or InnoDB source confirmed with Read / grep                | `[Read fill.go:30-34]` |
| Settled    | Settled design fact (= already recorded in a doc / decision record / ADR)      | `[Settled fsp.md:132]` |
| Inferred   | Derivation from Read / Settled facts. Write the derivation process in the cell | `[Inferred]`           |
| Unverified | Claim for which no means of confirmation has been run                          | `[Unverified]`         |

A table with a cell that has no category is incomplete and is not presented. Claims on the InnoDB axis are allowed only in the Read category (= do not write InnoDB behavior that has not been read).

## Obligation 2: explicit deciding cell, limited to Read / Settled

- Derive the recommendation after the table is complete. Do not decide the recommendation before writing the table or while writing it
- Immediately after the table, state "Deciding factor: the difference between <options> in the <axis> row (= category)"
- The category of the deciding cell must be Read or Settled. If you want to make an Inferred or Unverified cell the deciding factor, either verify it first and promote its category, or present the issue without a recommendation
- By stating the deciding factor, the reviewer can cheaply confirm the validity of the recommendation by verifying only the deciding cell

## Obligation 3: duty to verify absence claims and quantitative claims

- For an absence claim (= a claim of the type "there is no ~", "only ~", "there is no specific ○○"), name the places where "it should be there if it exists", grep / Read them before writing, and include the searched places in the notation (= `[Read: grep of fill.go / alloc.go / free.go, no match]`). Do not write an absence claim that has not been searched for
- For a quantitative claim (= cost, count, size, or a quantitative evaluation such as "unrealistic" or "light enough"), add a one-line derivation. Do not write a quantitative claim for which no derivation can be written. Check the derivation against the settled design facts for consistency

## Obligation 4: steelman (= refutation pass)

- Before deriving the recommendation, for each option expected to end up non-recommended, search the actual code (or doc / InnoDB source) for "the strongest fact that someone advocating that option would point to"
- Put the facts found into the table as advantages of that option
- If nothing is found, write "steelman: no match in <searched places>" in that option's column
- Mechanical judgment: each column of a non-recommended option has at least one advantage claim in the Read / Settled category, or a steelman search record

## Procedure

1. Settle the options and the evaluation axes
2. Collect the facts for each cell (= prefer Read. The InnoDB axis requires Read)
3. Run the steelman pass (= obligation 4)
4. Complete the table and confirm that every cell and every claim has a category (= obligation 1, obligation 3)
5. Identify the deciding cell and derive the recommendation (= obligation 2). If the deciding factor is not Read / Settled, return to step 2
6. Present it

## Residual risk and purpose

Even with format rules, the risk remains that someone claims to have read the source while reading a biased search scope. Obligation 3 (= listing the searched places makes the search scope itself checkable) and obligation 4 (= forcing a search on the opposite side) mitigate this, but do not reduce it to zero. The purpose of this skill is not to eradicate bias but to make bias visible in the deliverable, so that the reviewer can detect it cheaply by verifying only the deciding cell.
