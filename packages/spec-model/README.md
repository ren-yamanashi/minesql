## Overview

`spec-model` holds the specification of MineSQL (`docs/specification/`) as a model written in [CUE](https://cuelang.org/). The diagrams of the specification are drawn from the model, so whatever the specification of a module says has to be in the model of the module.

- `schema.cue`: the shape every model follows
- `models/`: one directory per module
- `cmd/spec-model`: the checks and the commands of the review below

## Checks

`vp run check` fails when

- a model does not follow `schema.cue`
- a list item, a table row or a diagram line of the specification of a module is cited by no item of the model and is not listed in `excluded`
- an item names (in `links`) an item, or a part of an item, that the model does not have
- an item, followed through the items it details (`refines` in `links`), leads back to itself
- a field put on a sentence of an item (`quantities`, `reasons`, `latches`, `examples`) names (in `part`) a sentence that the item does not have, or a link does so in `from`
- no review is recorded for the current state of a model and its specification

## Review

The check on the lines finds a line that no item cites. It does not find what a citing item leaves out, so an agent other than the one that wrote the model reviews it, and [markgate](https://github.com/go-to-k/markgate) records the state that was reviewed.

1. Write the sheet of the module with `go run ./cmd/spec-model review sheet models/<module>`. It lists each item of the model below the lines of the specification the item cites, then the items that cite no line, and then the lines the model leaves out
   - When several agents share the review, write one sheet per agent by naming its sections after the module (e.g. `review sheet models/<module> 検索 カーソル`). The sheet holds the items whose first cited line is in the sections and the left-out lines of the sections, and ends with the string fields of the items they name outside the sheet. It does not hold the items that cite no line, so review those in the sheet of the whole module
2. Read the sheet from the top, and report each of these with its line number
   - a statement of a cited line that no field of the item holds
   - a statement of the item that the cited lines do not make
   - a statement held as a sentence (e.g. in `notes`) though `schema.cue` has a field for it (e.g. a condition, an exception, a case)
   - something the cited lines refer to that another item holds (e.g. the rule a step of a flow applies), which the item does not name
   - a statement that `schema.cue` has no field for, so that it can only be held as a sentence
   - a line in `excluded` that the reason does not hold for
3. Fix the model for each finding, adding the field to `schema.cue` first when it has none, and review the changed items again
4. When a review ends with no finding, record it with `go run ./cmd/spec-model review set models/<module>` and commit the record in `reviewed/` together with the model
