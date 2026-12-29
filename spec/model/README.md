## Overview

`spec-model` holds the specification of MineSQL (`spec/docs/`) as a model written in [CUE](https://cuelang.org/). The diagrams of the specification are drawn from the model, so whatever the specification of a module says has to be in the model of the module.

- `schema.cue`: the shape every model follows
- `models/`: one directory per module
- `cmd/spec-model`: the checks and the commands of the review below

## Checks

`vp run check` fails when

- a model does not follow `schema.cue`
- a list item, a table row or a diagram line of the specification of a module is cited by no item of the model and is not listed in `excluded`
- an item names (in `links`) an item, or a part of an item, that the model does not have
- an item, followed through the items it details (`refines` in `links`), leads back to itself
- a field put on a sentence of an item (`quantities`, `reasons`, `latches`, `examples`) names (in `part`) a sentence that the item does not have, or a link does so in `from`, or the mark of what differs from MySQL (`differsFromMySQL`) names a part that the item does not have

## Reviews

The checks find a line of the specification that no item cites. They do not find what only a reading finds (e.g. what a citing item leaves out), so an AI agent other than the one that wrote a change reviews the change as a skill describes, and [markgate](https://github.com/go-to-k/markgate) records the state of the files that was reviewed. [docs/verification.md](../../docs/verification.md) says what each review verifies.

`vp run check:review` fails when, for a module, the files of a review changed after the last record of the review. CI runs it as its last step, so it blocks a merge and not the work before the merge.

| Review                                                       | Skill                       | Files of the review                                                                   |
| ------------------------------------------------------------ | --------------------------- | ------------------------------------------------------------------------------------- |
| The model against the specification                          | `verify-model`              | the specification and the model of the module                                         |
| The specification against the source of MySQL                | `verify-spec-against-mysql` | the specification of the module (`.markgate.yml`)                                     |
| The properties of the tests against the model                | `verify-properties`         | the model of the module and the tests of its properties (`.markgate.yml`)             |
| The table of the pages that show the items against the pages | `verify-coverage`           | the model of the module and its table in `spec/visualize/coverage/` (`.markgate.yml`) |

A module without a table in `spec/visualize/coverage/` is not asked for the record of `verify-coverage`. A module has its table from its first page that a row of the table can name.

The sheet that `verify-model` reads comes from `go run ./cmd/spec-model review sheet models/<module>`. It lists each item of the model below the lines of the specification the item cites, then the items that cite no line, and then the lines the model leaves out.

- When several agents share the review, write one sheet per agent by naming its sections after the module (e.g. `review sheet models/<module> 検索 カーソル`). The sheet holds the items whose first cited line is in the sections and the left-out lines of the sections, and ends with the string fields of the items they name outside the sheet. It does not hold the items that cite no line, so review those in the sheet of the whole module
