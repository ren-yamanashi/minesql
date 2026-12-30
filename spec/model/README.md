## Overview

`spec-model` holds the specification of MineSQL (`spec/docs/`) as a model written in [CUE](https://cuelang.org/). The diagrams of the specification are drawn from the model, so whatever the specification of a module says has to be in the model of the module.

- `schema.cue`: the shape every model follows
- `models/`: one directory per module
- `cmd/spec-model`: the checks and the commands of the review below
- `cmd/page-texts`: the check of the texts of the pages against the glossary, and the words and the clauses that the review of the texts reads first
- `cmd/compare-mysql`: the command that runs the comparisons in `mysql-compare/`
- `cmd/check-tla`: the command that runs the model checker on `tla/`
- `mysql-compare/`: the comparisons of the items with a running MySQL server, one directory per module
- `tla/`: the descriptions in TLA+ of the rules whose result depends on the order of the threads, one directory per module

## Checks

`vp run check` fails when

- a model does not follow `schema.cue`
- a file of CUE is not in the format that `cue fmt` writes
- a list item, a table row or a diagram line of the specification of a module is cited by no item of the model and is not listed in `excluded`
- an item cites a line of the specification that is not a list item, a table row or a diagram line, or names (in `section`) a heading other than the one that the line is under
- an entry of `excluded` lists a line that is not a list item, a table row or a diagram line, lists a whole line that an item cites, or lists a part (`part`) of a line that no item cites
- an item names (in `links`) an item, or a part of an item, that the model does not have
- an item, followed through the items it details (`refines` in `links`), leads back to itself
- a field put on a sentence of an item (`quantities`, `reasons`, `latches`, `examples`, `inMySQL`) names (in `part`) a sentence that the item does not have, or a link does so in `from`, or the mark of what differs from MySQL (`differsFromMySQL`) names a part that the item does not have
- an item says what MySQL does (`inMySQL`) without the mark `differsFromMySQL` on the item, or on the part that it says it about
- for a module that has a directory in `mysql-compare/`, an item that is not marked as a whole with `differsFromMySQL` is named by no comparison and has no reason in `uncompared.json`, or a comparison or a reason names what the model does not have
- for such a module, an item that has a reason in `uncompared.json` is named by a comparison or is marked as a whole with `differsFromMySQL`, or a reason does not start with `Read in the source of MySQL: ` or `Not compared yet: `, or says nothing after it
- a description in `tla/` names an item, or a part of an item, that the model does not have
- a text of the pages (`spec/visualize/texts/`) has a word that the glossary (`spec/docs/glossary.md`) tells not to use

## Comparison with MySQL

`vp run compare:mysql <module>` (e.g. `011_storage/003_buffer`) runs the comparisons of a module with a MySQL server in a new container, and needs Docker. When all of them match, it writes `compared.json` and the record of markgate, which are committed with the change. With names after the module (e.g. `lru dump`), it runs only those comparisons and records nothing.

- A comparison is a function in a `check_*.go` of the module. It passes the IDs of the items to `Add`, each as a string literal in double quotes, because `vp run check` finds the IDs by reading the scripts. A part follows the ID after `#` (e.g. `"rules.lru-scan-action#rows.クリーンなブロック"`)
- `vp run check:review` fails when an item that a comparison names, or a script, changed after the last run

## Model checking

`vp run check:tla` runs the model checker TLC on every `.cfg` in `tla/`, and needs Docker. The first run downloads TLC into `tla/data/`, which is not committed.

- A `.cfg` is for the `.tla` whose name comes before the first `-` (e.g. `BackwardScan-without-count.cfg` for `BackwardScan.tla`)
- When the first line of a `.cfg` is `\* Expect: <a message of TLC>`, the run fails unless TLC prints the message. Otherwise it fails when TLC finds an error

## Reviews

The checks find a line of the specification that no item cites. They do not find what only a reading finds (e.g. what a citing item leaves out), so an AI agent other than the one that wrote a change reviews the change as a skill describes, and [markgate](https://github.com/go-to-k/markgate) records the state of the files that was reviewed. [docs/verification.md](../../docs/verification.md) says what each review verifies.

`vp run check:review` fails when, for a module, the files of a review changed after the last record of the review. CI runs it as its last step, so it blocks a merge and not the work before the merge.

| Review                                                        | Skill                       | Files of the review                                                                                     |
| ------------------------------------------------------------- | --------------------------- | ------------------------------------------------------------------------------------------------------- |
| The model against the specification and the TLA+ descriptions | `verify-model`              | the specification, the model and the TLA+ descriptions (`tla/`) of the module                           |
| The specification against the source of MySQL                 | `verify-spec-against-mysql` | the specification of the module                                                                         |
| The properties of the tests against the model                 | `verify-properties`         | the model of the module and the files in its list in `spec/visualize/property-files/`                   |
| The table of the pages that show the items against the pages  | `verify-coverage`           | the model of the module and its table in `spec/visualize/coverage/`                                     |
| The texts of the pages against one another and the glossary   | `verify-page-texts`         | the list of the texts of the module, or of the files that every module uses, in `spec/visualize/texts/` |

A module without a table in `spec/visualize/coverage/` is not asked for the record of `verify-coverage`. A module has its table from its first page that a row of the table can name.

A module without a simulation is not asked for the record of `verify-properties`. A module has a simulation when a page of the module in `spec/visualize/src/pages/` has a directory `simulate`.

`spec-model` works out the files of a review from the path of the module, so a new module needs no setting. The files of `verify-properties` are the exception: `spec/visualize/property-files/<module>.json` lists them, since what a simulation loads does not follow from the path.

- The list names the simulations of the module, every file outside the directory `simulate` that they load, and the tests that hold the properties, so a change that adds such a file adds it to the list
- Two files are only in the list of the B+Tree: `operate/simulate/trace.ts`, which every simulation loads for the names of the steps of a flow, and `operate/testing/model-checks.ts`, which the tests of the other modules use. In every list, each change of them would ask for the review of every module

The sheet that `verify-model` reads comes from `go run ./cmd/spec-model review sheet models/<module>`. It lists each item of the model below the lines of the specification the item cites, then the items that cite no line, and then the lines the model leaves out.

- When several agents share the review, write one sheet per agent by naming its sections after the module (e.g. `review sheet models/<module> 検索 カーソル`). The sheet holds the items whose first cited line is in the sections and the left-out lines of the sections, and ends with the string fields of the items they name outside the sheet. It does not hold the items that cite no line, so review those in the sheet of the whole module
