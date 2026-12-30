# Verification

## Overview

MineSQL keeps its specification in three forms, and each form is made from the form before it.

1. The specification (`spec/docs/`) states the behavior in sentences. The specification follows MySQL, and states each point where MineSQL differs from MySQL
2. The model (`spec/model/`) holds the statements of the specification as data: elements, relations, rules and flows
3. The pictures (`spec/visualize/`) are drawn from the model: the class diagrams of the model, and the pages that show a module at work (e.g. the simulation of the buffer pool)

A step from one form to the next can lose a statement or change what a statement means. Each technique below checks one step. This document says what each technique verifies and what it does not.

| Step                  | What can go wrong                                                          | Technique                                    |
| --------------------- | -------------------------------------------------------------------------- | -------------------------------------------- |
| MySQL → specification | A rule differs from MySQL, and the specification does not say so           | Comparison with a running MySQL server       |
| MySQL → specification | A sentence states something else than the source of MySQL does             | Reviews by an AI agent                       |
| specification         | The rules together allow a state that breaks a property                    | Model checking                               |
| specification → model | A line of the specification is in no item of the model                     | Static check of the model                    |
| specification → model | An item of the model states something else than the line it cites          | Reviews by an AI agent                       |
| model → TLA+          | A definition in TLA+ does something else than the item it names            | Reviews by an AI agent                       |
| model → simulation    | The simulation does something that the model does not state                | Example-based tests and property-based tests |
| model → simulation    | A property states something else than the model, or a rule has no property | Reviews by an AI agent                       |
| model → simulation    | No test fails when the code of the simulation is wrong                     | Breaking the code of the simulations         |
| model → class diagram | An item of the model, or a field of an item, is not drawn                  | Tests over every item of the model           |
| model → pages         | An item of the model is shown on no page                                   | Coverage of the model by the pages           |
| model → pages         | A text on a page calls one thing by two words                              | Check of the texts on the pages              |
| model → pages         | A sentence on a page does not say what its verb acts on                    | Check of the texts on the pages              |

## Static check of the model

- `vp run check` verifies the structure of the model, without judging what a sentence means
  - Every model follows the schema
  - Every list item, table row and diagram line of the specification is cited by an item of the model, or is listed as left out with a reason
  - Every link of an item names an item that the model has
- Example: when a line about the page cleaner is added to the specification and no item of the model cites the line, `vp run check` fails
- The static check does not verify that an item states the same thing as the line it cites

## Reviews by an AI agent

- No tool judges whether two descriptions mean the same thing, so an AI agent reads the two descriptions and reports each difference in meaning. Each review is a skill (`.claude/skills/`), and an AI agent other than the agent that wrote a change follows the skill

| Skill                       | What the reviewing agent compares                                                                                                                    | Example of a finding                                                                                                                                 |
| --------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `verify-spec-against-mysql` | Each changed sentence of the specification with the code of MySQL that does what the sentence states                                                 | The specification puts a block into the LRU list after the page is read from disk, and MySQL puts the block into the LRU list before the read        |
| `verify-model`              | Each changed item of the model with the lines of the specification that the item cites, and each changed item and definition in TLA+ with each other | The specification promotes a block of the Old Sublist only when 1 second has passed since the first access to the block, and an item leaves this out |
| `verify-properties`         | Each changed property of the property-based tests with the rules of the model, and each changed rule with the properties                             | The model gains the rule that every dirty page is in the flush list, and no property checks the rule                                                 |
| `verify-coverage`           | Each changed row of the table of the pages that show the items of the model with the pages that the row names                                        | A row says that the simulation shows the rule that a block with a Pin is not evicted, and no step of the simulation names the rule                   |
| `verify-page-texts`         | Each changed text of the pages with the other texts and with the glossary                                                                            | The pages call a rule of the model both 規則 and 決まり                                                                                              |

- No tool runs a review, so the agent that wrote a change can merge the change without asking for the review. [markgate](https://github.com/go-to-k/markgate) records a hash of the files of a review when the review ends, and `vp run check:review` fails when the hash of the current files has no record
- A review costs the time of an AI agent, so the record is asked for as rarely as the guarantee allows
  - `vp run check:review` is the last step of CI, so a missing record blocks only the merge. `vp run check`, the tests and the lint do not need the record
  - The reviewing agent reviews once for a pull request, when the change is finished, and not for each commit
  - The reviewing agent reads only what changed since the last record. The commit that made the record gives the changed lines
  - Each review has its own files, so a change of other files asks for no review. A change of a page asks for a review only when it changes a text (`verify-page-texts`) or the simulation of the page or its property-based tests (`verify-properties`), a change of the table of a module (`spec/visualize/coverage/`) asks for `verify-coverage`, a change of the specification of a module asks for `verify-spec-against-mysql` and `verify-model`, a change of the TLA+ descriptions of a module (`spec/model/tla/`) asks for `verify-model`, and a change of the model of a module asks for `verify-model`, `verify-properties`, `verify-coverage` and, when it changes a text, `verify-page-texts`
- The record verifies that a review was done on exactly the current files. The record does not verify that the reviewing agent found every difference
- The first records of `verify-spec-against-mysql` and `verify-properties` were made without a review, as the point that the later records start from. The two reviews cover what changes after the first record of a module, and the sentences of the specification and the properties written before it are not reviewed by the two skills

## Example-based tests

- An example-based test verifies that the code returns the expected result for the input that the test states
- Example: in the simulation of the buffer pool, a shutdown with 8 blocks in the LRU list writes the page IDs of the first 2 blocks of the LRU list to the dump file
- An example-based test does not verify an input that no test states, and does not verify that the expected result is the right one

## Property-based tests

- A property-based test gives the simulation random sequences of operations, and verifies that a property holds after every operation. The properties are of three kinds
  - An invariant of the state. Example: every block of the buffer pool is in exactly one of the free list and the LRU list
  - Agreement with a simpler implementation. Example: after any sequence of inserts, updates and deletes, the B+Tree holds the same records as an ordered map that received the same sequence
  - Agreement with the model. Example: the steps that an operation takes follow the edges of the flow in the model, and every rule that a step names is a rule of the model
- For the B+Tree, the same properties are also verified on every tree that a small number of keys can reach with at most one delete-marked record (e.g. 6 keys), which leaves no such tree untested
- A new test of a rule that decides a value or one of several cases calculates the expected result from the rule, without the functions of the simulation. An error in a function that both the simulation and the test use would change the expected result as well. Example: `by-rules.ts` of the tablespace calculates the page that a request gets
- When a random sequence breaks a property, the change that fixes the error keeps the sequence that fast-check shrank as an example-based test. A later run draws other sequences, and may not reach the error again
- `verify-properties` is not asked for a module that has no simulation yet, since the module has no property to review. The change that adds the simulation adds the list of the files of the review (`spec/visualize/property-files/`)
- A property-based test does not verify
  - a behavior that no property states
  - that a property is right, or that the properties are enough
  - that the value a step computes (e.g. the position of the midpoint of the LRU list) is the value the rule states, when no test calculates the value from the rule
  - the orders in which threads interleave, other than the points where the simulation lets one operation interrupt another

## Breaking the code of the simulations

- `spec/visualize/scripts/break-simulation.ts` changes the code of a simulation in one place (e.g. makes a condition always true, turns `<` into `<=`, or leaves out a statement), runs the tests of the page, and goes on to the next place. A break after which every test still passes shows a behavior that no test checks
- Example: the condition by which the page cleaner skips a block with a Pin is made always false. When every test still passes, no test checks that the page cleaner skips such a block
- The reviewing agent of `verify-properties` runs the script once for a pull request, on the lines that changed since the last record. Each break that no test finds gets a test, or a reason in the report of the review why it needs none
- CI does not run the script, and a break that no test finds does not fail a check, since some breaks change nothing that a rule states
- The script does not break a text that only the reader sees, the part of the picture that a step points at, or a condition that calls nothing and only throws an error
- The property-based tests draw other sequences in each run, so a break that only a rare sequence finds can be in the list of one run and not in that of the next
- The script does not find
  - a rule that the simulation leaves out, since there is no code to break. The tests that calculate the expected result from the rule find it
  - a line that was only removed
  - a line written before the script joined the review and not changed since, unless the script is run from an earlier commit
  - for the B+Tree, whether the tests on every small tree would find the break, since they take minutes for each break and the script leaves them out

## Comparison with a running MySQL server

- The model marks what differs from MySQL. An item carries the mark `differsFromMySQL` for the whole item, or for the parts of the item that the mark names (e.g. the row about the right sibling node, in the rule that lists the operations that increment the modify clock of a page). An item without the mark, and a part that the mark does not name, is taken to match MySQL
- An item with the mark says what MySQL does instead (`inMySQL`) when a page shows the difference, so that the page takes the sentence from the model. The sentence comes from the specification, and `vp run check` fails when an item says it without the mark
- A comparison gives operations to a MySQL server, reads the state that MySQL exposes, and compares the state with what an item states. The comparison names the item by its ID, or a part of the item by the ID and the part. The comparisons of a module are scripts in `spec/model/mysql-compare/`
- Example: after a comparison reads the pages of one read-ahead area in ascending order, the increase of the status variable `Innodb_buffer_pool_read_ahead` equals the number of pages that the read-ahead rule states
- An item without a comparison has a row with a reason in a table beside the scripts (`uncompared.json`). A reason tells an item that was compared by reading the source of MySQL (`Read in the source of MySQL: `, followed by the place in the source) from an item that is not compared yet (`Not compared yet: `)
- For a module that has comparisons, `vp run check` fails when an item that is not marked as a whole is named by no comparison and has no reason, and when a comparison or a reason names an item or a part that the model does not have. Only the buffer pool has comparisons, and the check passes over the other modules
- The comparisons need a MySQL server, so a developer runs them (`vp run compare:mysql <module>` in `spec/model`), and CI does not. The command starts a MySQL server in a new container, runs every comparison of the module, and removes the container
- When every comparison matches, the command records a hash of each item that a comparison names (`compared.json`), and markgate records a hash of the scripts. `vp run check:review` fails when one of the hashes differs from the current one, so a change of an item that no comparison names, and a change of only the lines that an item cites, ask for no run
- Two comparisons read a state that lasts for a moment (the pages that the page cleaner is asked to write, and the I/O state of a block). When one of the two does not match, the command runs it once more, takes the second result, and keeps the first observation in `compared.json`
- The comparison does not verify
  - everything that a named item states. An item counts as compared when a comparison names the item or one part of it, and no check finds the sentences that the comparison leaves out
  - an item that has a reason instead of a comparison
  - what MySQL does not expose (e.g. the order of two steps inside one operation), which is compared by reading the source of MySQL
  - an item or a part that carries the mark, since no server behaves as it states
  - what matches MySQL inside a marked part, since the mark names a field or a row and nothing smaller (e.g. that several rw-locks guard the page table, in the rule that fixes their number at 16)
  - what an item without the mark states that holds in MySQL only while a marked difference is not used (e.g. that a block is held until the server stops, which holds in MySQL unless the buffer pool is resized)

## Tests over every item of the model

- The tests verify that the class diagrams draw the whole model. The tests name no item and, with the one exception below, no field, so a test fails when the model or the schema gains something that the diagrams do not draw
  - Every element, every kind of an element and every relation is drawn in the diagram of some level
  - The details of an item contain every value of the fields of the item, at any depth
  - Every item that names another item, or that another item names (e.g. a rule, a flow), opens from a box, from a line, or from the details that open from one of the two
- Example: a field is added to the schema for the rules, and the details of a rule do not show the field. The test fails without a change of the test
- The tests do not look in the diagrams for two kinds of items, and the second kind is the one place where a test names a field
  - An item that names no item and that no item names (e.g. a reference, a line left out of the model). It opens only from the list of the items beside the diagram
  - An element outside the module that no relation names (e.g. the locks in the model of the B+Tree, which a responsibility names). It opens from the details of an item that names it
- The tests do not verify
  - that a person can read the diagram
  - that a value is shown at the place of its field, since a test finds a text anywhere in the details

## Coverage of the model by the pages

- A table for each module (`spec/visualize/coverage/`) has one row for each item of the model, except the references and the lines left out: the pages that show the item, or the reason no page shows it
- A row names only the pages that choose the items they show (e.g. the overview, the simulation, the questions), of the module or of another (e.g. the simulation of the checkpoint of the redo log shows rules of the buffer pool). A page that lists every item of a collection (e.g. the model) is named in no row, so an item that only such a page shows has a row with a reason
- A reason states a fact that the review can check against the pages or the model, and tells an item that a page says it leaves out (`Left out: `) from an item that no page shows yet (`Not shown yet: `)
- A module needs its table from its first page that a row can name. A module without such a page has no table, and `verify-coverage` is not asked for it, since each row would give the same reason and the review would have nothing to check
- `vp run check` fails when an item has no row, when a row is of an item that the model does not have, and when a row names a page that a row cannot name
- The author of a change to the model fills the rows of the changed items. A script lists the pages whose code writes the ID of an item (e.g. the rules that a step of the simulation names), as a hint for the rows
- An AI agent other than the author reviews the changed rows as the skill `verify-coverage` describes. markgate records a hash of the model and the table when the review ends, so a change of the model or of the table is blocked until an AI agent reads the changed rows again
- Example: the model gains a rule about the doublewrite buffer, and `vp run check` fails until the table says where the rule is shown or why no page shows the rule
- The table does not verify
  - that a page shows the item correctly. The agent that reviews the row judges that
  - that a page still shows an item after the page changes, since a change of a page asks for no review. The next review of the row finds it

## Check of the texts on the pages

- The check covers the Japanese texts that a page shows: the sentences of the items of the model, and the texts written in the code of the pages. A script writes the texts to one list for each module and one for the files that every module uses (`spec/visualize/texts/`), and `vp run check` fails when a list differs from the texts
- The glossary (`spec/docs/glossary.md`) gives the word to use for a thing and the words not to use for it, and names the modules whose texts the words apply to. `vp run check` fails when a text of one of these modules has a word not to use
  - Example: the glossary tells to write LSN in the texts of every module, and a text of the buffer pool writes ログシーケンス番号
  - The tool does not look for the word in the texts of the other modules. Example: the glossary tells not to write レベル for the severity of an error in the texts of the protocol, and a text of the B+Tree writes レベル for a level of the tree
  - A text in the code that every module uses (e.g. the header) has no module, and only the words that apply to every module are looked for in it
  - The tool does not look for a word not to use inside the word to use (e.g. ログレコード inside redo ログレコード)
  - The glossary marks a word not to use that the texts of the same modules also need as an ordinary word, and the tool does not look for a marked word. Example: the glossary tells not to write 固定 for a Pin, and a text of the buffer pool says that the number of the rw-locks is fixed at 16 (16 で固定)
- No tool judges whether two words name the same thing, or whether a sentence says enough, so an AI agent other than the author of a change reviews the changed texts as the skill `verify-page-texts` describes. The reviewing agent reports
  - a word that names the same thing as another word of the texts or of the glossary. Example: the pages call a rule of the model both 規則 and 決まり
  - a use of a marked word for the thing that the glossary tells not to use the word for
  - a sentence that does not say what its verb acts on, or what acts. Example: a sentence says that the root page number does not change and ends with ディクショナリの定義が持つ, and a reader asks what the definition holds
- Two scripts give the reviewing agent the places to read first, and the reviewing agent judges each place
  - One script lists the words that the changed texts use and no earlier text uses, beside the words that the texts already use
    - The script splits a text into words with kagome, a morphological analyzer, and the UniDic dictionary, since a split by the kind of the characters misses a word written in kanji and hiragana (e.g. 決まり)
  - The other script lists the clauses that end with a verb that takes an object and that have no object. Such a clause can be right (e.g. a cell of a table that says 書く, whose object is the heading of the column)
    - UniDic does not say whether a verb takes an object, so the script takes a verb as one that does when を comes right before the verb in some text of the list. The script misses a verb that no text uses so
- When two words name the same thing, the author of the change keeps one word and adds the other word to the glossary as a word not to use. From then on `vp run check` finds the word, and no review is needed to find it again
- markgate records a hash of each list when the review ends. A change of the code of a page that changes no text asks for no review, a change of a text asks for this review, and the reviewing agent reads only the texts that changed since the last record of their list, and compares them with the texts of every list
- Each list has its own record, so two pull requests that change the texts of different modules do not conflict, and the one merged later asks for no second review. Neither review compares the texts of the two pull requests with each other
  - A script lists the words that the pull request and `main` each began to use since the pull request left `main`. When both have such words, an AI agent other than the author compares them before the pull request takes in `main` or is merged. Example: one pull request writes 目印 for a mark on a block, and the other writes マーカー for it
- The check does not verify
  - that the reviewing agent found every pair of words and every such sentence
  - that the words of two pull requests were compared, since CI does not run the script
  - that two pull requests do not call one thing by two words that the texts already used before both, since neither word is new
  - that a reader finds a sentence easy to read, which a person judges

## Model checking

- Model checking verifies the specification itself: a model checker (TLC, for descriptions written in TLA+) explores every order in which the operations of several threads interleave, and verifies that the rules together keep a property in every order
- A rule is written in TLA+ when the result of the rule depends on the order in which the operations of several threads interleave. The other rules are written in sentences only
- The sentences of the specification stay the only authoritative form. The TLA+ description is a means of checking the sentences, as a property-based test is. When the model checker finds a state that breaks a property, the author of the specification corrects the sentences, and the TLA+ description follows the sentences
- The descriptions are in `spec/model/tla/`, one directory per module. A comment on a definition names the items of the model that the definition describes, by their IDs, and `vp run check` fails when the model does not have a named item or part
- When the sentence of an item changes and its ID stays, `vp run check` and TLC still succeed with the old definition. An AI agent other than the author reads the definitions that name a changed item, as the skill `verify-model` describes, and the record of that review covers the descriptions of the module. Example: the rule about the modify clock gains the row that making a page increments its modify clock, and the definition of a split leaves the modify clock of the new page as it is
- `vp run check:tla` runs TLC in a container on every configuration (`.cfg`) of the descriptions, and CI runs it for each push. A configuration either expects that no property breaks, or leaves out one rule and expects that a property breaks, which shows that the property needs the rule
- Example: when a merge moves records to the right sibling node, MineSQL increments the modify clock of the page of the right sibling node. The property is that a backward scan that stored its position before the merge skips none of the moved records. The property breaks without the increment, and it also breaks when the scan does not verify, after it takes the latches of the left leaf node and of its own leaf node, that the two are still siblings
- The model checker explores a small bound (e.g. 4 pages, 6 keys, 4 changes of the tree, 2 threads), so model checking does not verify the property for a larger tree. A proof (e.g. with TLAPS) would verify the property for any size, and whether to write proofs is not decided
- Model checking does not verify
  - that a definition in TLA+ means what the named items state. The agent that reviews the model judges that
  - that the code behaves as the TLA+ description does

## What a person verifies

- A person looks at the pages and judges whether a picture tells the state correctly and clearly. No test and no review by an AI agent verifies this
