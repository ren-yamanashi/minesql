## Overview

`spec-visualize` is a web app that draws the diagrams of the specification of MineSQL from the models of `spec/model`. A diagram is made from the model alone, so a change of the model changes the diagram without a change of the code.

It reads the model of one module, which the header chooses. The address names the module by the directory of its model (e.g. `?module=011_storage/003_buffer`), and without one the module is the B+Tree. Each page answers one question about the module, which its link in the navigation shows on hover. The page `model` is the exception: it draws the models of all the modules as one picture, whatever the header chooses.

| Page                      | Module         | What it draws                                                                                                                                        |
| ------------------------- | -------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `overview`                | B+Tree         | the named parts of a tree, then of one of its nodes, then the bytes of a part                                                                        |
| `operate`                 | B+Tree         | a tree the reader operates, and the steps each operation takes through it                                                                            |
| `rules`                   | B+Tree         | the rules of an element, each drawn by its shape                                                                                                     |
| `questions`               | B+Tree         | what a reader wants to know, each answered with a picture, and a search of the rules                                                                 |
| `layouts`                 | B+Tree         | the bytes of a page, opened field by field, with the lowest band as a table                                                                          |
| `terms`                   | B+Tree         | the terms and the items that use them                                                                                                                |
| `tablespace-overview`     | tablespace     | the files on disk and what each stores, then the inside of a file, an extent, a segment and a page, and how a file is made and found                 |
| `tablespace-operate`      | tablespace     | a small file from which the reader has two segments take pages and give them back, and the lists that its extents move between                       |
| `tablespace-layouts`      | tablespace     | the bytes of the pages that manage the free space, from a page down to the bits of a field                                                           |
| `tablespace-questions`    | tablespace     | what a reader wants to know about the size of a file, a full disk and a page written halfway, each answered with a picture                           |
| `buffer-overview`         | buffer pool    | the pool between its user and the files on disk, then its lists, then a block, and the parts of the doublewrite files                                |
| `buffer-operate`          | buffer pool    | a small pool the reader operates, and the steps each operation takes through it                                                                      |
| `buffer-questions`        | buffer pool    | what a reader wants to know about the rules the two pages above do not show, each answered with a picture                                            |
| `redo-overview`           | redo log       | the way of a change from memory to the files on disk, then a mini-transaction, the log buffer, a file and the threads                                |
| `redo-commit-operate`     | redo log       | the redo log of three transactions that the reader operates, from a change to the return of the commit, and what a crash leaves                      |
| `redo-checkpoint-operate` | redo log       | the free space of the redo log files that the reader uses up and frees, by the rounds of the page cleaner and the checkpointer                       |
| `redo-layouts`            | redo log       | the bytes of a redo log file, from its blocks down to the body of a record, with the rules that each band needs                                      |
| `redo-questions`          | redo log       | what a reader wants to know about when a page can be written, what of a commit is in the redo log, and how the redo log is written                   |
| `undo-overview`           | undo log       | where the value before a change goes, then a rollback segment, an undo log, its records, a rollback and the end                                      |
| `undo-operate`            | undo log       | the rows and the undo logs of two transactions that the reader operates, from a change to a rollback or a commit                                     |
| `undo-questions`          | undo log       | what a reader wants to know about the undo log that the next transaction uses and the rollback of a secondary index                                  |
| `mvcc-overview`           | MVCC           | what reads and removes the versions of a row, then a Read View, a read, the purge, its cleaning and the truncation                                   |
| `mvcc-operate`            | MVCC           | the versions of the rows, the Read Views and the History Lists, over the reads, changes and purges of the reader                                     |
| `mvcc-questions`          | MVCC           | what a reader wants to know about the start with a Read View and about the read and the purge of a secondary index                                   |
| `lock-overview`           | Lock           | where a request for a row lock goes, then the kinds, the statements, the lock table, the wait queue and the waits                                    |
| `lock-operate`            | Lock           | the row locks on the records, the wait queue and the graph of the waits, over the statements of four transactions of the reader                      |
| `lock-questions`          | Lock           | what a reader wants to know about who waits, which locks a statement takes, and why MineSQL has no lock on a table                                   |
| `transaction-overview`    | transaction    | a transaction from its start to its end, then the start, the counter, the list, the savepoint, the commit and the rollback                           |
| `transaction-operate`     | transaction    | the IDs, the numbers, the list and the Read Views, over the statements and the steps of the commits of three transactions                            |
| `transaction-questions`   | transaction    | what a reader wants to know about when a transaction starts and gets its ID, a lost connection and a startup                                         |
| `ddl-overview`            | DDL            | what an ALTER TABLE writes and where, then the three ways, the DDL log, the stages of INPLACE and the build of an index                              |
| `ddl-log-operate`         | DDL            | the files, the B+Trees and the records of the DDL log, over the steps of CREATE TABLE, DROP TABLE and RENAME TABLE, their ends and crashes           |
| `ddl-inplace-operate`     | DDL            | the rows, the row log and the entries of an index that is being made, while two transactions of the reader change the rows                           |
| `ddl-questions`           | DDL            | what a reader wants to know about the way that an ALTER TABLE takes, the DML and the reads around INPLACE, and the bulk load                         |
| `recovery-overview`       | crash recovery | the steps of a startup between what they read and what they repair on the disk, then the inside of each step and of a shutdown                       |
| `recovery-operate`        | crash recovery | a small server that the reader operates and stops, and the steps by which a startup recovers its pages and transactions                              |
| `recovery-questions`      | crash recovery | what a reader wants to know about the settings of a startup, how the redo log is read, the files of the tablespaces and AUTO_INCREMENT after a crash |
| `model`                   | every one      | the modules, then the elements of each as class diagrams, one inside another                                                                         |

## Run

```sh
vp run export-model  # write the models as JSON to src/.generated/
vp dev               # http://localhost:5310
```

`vp run check` and `vp run test` export the models first.

## List of the texts

`texts.json` lists the Japanese texts that a page shows, and `vp run check` fails when it differs from the models and the code. After a change of a text, `vp run write-texts` writes it again. [docs/verification.md](../../docs/verification.md) says what the list is for.

## Arrange the class diagrams

Under `vp dev`, the button 配置を直す of the page `model` lets the reader drag the boxes and the lines, and each change is written to `src/pages/model/classes/arrangement.json`, which is the arrangement that everyone sees. The file names a diagram by the element whose inside it shows, with the module before it (e.g. `011_storage/004_btree:btree.node`), and the diagram of the modules is `whole`. A diagram that is not in the file is placed automatically. After a change of the model, a test fails if the file lacks a box or a line of a diagram in it, or has one too many: arrange that diagram again.

## Add a page

A directory `src/pages/<name>/` with `meta.ts` (the title, the question, the order in the navigation and the module) and `page.tsx` (the component as the default export) becomes a page at `#/<name>`. Without an order, the page is left out of the navigation and reached by links only. Without a module, it is a page of every module.

- A page reads the model through `src/model/` and does not branch on the id of an item
- `src/map/` moves and zooms a picture for the pages whose picture is larger than the window
- `operate` is an exception: the model holds its rules as sentences, so `src/pages/operate/simulate/` (the tree) and `src/pages/operate/node/` (inside one node) carry them out by hand, and tests check that the steps follow the flows of the model
- `tablespace-operate` is the same exception for the tablespace: `src/pages/tablespace-operate/simulate/` carries out the rules by which a segment takes and frees pages and an operation reserves extents, on extents of a few pages, and `scale.ts` lists what it makes smaller or leaves out
- `buffer-operate` is the same exception for the buffer pool: `src/pages/buffer-operate/simulate/` carries out the rules on a small pool, with the numbers of the rules made smaller in `scale.ts`, and shares the player and the list of steps of `operate`
- `redo-commit-operate` is the same exception for the redo log: `src/pages/redo-commit-operate/simulate/` carries out the rules from a change to the return of the commit, and `scale.ts` lists what it leaves out
- `redo-checkpoint-operate` is the same exception for the free space of the redo log: `src/pages/redo-checkpoint-operate/simulate/` carries out the rounds of the checkpointer and of the page cleaner, `bounds.ts` calculates the bounds from the capacity, and `scale.ts` lists what it leaves out. It takes rules from the models of the redo log and of the buffer pool
- `overview` and `layouts` are exceptions as well: they name the few fields and layouts of a page that they draw in a way of their own
- `redo-overview` is an exception too: `src/pages/redo-overview/figures/` holds each picture as data, and one component draws them all
- `tablespace-overview` is the same exception for the tablespace: it has pictures of its own in `src/pages/tablespace-overview/figures/`, and takes the component and the checks of the pictures from `redo-overview`
- `tablespace-layouts` chooses in `levels.ts` which layouts of the tablespace it draws and what each field opens, and takes the component from `layouts`
- `redo-layouts` does the same for the redo log in `levels.ts` and `bands.ts`, and chooses in `rule-groups.ts` the rules below the bands
- `recovery-overview` is the same exception for the crash recovery: it has pictures of its own in `src/pages/recovery-overview/figures/`, and takes the component and the checks of the pictures from `redo-overview`
- `undo-overview` is the same exception for the undo log, with its pictures in `src/pages/undo-overview/figures/`
- `undo-operate` is the same exception as `redo-commit-operate` for the undo log: `src/pages/undo-operate/simulate/` carries out the changes, the rollbacks and the commit, and `scale.ts` lists what it leaves out. It takes rules from the models of the transaction and the B+Tree as well
- `mvcc-overview` is the same exception for MVCC, with its pictures in `src/pages/mvcc-overview/figures/`
- `mvcc-operate` is the same exception as `redo-commit-operate` for MVCC: `src/pages/mvcc-operate/simulate/` carries out the reads, the changes and the purge, `scale.ts` lists what it leaves out, and `testing/by-rules.ts` writes out from the rules what the tests expect. It takes rules from the models of the transaction and the undo log as well
- `lock-overview` is the same exception for the lock, with its pictures in `src/pages/lock-overview/figures/`
- `lock-operate` is the same exception as `redo-commit-operate` for the lock: `src/pages/lock-operate/simulate/` carries out the requests, the waits, the grants and the rounds of the background thread, `scale.ts` lists what it leaves out, and `testing/by-rules.ts` writes out from the rules what the tests expect
- `transaction-overview` is the same exception for the transaction, with its pictures in `src/pages/transaction-overview/figures/`
- `transaction-operate` is the same exception as `redo-commit-operate` for the transaction: `src/pages/transaction-operate/simulate/` carries out the statements and each step of the commits and the rollbacks, `scale.ts` lists what it leaves out, and `testing/by-rules.ts` writes out from the rules what the tests expect
- `ddl-overview` is the same exception for the DDL, with its pictures in `src/pages/ddl-overview/figures/`
- `ddl-log-operate` is the same exception as `redo-commit-operate` for the DDL log: `src/pages/ddl-log-operate/simulate/` carries out the steps of a DDL, the replay and the startup, `scale.ts` lists what it leaves out, and `testing/by-rules.ts` writes out from the rules what the tests expect. It takes rules from the model of the crash recovery as well
- `ddl-inplace-operate` is the same exception as `redo-commit-operate` for INPLACE: `src/pages/ddl-inplace-operate/simulate/` carries out the stages of the DDL and the changes of the rows in the meantime, `scale.ts` lists what it leaves out, and `testing/by-rules.ts` writes out from the rules what the tests expect. It takes the explanations of the rules from `ddl-log-operate`
- `recovery-operate` is the same exception as `redo-commit-operate` for the crash recovery: `src/pages/recovery-operate/simulate/` carries out the changes, the ways to stop the server and the startup, which takes nothing but what is on the disk, and `scale.ts` lists what it leaves out. It takes rules from the models of the redo log, the undo log and the buffer pool as well
- What the model does not hold and a page needs to draw goes in a data file of the page, apart from the code, with a test that it covers every item of the model

## Links

An item of the model is linked by the hash of the URL, and the functions of `src/item/` build the URL from the id of the item, so that every page links an item the same way.
