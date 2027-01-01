## Overview

`spec-visualize` is a web app that draws the diagrams of the specification of MineSQL from the models of `spec/model`. A diagram is made from the model alone, so a change of the model changes the diagram without a change of the code.

It reads the model of one module, which the header chooses. The address names the module by the directory of its model (e.g. `?module=011_storage/003_buffer`), and without one the module is the B+Tree. Each page answers one question about the module, which its link in the navigation shows on hover. The page `model` is the exception: it draws the models of all the modules as one picture, whatever the header chooses.

The pages are the directories of `src/pages/`. The `meta.ts` of a page has its title, its module and the question that it answers.

## Run

```sh
vp run export-model  # write the models as JSON to src/.generated/
vp dev               # http://localhost:5310
```

`vp run check` and `vp run test` export the models first.

## Lists of the texts

`texts/` lists the Japanese texts that a page shows, in one file for each module and in `shared.json` for the files that every module uses. `vp run check` fails when a list differs from the models and the code. After a change of a text, `vp run write-texts` writes the lists again. [docs/verification.md](../../docs/verification.md) says what the lists are for.

## Arrange the class diagrams

Under `vp dev`, the button 配置を直す of the page `model` lets the reader drag the boxes and the lines, and each change is written to `src/pages/model/classes/arrangement.json`, which is the arrangement that everyone sees. The file names a diagram by the element whose inside it shows, with the module before it (e.g. `011_storage/004_btree:btree.node`), and the diagram of the modules is `whole`. A diagram that is not in the file is placed automatically. After a change of the model, a test fails if the file lacks a box or a line of a diagram in it, or has one too many: arrange that diagram again.

## Add a page

A directory `src/pages/<name>/` with `meta.ts` (the title, the question, the order in the navigation and the module) and `page.tsx` (the component as the default export) becomes a page at `#/<name>`. Without an order, the page is left out of the navigation and reached by links only. Without a module, it is a page of every module. The pages of a module with the same `group` in `meta.ts` are one item of the navigation, named by the group, and tabs above the page switch between them by their titles.

- A page reads the model through `src/model/` and does not branch on the id of an item
- `src/map/` moves and zooms a picture for the pages whose picture is larger than the window
- A simulation is an exception: the model holds its rules as sentences, so the directory `simulate/` of the page (and `node/` of `operate`, for the inside of one node) carries them out by hand, and tests check that the steps follow the flows of the model
  - `scale.ts`, where a page has it, lists what the simulation makes smaller or leaves out
  - `testing/by-rules.ts`, where a page has it, writes out from the rules what the tests expect, without the functions of the simulation
- A page with a directory `figures/` is an exception too: the directory holds each picture of the page as data, and the component of `redo-overview` draws them all
- `overview` and the pages that draw the bytes (`layouts` and the pages whose names end with `-layouts`) are exceptions as well: they name the fields and the layouts that they choose or draw in a way of their own
- What the model does not hold and a page needs to draw goes in a data file of the page, apart from the code, with a test that it covers every item of the model

## Links

An item of the model is linked by the hash of the URL, and the functions of `src/item/` build the URL from the id of the item, so that every page links an item the same way.
