## Overview

`spec-visualize` is a web app that draws the diagrams of the specification of MineSQL from the models of `packages/spec-model`. A diagram is made from the model alone, so a change of the model changes the diagram without a change of the code.

It reads the model of the B+Tree. Each page answers one question about the module, which the page shows below its title.

| Page             | What it draws                                                                     |
| ---------------- | --------------------------------------------------------------------------------- |
| `overview`       | what the module is and is not responsible for                                     |
| `operate`        | a tree the reader operates, and the steps each operation takes through it         |
| `structure`      | the elements and the relations between them, drawn with LikeC4                    |
| `flows`          | the steps and the branches of a behavior, drawn with React Flow and laid by elkjs |
| `rules`          | the rules of an element, each drawn by its shape                                  |
| `layouts`        | the fields of a byte layout in their order and length                             |
| `terms`          | the terms and the items that use them                                             |
| `rationales`     | why the module has its shape                                                      |
| `tree-animation` | a trial that plays an insert as changes of a tree, from examples held in the page |

## Run

```sh
vp run export-model  # write the models as JSON to src/.generated/
vp dev               # http://localhost:5310
```

`vp run check` and `vp run test` export the models first.

## Add a page

A directory `src/pages/<name>/` with `meta.ts` (the title, the question and the order in the navigation) and `page.tsx` (the component as the default export) becomes a page at `#/<name>`.

- A page reads the model through `src/model/` and does not branch on the id of an item
- `operate` is the exception: the model holds its rules as sentences, so `src/pages/operate/simulate/` (the tree) and `src/pages/operate/node/` (inside one node) carry them out by hand, and tests check that the steps follow the flows of the model
- What the model does not hold and a page needs to draw (e.g. the kind of each relation) goes in a data file of the page, apart from the code, with a test that it covers every item of the model
- A choice of appearance that is not settled stays as variants the reader switches (`src/variant/`), held in the URL

## Links

An item of the model is linked by the hash of the URL, and the functions of `src/item/` build the URL from the id of the item, so that every page links an item the same way.
