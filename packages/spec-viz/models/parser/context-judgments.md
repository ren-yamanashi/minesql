---
from:
  - 005_parser/sql_parser.md#MineSQL の設計の要点
drawing: tree
tags:
  ownBlock:
    - プリペアが AST を辿るとき
---

```mermaid
flowchart TD
    mysql["MySQL"] --> context["コンテキスト化"]
    mysql --> prepare["プリペア"]
    context --> block["ノードがどのクエリブロックに属するか"]
    prepare --> column["名前がどのカラムを指すか"]
    prepare --> type["式の型"]
    minesql["MineSQL"] --> own["プリペア"]
    own --> ownBlock["ノードがどのクエリブロックに属するか"]
    own --> ownColumn["名前がどのカラムを指すか"]
    own --> ownType["式の型"]
```
