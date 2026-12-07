---
from:
  - 008_prepare/prepare.md#結合の単純化
  - 008_prepare/prepare.md#担わないこと
drawing: tree
---

```mermaid
flowchart TD
    list["平坦なテーブルの並び"] --> t1["テーブル 1"]
    list --> t2["テーブル 2"]
    list --> t3["テーブル 3"]
    cond["1 つの条件"] --> where["WHERE の条件"]
    cond --> c1["ON の条件 1"]
    cond --> c2["ON の条件 2"]
```
