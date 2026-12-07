---
from:
  - 008_prepare/prepare.md#結合の単純化
drawing: tree
---

```mermaid
flowchart TD
    from["FROM の入れ子"] --> j1["内部結合 (ON の条件 1)"]
    j1 --> t1["テーブル 1"]
    j1 --> j2["内部結合 (ON の条件 2)"]
    j2 --> t2["テーブル 2"]
    j2 --> t3["テーブル 3"]
    where["WHERE の条件"]
```
