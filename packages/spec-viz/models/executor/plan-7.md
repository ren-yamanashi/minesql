---
from:
  - 010_executor/executor.md#実行計画の例
  - 010_executor/executor.md#MineSQL の設計の要点
drawing: tree
---

```mermaid
flowchart TD
    L["LIMIT (10 行)"] --> S["ソート (t2.z、優先度キューで上位 10 行)"]
    S --> HJ["ハッシュ結合 (ハッシュ表のキー: t2.y、引くキー: t1.x)"]
    HJ -- "プローブ側" --> T1["全件走査 (t1)"]
    HJ -- "ビルド側" --> T2["全件走査 (t2)"]
```
