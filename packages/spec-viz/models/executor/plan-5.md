---
from:
  - 010_executor/executor.md#実行計画の例
drawing: tree
---

```mermaid
flowchart TD
    HJ["ハッシュ結合 (ハッシュ表のキー: t2.y、引くキー: t1.x)"] -- "プローブ側" --> T1["全件走査 (t1)"]
    HJ -- "ビルド側" --> F["フィルタ (t2.z = 3)"]
    F --> T2["全件走査 (t2)"]
```
