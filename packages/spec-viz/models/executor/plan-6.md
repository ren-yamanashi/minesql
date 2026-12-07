---
from:
  - 010_executor/executor.md#実行計画の例
drawing: tree
---

```mermaid
flowchart TD
    F["フィルタ (t1.x < t2.y)"] --> HJ["ハッシュ結合 (キーなし)"]
    HJ -- "プローブ側" --> T1["全件走査 (t1)"]
    HJ -- "ビルド側" --> T2["全件走査 (t2)"]
```
