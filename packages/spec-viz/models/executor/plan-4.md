---
from:
  - 010_executor/executor.md#実行計画の例
drawing: tree
---

```mermaid
flowchart TD
    NL["ネステッドループ結合"] --> T1["全件走査 (t1)"]
    NL --> T2["一意キーの等値検索 (t2 の主キー、id = t1.x)"]
```
