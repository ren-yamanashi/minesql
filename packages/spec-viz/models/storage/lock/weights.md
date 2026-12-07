---
from:
  - 011_storage/007_lock/lock.md#重み
drawing: tree
tags:
  A:
    - 待ちの相手は待ちのグラフの外
    - 初めの重み 1
    - 重み 7
  B:
    - 初めの重み 1
    - 重み 5
  C:
    - 初めの重み 1
    - 重み 1
  D:
    - 長く待っている
    - 初めの重み 4
    - 重み 4
---

```mermaid
flowchart TD
    A["A"] -- "B が A を待つ" --> B["B"]
    A -- "C が A を待つ" --> C["C"]
    B -- "D が B を待つ" --> D["D"]
```
