---
from:
  - 011_storage/004_btree/btree.md#削除マークと物理削除
drawing: tree
tags:
  B3:
    - パージが p4 の 30 を消した後
  B4:
    - そのレベルのノードが 1 つだけ
  A3:
    - 持ち上げた後
---

```mermaid
flowchart TD
    B3["p3<br/>(最小) → p4"] --> B4["p4<br/>10 20"]
    A3["p3 (レベル 0)<br/>10 20"]
```
