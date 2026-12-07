---
from:
  - 011_storage/004_btree/btree.md#挿入と分割
  - 011_storage/004_btree/btree.md#インデックス
  - 011_storage/004_btree/btree.md#MySQL の設計の要点
drawing: tree
tags:
  B3:
    - 95 を入れる前
  A3:
    - 入れた後
  A6:
    - 右の兄弟ノード
---

```mermaid
flowchart TD
    B3["p3<br/>(最小) → p4<br/>10 → p5<br/>100 → p6"] --> B4["p4<br/>10 より小さいキー"]
    B3 --> B5["p5<br/>10 20 30 40 50 60 70 80 90"]
    B3 --> B6["p6<br/>100 110"]
    A3["p3<br/>(最小) → p4<br/>10 → p5<br/>95 → p6"] --> A4["p4<br/>10 より小さいキー"]
    A3 --> A5["p5<br/>10 20 30 40 50 60 70 80 90"]
    A3 --> A6["p6<br/>95 100 110"]
```
