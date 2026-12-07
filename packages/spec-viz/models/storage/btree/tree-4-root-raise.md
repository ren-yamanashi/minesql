---
from:
  - 011_storage/004_btree/btree.md#挿入と分割
  - 011_storage/004_btree/btree.md#インデックス
  - 011_storage/004_btree/btree.md#MySQL の設計の要点
  - 011_storage/004_btree/btree.md#担うこと
drawing: tree
tags:
  B3:
    - 55 を入れる前 (高さ 1)
  M3:
    - 中身を新しいノードへ移した後
  A3:
    - p4 を分割して 55 を入れた後 (高さ 2)
---

```mermaid
flowchart TD
    B3["p3 (ルートノード)<br/>10 20 30 40 50 60 70 80 90"]
    M3["p3 (ルートノード)<br/>(最小) → p4"] --> M4["p4<br/>10 20 30 40 50 60 70 80 90"]
    A3["p3 (ルートノード)<br/>(最小) → p4<br/>50 → p5"] --> A4["p4<br/>10 20 30 40"]
    A3 --> A5["p5<br/>50 55 60 70 80 90"]
```
