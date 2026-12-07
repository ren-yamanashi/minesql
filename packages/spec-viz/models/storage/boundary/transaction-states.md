---
from:
  - 011_storage/001_boundary/storage_boundary.md#トランザクション
  - 011_storage/001_boundary/storage_boundary.md#担うこと
  - 011_storage/001_boundary/storage_boundary.md#構成要素
  - 011_storage/001_boundary/storage_boundary.md#開いたテーブル
states:
  idle: 未開始
  active: 進行中
---

```mermaid
stateDiagram-v2
    [*] --> idle: 内部セッションの開始
    idle --> idle: BEGIN / START TRANSACTION (未開始のまま)
    idle --> active: ステートメントが最初にテーブルを読み書きする / START TRANSACTION WITH CONSISTENT SNAPSHOT
    active --> idle: 内部セッションの指示でコミット / ロールバック
```
