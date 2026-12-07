---
from:
  - 011_storage/001_boundary/storage_boundary.md#テーブルの作成・変更・削除
  - 011_storage/001_boundary/storage_boundary.md#担うこと
---

```mermaid
flowchart LR
    D["定義"] -->|"作成: ストレージエンジンが受け取る"| TB["テーブル本体 (クラスタ化インデックスとセカンダリインデックスの B+Tree) を作る"]
    TB -->|"mysql スキーマのテーブル"| SH["固定の ID を持つ共有テーブルスペースに置く"]
    TB -->|"ユーザーが作成したテーブル"| FT["テーブルごとのテーブルスペースに置く"]
```
