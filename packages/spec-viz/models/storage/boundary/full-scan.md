---
from:
  - 011_storage/001_boundary/storage_boundary.md#開いたテーブル
  - 011_storage/001_boundary/storage_boundary.md#担うこと
  - 011_storage/001_boundary/storage_boundary.md#開いたテーブルへの操作
at: ストレージエンジンは全件走査を
---

```mermaid
sequenceDiagram
    participant S as サーバー
    participant G as ストレージエンジン
    S->>G: 全件走査を始める
    loop 終わりが返るまで
        S->>G: 全件走査の次の行を読む
        Note over G: クラスタ化インデックスを先頭から順に読む
        G-->>S: 主キーの順で次の行 (サーバーの行形式。残っていなければ終わり)
    end
```
