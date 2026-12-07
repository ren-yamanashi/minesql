---
from:
  - 011_storage/001_boundary/storage_boundary.md#開いたテーブルへの操作
at: MRR は、サーバーが
---

```mermaid
sequenceDiagram
    participant S as サーバー
    participant G as ストレージエンジン
    loop セカンダリインデックスの範囲の行ごと
        S->>G: キーで探す / 次の行を読む (セカンダリインデックス)
        G-->>S: 行
        S->>G: 行の位置を取る (直前に読んだ行)
        G-->>S: 行の位置 (主キーの値)
    end
    S->>S: 集めた行の位置を、位置の順に並べ替える
    loop 並べた行の位置ごと
        S->>G: 位置で読み直す (行の位置)
        G-->>S: その位置の行
    end
```
