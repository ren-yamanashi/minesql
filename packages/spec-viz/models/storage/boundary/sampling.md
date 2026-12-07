---
from:
  - 011_storage/001_boundary/storage_boundary.md#開いたテーブルへの操作
  - 011_storage/001_boundary/storage_boundary.md#担うこと
at: サンプリングの読み取りは、ヒストグラムを作る
---

```mermaid
sequenceDiagram
    participant H as サーバー (ヒストグラムを作る)
    participant G as ストレージエンジン
    H->>G: サンプリングの読み取りを始める (サンプリングの割合 (%)、乱数の種)
    Note over G: クラスタ化インデックスのリーフページをサンプリングの割合で選び、選んだページの行を返す
    loop 終わりが返るまで
        H->>G: サンプリングの次の行を読む
        G-->>H: 選ばれたリーフページの次の行 (残っていなければ終わり)
    end
    H->>G: サンプリングの読み取りを終える
    Note over H: 次に読み取りを始めるときは、乱数の種を 1 増やして渡す
```
