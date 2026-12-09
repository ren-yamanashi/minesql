---
from:
  - 009_optimizer/optimizer.md#開いたテーブルの統計
---

```mermaid
sequenceDiagram
    participant O as オプティマイザ
    participant T as 開いたテーブル
    participant SE as ストレージエンジン
    Note over T: プリペアが開いたテーブル
    O->>T: テーブルの行数とクラスタ化インデックスのページ数を読む
    O->>T: インデックスごとの 1 キー値あたりの行数とバッファプール上のページの割合を読む
    loop 区間ごとの行数の見積もりを要求するたびに
        O->>SE: 区間の行数の見積もりを依頼する
        SE-->>O: 区間の行数の見積もり
    end
```
