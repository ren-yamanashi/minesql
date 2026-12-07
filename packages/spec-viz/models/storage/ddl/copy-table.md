---
from:
  - 011_storage/009_ddl/ddl.md#COPY の中間テーブル
---

```mermaid
sequenceDiagram
    participant S as サーバー
    participant E as ストレージエンジン
    S->>E: 中間テーブルに印を付けるよう知らせる
    loop 写す行ごとに
        S->>E: 中間テーブルに行を挿入する
        E->>E: undo ログを書かず、行ロックを取らずに挿入する
    end
    S->>E: 印を外すよう知らせる
```
