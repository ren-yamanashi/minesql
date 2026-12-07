---
from:
  - 011_storage/003_buffer/buffer_pool.md#ページの変更
  - 011_storage/003_buffer/buffer_pool.md#ブロック
---

```mermaid
sequenceDiagram
    participant M as mini-transaction
    participant B as ブロック
    participant R as redo ログ
    participant F as フラッシュリスト
    M->>B: X ラッチを取得する
    M->>B: ページを変える
    Note over M,F: mini-transaction のコミット
    M->>R: 変更を redo ログレコードにして写す (開始 LSN と終了 LSN が決まる)
    M->>B: 終了 LSN を最新の変更の LSN として記録する
    opt 変更の前にダーティーでなかった
        M->>B: 開始 LSN を最初の変更の LSN として記録する
        M->>F: ブロックを先頭に入れる
    end
    M->>B: ラッチを解放する
```
