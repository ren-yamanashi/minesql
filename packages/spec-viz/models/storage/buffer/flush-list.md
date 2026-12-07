---
from:
  - 011_storage/003_buffer/buffer_pool.md#フラッシュリスト
  - 011_storage/003_buffer/buffer_pool.md#ブロック
  - 011_storage/003_buffer/buffer_pool.md#ページクリーナーの 1 周
  - 011_storage/003_buffer/buffer_pool.md#フラッシュリストとチェックポイント
---

```mermaid
sequenceDiagram
    participant M as mini-transaction
    participant F as フラッシュリスト
    participant P as ページクリーナー
    participant C as チェックポインター
    M->>F: A (開始 LSN 100、終了 LSN 150) がページ 1 を変え、最初の変更の LSN 100 で先頭に入れる
    M->>F: B (開始 LSN 150、終了 LSN 180) がページ 2 を変え、最初の変更の LSN 150 で先頭に入れる
    M->>F: C (開始 LSN 180、終了 LSN 220) がページ 1 をもう一度変える (ダーティーなので入れ直さない)
    M->>F: D (開始 LSN 220、ページ 3) と E (開始 LSN 260、ページ 4) が並行してコミットし、E が先に入れる
    P->>F: 末尾のページ 1 を書き出し、クリーン化してフラッシュリストから除外する
    C->>F: 末尾のブロックの最初の変更の LSN (150) からチェックポイントの LSN を決める
```
