---
from:
  - 011_storage/005_redo/redo_log.md#ログバッファ
  - 011_storage/005_redo/redo_log.md#LSN
  - 011_storage/005_redo/redo_log.md#MySQL の設計の要点
  - 011_storage/005_redo/redo_log.md#構成要素
at: 複数の mini-transaction は、予約した領域へ並行して
---

```mermaid
sequenceDiagram
    participant A as mini-transaction A
    participant B as mini-transaction B
    participant C as mini-transaction C
    participant L as ログバッファ
    participant W as 書き込みのスレッド
    A->>L: 領域 A を予約する
    B->>L: 領域 B を予約する (領域 A の直後)
    C->>L: 領域 C を予約する (領域 B の直後)
    B->>L: 領域 B に redo ログレコードを写し終える
    A->>L: 領域 A に redo ログレコードを写し終える
    W->>L: 隙間なく写し終えた位置 (領域 B の終わり) までをファイルへ書く
    C->>L: 領域 C に redo ログレコードを写し終える
```
