---
from:
  - 011_storage/005_redo/redo_log.md#チェックポイントの LSN
  - 011_storage/005_redo/redo_log.md#クラッシュリカバリとの接点
  - 011_storage/005_redo/redo_log.md#MySQL の設計の要点
at: チェックポイントのスレッドは、チェックポイントの LSN を受け持つ
---

```mermaid
sequenceDiagram
    participant T as チェックポイントのスレッド
    participant B1 as ブロック 1
    participant B3 as ブロック 3
    participant R as クラッシュリカバリ
    T->>B1: チェックポイントの LSN L1 を書き、同期する
    T->>B3: 次の L2 を書き、同期する
    T->>B1: 次の L3 を書き、同期する
    R->>B1: クラッシュの後、新しい方 (L3) を選び、L3 から redo ログを読む
    R->>B3: 選んだ欄でない方に、同じ L3 を書く
    T->>B1: 1 回ごとの入れ替えを続け、次の L4 を書く
```
