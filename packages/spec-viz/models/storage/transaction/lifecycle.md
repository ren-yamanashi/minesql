---
from:
  - 011_storage/008_transaction/transaction.md#トランザクションの状態
  - 011_storage/008_transaction/transaction.md#開始と読み取り専用
  - 011_storage/008_transaction/transaction.md#読み書きへの切り替えとトランザクション ID
  - 011_storage/008_transaction/transaction.md#コミット
  - 011_storage/008_transaction/transaction.md#ロールバック
  - 011_storage/008_transaction/transaction.md#MySQL の設計の要点
states:
  not_started: 未開始
  active: 進行中
  committed: コミット済み
---

```mermaid
stateDiagram-v2
    [*] --> not_started: 内部セッションごとに 1 つ
    not_started --> active: ステートメントが最初にテーブルを読み書きする / WITH CONSISTENT SNAPSHOT で始める
    active --> active: 書き込みの前に読み書きに切り替える (ID を払い出し、一覧に入れる)
    active --> committed: 書き込んだトランザクションのコミット / 全体のロールバック
    committed --> not_started: 行ロックを解放し、ID を 0 にして使い直す
```
