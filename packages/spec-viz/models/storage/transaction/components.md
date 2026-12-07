---
from:
  - 011_storage/008_transaction/transaction.md#構成要素
  - 011_storage/008_transaction/transaction.md#トランザクションの状態
  - 011_storage/001_boundary/storage_boundary.md#トランザクション
  - 011_storage/006_undo/undo_log.md#undo ログ
---

```mermaid
classDiagram
    class InternalSession["内部セッション"]
    class Trx["トランザクション"] {
        トランザクション ID
        トランザクション番号
        読み取り専用かの印
        autocommit のロックを取らない読み取りかの印
        割り当てた挿入 undo ログと更新 undo ログ
        行ロックの一覧
    }
    class TrxState["トランザクションの状態"] {
        <<列挙>>
        未開始
        進行中
        コミット済み
    }
    class IsolationLevel["分離レベル"] {
        <<列挙>>
        REPEATABLE READ
        READ COMMITTED
    }
    class ReadView["Read View"]
    class Savepoint["セーブポイント"] {
        undo ログレコードの番号
    }
    class IdCounter["ID のカウンタ"] {
        通し番号
    }
    class RwTrxList["進行中の読み書きのトランザクションの一覧"]
    class IdArray["ID の配列"] {
        読み書きのトランザクションの ID
    }
    class IdTable["ID から引く表"]
    class NoList["番号の一覧"]
    InternalSession "1" -- "1" Trx : 終わると次のトランザクションに使い直す
    Trx --> TrxState : 状態
    Trx --> IsolationLevel : 分離レベル<br/>(ステートメントが最初にテーブルを<br/>使うときにサーバーから受け取る)
    Trx --> ReadView
    Trx *-- "1" Savepoint : ステートメントの開始時点
    RwTrxList *-- IdArray
    RwTrxList *-- IdTable
    RwTrxList *-- NoList
    IdTable --> "0..*" Trx : ID で引く
    NoList --> "0..*" Trx : 番号の順に並べる
```
