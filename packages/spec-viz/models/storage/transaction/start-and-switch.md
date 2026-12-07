---
from:
  - 011_storage/008_transaction/transaction.md#開始と読み取り専用
  - 011_storage/008_transaction/transaction.md#読み書きへの切り替えとトランザクション ID
  - 011_storage/008_transaction/transaction.md#担わないこと
---

| 操作                                         | ストレージエンジンのトランザクション                 | 読み書きへの切り替え                     |
| -------------------------------------------- | ---------------------------------------------------- | ---------------------------------------- |
| `BEGIN` / `START TRANSACTION`                | 始めない                                             | -                                        |
| `START TRANSACTION WITH CONSISTENT SNAPSHOT` | 始め、Read View を作る (READ COMMITTED では作らない) | しない                                   |
| `BEGIN` の外のロックを取らない SELECT        | 最初にテーブルを読み書きするときに始める             | しない (読み取り専用に固定する)          |
| `BEGIN` の中のロックを取らない SELECT        | 最初にテーブルを読み書きするときに始める             | しない                                   |
| `FOR SHARE`                                  | 最初にテーブルを読み書きするときに始める             | しない (ID 0 のまま共有の行ロックを持つ) |
| `FOR UPDATE`                                 | 最初にテーブルを読み書きするときに始める             | する                                     |
| UPDATE / DELETE の対象の探索                 | 最初にテーブルを読み書きするときに始める             | する                                     |
| 挿入・更新・削除                             | 最初にテーブルを読み書きするときに始める             | する                                     |
