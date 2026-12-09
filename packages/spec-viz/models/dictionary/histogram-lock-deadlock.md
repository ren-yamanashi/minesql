---
from:
  - 006_dictionary/data_dictionary.md#メタデータロック
at: 先に解放しないと
---

```mermaid
sequenceDiagram
    participant A as ALTER TABLE のセッション
    participant L as メタデータロック
    participant B as ヒストグラムを作るセッション
    A->>L: テーブルの昇格できる共有ロックを取る
    A->>L: テーブルを開き、全カラムのカラムの統計の共有ロックを取る
    B->>L: ANALYZE TABLE ... UPDATE HISTOGRAM で、テーブルの共有ロックを取る
    B->>L: 全カラムのカラムの統計の排他ロックを要求する (ALTER TABLE のセッションの共有ロックを待つ)
    A->>L: カラムの統計の共有ロックをステートメントの終わりまで持ち、テーブルのロックを排他に昇格する (ヒストグラムを作るセッションのテーブルの共有ロックを待つ)
    Note over A,B: 互いに相手のロックの解放を待つ (デッドロック)
```
